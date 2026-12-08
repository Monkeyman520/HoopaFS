use std::sync::Arc;
use std::time::{Duration, Instant};

use fs_core::{
    AuditAction, AuditOutcome, AuditSink, BlobState, BranchId, CapabilitySet, ChangeSummary,
    CommitId, CoreConfig, DurabilityMode, FilesystemProfile, FilesystemProvider, FsError,
    HoopaCore, MetadataStore, PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig,
    ROOT_INODE_ID, SessionId, SetAttr, VolumeId, WorkspaceId, XattrSetFlags,
};
use fs_crypto::MemoryAuditSink;
use fs_storage::{
    MemoryBlobStore, MemoryMetadataStore, PackConfig, PackSegmentStore, RouteCMetadataStore,
};
use fs_sync::{
    DeltaMode, DeltaOp, FASTCDC_AVG_SIZE_DEFAULT, FASTCDC_MAX_SIZE_DEFAULT,
    FASTCDC_MIN_SIZE_DEFAULT, FastCdcChunker, FastCdcConfig, FaultInjectingSyncTransport,
    FileSyncCheckpointStore, InMemorySyncCheckpointStore, LocalPoolSyncTransport,
    RSYNC_DEFAULT_BLOCK_SIZE, RSYNC_MAX_BLOCK_SIZE, RSYNC_MIN_BLOCK_SIZE, RsyncDeltaConfig,
    RsyncRollingDelta, RsyncWeakChecksum, SyncCheckpoint, SyncCheckpointStore, SyncEngine,
    SyncMode, SyncOptions, SyncPhase, apply_delta_ops, apply_fastcdc_delta,
    compute_fastcdc_delta, delta_ops_copied_bytes, delta_ops_literal_bytes,
};
use tempfile::tempdir;

fn open_mem_core(pool_id: u64) -> HoopaCore {
    let meta = Arc::new(MemoryMetadataStore::new(PoolId(pool_id)));
    let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    HoopaCore::new(
        meta,
        blob,
        CoreConfig {
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Writeback,
            ..Default::default()
        },
    )
    .unwrap()
}

fn open_ws(
    core: &HoopaCore,
    ws_id: u64,
    volume_id: VolumeId,
    branch_id: BranchId,
) -> (fs_core::Workspace, fs_core::Session) {
    let ws = core.open_workspace(
        WorkspaceId(ws_id),
        volume_id,
        branch_id,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(ws_id), ws.id, "sync-test");
    (ws, sess)
}

fn deterministic_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut s = seed ^ 0x517c_c1b7_2722_0a95;
    for _ in 0..len {
        s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        out.push((s >> 56) as u8);
    }
    out
}

#[test]
fn delta_fastcdc_and_rsync_unit() {
    let fc_def = FastCdcConfig::default();
    assert_eq!(fc_def.min_size, 16 * 1024);
    assert_eq!(fc_def.avg_size, 64 * 1024);
    assert_eq!(fc_def.max_size, 256 * 1024);
    assert_eq!(fc_def.min_size, FASTCDC_MIN_SIZE_DEFAULT);
    assert_eq!(fc_def.avg_size, FASTCDC_AVG_SIZE_DEFAULT);
    assert_eq!(fc_def.max_size, FASTCDC_MAX_SIZE_DEFAULT);
    assert!(FastCdcConfig::new(0, 64, 128).is_err());
    assert!(FastCdcConfig::new(128, 64, 256).is_err());

    let base = deterministic_bytes(1536 * 1024, 11);
    let chunker = FastCdcChunker::new(fc_def).unwrap();
    let chunks1 = chunker.chunk(&base);
    let chunks2 = chunker.chunk(&base);
    assert_eq!(chunks1, chunks2);
    let total_len: usize = chunks1.iter().map(|c| c.length).sum();
    assert_eq!(total_len, base.len());
    for c in &chunks1 {
        assert!(c.length <= fc_def.max_size);
    }

    // Insert 300 bytes at offset 128 and modify 4 KiB near the middle
    let mut modified = Vec::with_capacity(base.len() + 300);
    modified.extend_from_slice(&base[..128]);
    modified.extend_from_slice(&[0xAB; 300]);
    modified.extend_from_slice(&base[128..]);
    for b in &mut modified[700 * 1024..704 * 1024] {
        *b ^= 0x55;
    }

    let delta = compute_fastcdc_delta(&base, &modified, &fc_def).unwrap();
    assert!(
        delta.reused_bytes > (base.len() as u64) * 60 / 100,
        "expected FastCDC to reuse most chunks despite prefix insertion, reused={} total={}",
        delta.reused_bytes,
        modified.len()
    );
    assert!(delta.literal_bytes < (modified.len() as u64) / 2);
    let reconstructed = apply_fastcdc_delta(&base, &delta).unwrap();
    assert_eq!(reconstructed, modified);

    let mut tampered_base = base.clone();
    let copy_offset = delta
        .ops
        .iter()
        .find_map(|op| match op {
            fs_sync::FastCdcDeltaOp::CopyChunk { base_offset, .. } => Some(*base_offset as usize),
            _ => None,
        })
        .expect("expected at least one CopyChunk");
    tampered_base[copy_offset + 5] ^= 0xFF;
    assert!(matches!(
        apply_fastcdc_delta(&tampered_base, &delta),
        Err(FsError::CorruptionDetected(_))
    ));

    let rs_def = RsyncDeltaConfig::default();
    assert_eq!(rs_def.block_size, RSYNC_DEFAULT_BLOCK_SIZE);
    assert!((RSYNC_MIN_BLOCK_SIZE..=RSYNC_MAX_BLOCK_SIZE).contains(&rs_def.block_size));
    assert!(RsyncDeltaConfig::new(512, 4096).is_err());
    assert!(RsyncDeltaConfig::new(128 * 1024, 256 * 1024).is_err());
    assert!(RsyncDeltaConfig::new(8192, 4096).is_err());

    let probe = deterministic_bytes(32 * 1024, 77);
    let win = 4096;
    let mut ck = RsyncWeakChecksum::compute(&probe[..win]);
    for i in 0..(probe.len() - win) {
        let direct = RsyncWeakChecksum::compute(&probe[i..i + win]).digest();
        assert_eq!(
            ck.digest(),
            direct,
            "rolling checksum mismatch at offset {i}"
        );
        ck.roll(probe[i], probe[i + win]);
    }
    let last_direct = RsyncWeakChecksum::compute(&probe[probe.len() - win..]).digest();
    assert_eq!(ck.digest(), last_direct);

    let rs_cfg = RsyncDeltaConfig::new(4096, 16 * 1024).unwrap();
    let ops = RsyncRollingDelta::compute_delta_from_bytes(&base, &modified, &rs_cfg).unwrap();
    for op in &ops {
        if let DeltaOp::Literal(bytes) = op {
            assert!(bytes.len() <= rs_cfg.max_frame_bytes);
        }
    }
    let lit = delta_ops_literal_bytes(&ops);
    let copied = delta_ops_copied_bytes(&ops);
    assert!(
        copied > (base.len() as u64) * 80 / 100,
        "expected rsync to copy >80% despite shift: copied={copied}"
    );
    assert!(lit < 64 * 1024, "expected small literal payload, got {lit}");
    let rs_reconstructed = apply_delta_ops(&base, &ops, rs_cfg.max_frame_bytes).unwrap();
    assert_eq!(rs_reconstructed, modified);
    assert!(matches!(
        apply_delta_ops(&base, &ops, 100),
        Err(FsError::InvalidArgument(_))
    ));
}

#[test]
fn checkpoint_store_roundtrip_and_atomic_persistence() {
    let mem = InMemorySyncCheckpointStore::new();
    let mut ckpt = SyncCheckpoint::new(
        "sync:alpha/1",
        VolumeId(1),
        CommitId(105),
        VolumeId(2),
        BranchId(200),
        CommitId(201),
        fs_core::BranchEpoch(1),
        1000,
    );
    ckpt.transferred_blobs.insert(fs_core::BlobId(10));
    ckpt.staged_blob_map
        .insert(fs_core::BlobId(10), fs_core::BlobId(88));
    ckpt.completed_delta_inodes.insert(fs_core::InodeId(50));
    ckpt.staged_commits.insert(CommitId(105), CommitId(305));
    ckpt.phase = SyncPhase::Transferring;

    mem.save(&ckpt).unwrap();
    assert_eq!(mem.load("sync:alpha/1").unwrap(), Some(ckpt.clone()));
    assert_eq!(mem.list().unwrap().len(), 1);
    assert!(mem.delete("sync:alpha/1").unwrap());
    assert_eq!(mem.load("sync:alpha/1").unwrap(), None);

    let dir = tempdir().unwrap();
    let file_store = FileSyncCheckpointStore::open_dir(dir.path()).unwrap();
    file_store.save(&ckpt).unwrap();
    drop(file_store);

    let reopened = FileSyncCheckpointStore::open_dir(dir.path()).unwrap();
    assert_eq!(reopened.load("sync:alpha/1").unwrap(), Some(ckpt.clone()));
    assert_eq!(reopened.list().unwrap(), vec![ckpt]);
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(!name.contains(".tmp."), "leftover temp file {name}");
    }
    assert!(reopened.delete("sync:alpha/1").unwrap());
    assert_eq!(reopened.load("sync:alpha/1").unwrap(), None);
}

#[test]
fn full_sync_and_snapshot_incremental_sync_preserves_tree_and_anchors() {
    let src_dir = tempdir().unwrap();
    let dst_dir = tempdir().unwrap();

    let src_meta = Arc::new(
        RouteCMetadataStore::open_dir(
            &src_dir.path().join("meta"),
            PoolId(1),
            DurabilityMode::Durable,
            None,
        )
        .unwrap(),
    );
    let src_blob = Arc::new(
        PackSegmentStore::open_dir(&src_dir.path().join("pack"), PackConfig::default()).unwrap(),
    );
    let src_core = HoopaCore::new(
        src_meta.clone(),
        src_blob.clone(),
        CoreConfig {
            durability: DurabilityMode::Durable,
            ..Default::default()
        },
    )
    .unwrap();

    let dst_meta = Arc::new(
        RouteCMetadataStore::open_dir(
            &dst_dir.path().join("meta"),
            PoolId(2),
            DurabilityMode::Durable,
            None,
        )
        .unwrap(),
    );
    let dst_blob = Arc::new(
        PackSegmentStore::open_dir(&dst_dir.path().join("pack"), PackConfig::default()).unwrap(),
    );
    let dst_core = HoopaCore::new(
        dst_meta.clone(),
        dst_blob.clone(),
        CoreConfig {
            durability: DurabilityMode::Durable,
            ..Default::default()
        },
    )
    .unwrap();

    let (src_br, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (dst_br, _) = dst_core.init_volume(VolumeId(2), 0o755).unwrap();
    let (src_ws, src_sess) = open_ws(&src_core, 1, VolumeId(1), src_br);

    src_core
        .fs()
        .mkdir(&src_ws, &src_sess, "/project", 0o750, 110)
        .unwrap();
    src_core
        .fs()
        .setxattr(
            &src_ws,
            &src_sess,
            "/project",
            "user.role",
            b"workspace-dir",
            XattrSetFlags::Default,
            111,
        )
        .unwrap();

    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/project/notes.txt", b"hello stage 5 sync", 112)
        .unwrap();
    src_core
        .fs()
        .set_attr(
            &src_ws,
            &src_sess,
            "/project/notes.txt",
            SetAttr {
                mode: Some(0o640),
                ..Default::default()
            },
            112,
        )
        .unwrap();
    src_core
        .fs()
        .setxattr(
            &src_ws,
            &src_sess,
            "/project/notes.txt",
            "user.tag",
            b"v1",
            XattrSetFlags::Default,
            113,
        )
        .unwrap();
    src_core
        .fs()
        .link(
            &src_ws,
            &src_sess,
            "/project/notes.txt",
            "/project/notes_hard.txt",
        )
        .unwrap();
    src_core
        .fs()
        .symlink(
            &src_ws,
            &src_sess,
            "/project/notes_sym",
            "/project/notes.txt",
            115,
        )
        .unwrap();

    let big_data = deterministic_bytes(1500 * 1024, 99);
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/project/data.bin", &big_data, 116)
        .unwrap();
    src_core
        .fs()
        .write_file(
            &src_ws,
            &src_sess,
            "/project/temp.txt",
            b"remove me later",
            117,
        )
        .unwrap();

    let c1 = src_core
        .ver()
        .publish_commit(src_br, Some("initial tree".into()), ChangeSummary::default(), 120)
        .unwrap();

    let audit = Arc::new(MemoryAuditSink::new(128));
    let engine = SyncEngine::new(src_meta.clone(), src_blob.clone()).with_audit_sink(audit.clone());
    let transport = LocalPoolSyncTransport::new(dst_meta.clone(), dst_blob.clone());

    let r1 = engine
        .sync_branch(
            src_br,
            &transport,
            dst_br,
            SyncOptions {
                sync_id: "full-1".into(),
                mode: SyncMode::Auto,
                anchor_label: Some("backup:main".into()),
                ..Default::default()
            },
            130,
        )
        .unwrap();
    assert_eq!(r1.mode_used, SyncMode::Full);
    assert_eq!(
        r1.published_target_head,
        dst_meta.get_branch(dst_br).unwrap().unwrap().head_commit
    );
    assert_eq!(dst_meta.list_sync_anchors(VolumeId(2)).unwrap().len(), 1);
    assert_eq!(src_meta.list_sync_anchors(VolumeId(1)).unwrap().len(), 1);
    assert!(dst_meta.verify_integrity().unwrap().is_empty());

    let (dst_ws, dst_sess) = open_ws(&dst_core, 2, VolumeId(2), dst_br);
    let d_proj = dst_core
        .fs()
        .stat(&dst_ws, &dst_sess, "/project")
        .unwrap();
    assert_eq!(d_proj.mode & 0o777, 0o750);
    assert_eq!(
        dst_core
            .fs()
            .getxattr(&dst_ws, &dst_sess, "/project", "user.role")
            .unwrap(),
        b"workspace-dir"
    );

    let d_notes = dst_core
        .fs()
        .stat(&dst_ws, &dst_sess, "/project/notes.txt")
        .unwrap();
    let d_notes_hard = dst_core
        .fs()
        .stat(&dst_ws, &dst_sess, "/project/notes_hard.txt")
        .unwrap();
    assert_eq!(d_notes.id, d_notes_hard.id);
    assert_eq!(d_notes.nlink, 2);
    assert_eq!(d_notes.mode & 0o777, 0o640);
    assert_eq!(
        dst_core
            .fs()
            .getxattr(&dst_ws, &dst_sess, "/project/notes.txt", "user.tag")
            .unwrap(),
        b"v1"
    );
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_ws, &dst_sess, "/project/notes.txt")
            .unwrap()
            .as_ref(),
        b"hello stage 5 sync"
    );
    assert_eq!(
        dst_core
            .fs()
            .readlink(&dst_ws, &dst_sess, "/project/notes_sym")
            .unwrap(),
        "/project/notes.txt"
    );
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_ws, &dst_sess, "/project/data.bin")
            .unwrap()
            .as_ref(),
        big_data.as_slice()
    );

    // Mutate source, take a snapshot, then mutate AGAIN after snapshot
    src_core
        .fs()
        .unlink(&src_ws, &src_sess, "/project/temp.txt")
        .unwrap();
    src_core
        .fs()
        .write_file(
            &src_ws,
            &src_sess,
            "/project/added_in_snap.txt",
            b"snapshot payload",
            205,
        )
        .unwrap();
    let snap2 = src_core
        .ver()
        .create_snapshot(VolumeId(1), src_br, "snap-2".into(), true, 210)
        .unwrap();
    assert_ne!(snap2.commit_id, c1.id);

    src_core
        .fs()
        .write_file(
            &src_ws,
            &src_sess,
            "/project/after_snap.txt",
            b"should not appear",
            215,
        )
        .unwrap();
    let _c_post = src_core
        .ver()
        .publish_commit(src_br, Some("post snap".into()), ChangeSummary::default(), 216)
        .unwrap();

    let r2 = engine
        .sync_snapshot(
            snap2.id,
            &transport,
            dst_br,
            SyncOptions {
                sync_id: "inc-snap-2".into(),
                mode: SyncMode::Incremental,
                anchor_label: Some("backup:main".into()),
                ..Default::default()
            },
            220,
        )
        .unwrap();
    assert_eq!(r2.mode_used, SyncMode::Incremental);
    assert!(
        r2.blobs_skipped >= 2,
        "expected unchanged multi-extent blobs skipped: {r2:?}"
    );
    assert_eq!(r2.blobs_transferred, 0);
    assert!(dst_meta.verify_integrity().unwrap().is_empty());

    let (dst_ws2, dst_sess2) = open_ws(&dst_core, 3, VolumeId(2), dst_br);
    assert!(matches!(
        dst_core.fs().stat(&dst_ws2, &dst_sess2, "/project/temp.txt"),
        Err(FsError::NotFound)
    ));
    assert!(matches!(
        dst_core
            .fs()
            .stat(&dst_ws2, &dst_sess2, "/project/after_snap.txt"),
        Err(FsError::NotFound)
    ));
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_ws2, &dst_sess2, "/project/added_in_snap.txt")
            .unwrap()
            .as_ref(),
        b"snapshot payload"
    );

    let events = audit.recent(20).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.action == AuditAction::SyncNegotiate && e.outcome == AuditOutcome::Success)
    );
    assert!(
        events
            .iter()
            .any(|e| e.action == AuditAction::SyncPublish && e.outcome == AuditOutcome::Success)
    );
}

#[test]
fn missing_blob_transfer_skips_existing_blobs() {
    let src_core = open_mem_core(1);
    let dst_core = open_mem_core(2);
    let (src_br, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (dst_br, _) = dst_core.init_volume(VolumeId(2), 0o755).unwrap();

    let shared_payload = deterministic_bytes(64 * 1024, 555);
    let unique_payload = deterministic_bytes(48 * 1024, 777);

    let (dst_ws, dst_sess) = open_ws(&dst_core, 10, VolumeId(2), dst_br);
    dst_core
        .fs()
        .write_file(&dst_ws, &dst_sess, "/preexisting.bin", &shared_payload, 20)
        .unwrap();
    dst_core
        .ver()
        .publish_commit(dst_br, Some("preexisting".into()), ChangeSummary::default(), 21)
        .unwrap();

    let (src_ws, src_sess) = open_ws(&src_core, 11, VolumeId(1), src_br);
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/shared.bin", &shared_payload, 30)
        .unwrap();
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/unique.bin", &unique_payload, 31)
        .unwrap();
    src_core
        .ver()
        .publish_commit(src_br, Some("source".into()), ChangeSummary::default(), 32)
        .unwrap();

    let engine = SyncEngine::new(src_core.meta().clone(), src_core.blob().clone());
    let transport = LocalPoolSyncTransport::new(dst_core.meta().clone(), dst_core.blob().clone());
    let receipt = engine
        .sync_branch(
            src_br,
            &transport,
            dst_br,
            SyncOptions {
                sync_id: "missing-blob-test".into(),
                mode: SyncMode::Full,
                ..Default::default()
            },
            40,
        )
        .unwrap();

    assert_eq!(receipt.blobs_skipped, 1);
    assert_eq!(receipt.blobs_transferred, 1);
    assert_eq!(receipt.bytes_saved, shared_payload.len() as u64);
    assert_eq!(receipt.bytes_transferred, unique_payload.len() as u64);

    let (dst_ws2, dst_sess2) = open_ws(&dst_core, 12, VolumeId(2), dst_br);
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_ws2, &dst_sess2, "/shared.bin")
            .unwrap()
            .as_ref(),
        shared_payload.as_slice()
    );
    assert_eq!(
        dst_core
            .fs()
            .read_file(&dst_ws2, &dst_sess2, "/unique.bin")
            .unwrap()
            .as_ref(),
        unique_payload.as_slice()
    );
}

#[test]
fn sync_fastcdc_and_rsync_delta_reduce_transferred_bytes() {
    let src_core = open_mem_core(1);
    let dst_fastcdc_core = open_mem_core(2);
    let dst_rsync_core = open_mem_core(3);

    let (src_br, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (fc_br, _) = dst_fastcdc_core.init_volume(VolumeId(2), 0o755).unwrap();
    let (rs_br, _) = dst_rsync_core.init_volume(VolumeId(3), 0o755).unwrap();

    let base_bytes = deterministic_bytes(2560 * 1024, 4242);
    let (src_ws, src_sess) = open_ws(&src_core, 1, VolumeId(1), src_br);
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/model.weights", &base_bytes, 20)
        .unwrap();
    src_core
        .ver()
        .publish_commit(src_br, Some("v1".into()), ChangeSummary::default(), 25)
        .unwrap();

    let engine = SyncEngine::new(src_core.meta().clone(), src_core.blob().clone());
    let fc_transport = Arc::new(LocalPoolSyncTransport::new(
        dst_fastcdc_core.meta().clone(),
        dst_fastcdc_core.blob().clone(),
    ));
    let rs_transport = Arc::new(LocalPoolSyncTransport::new(
        dst_rsync_core.meta().clone(),
        dst_rsync_core.blob().clone(),
    ));

    engine
        .sync_branch(
            src_br,
            fc_transport.as_ref(),
            fc_br,
            SyncOptions {
                sync_id: "fc-init".into(),
                anchor_label: Some("fc".into()),
                ..Default::default()
            },
            30,
        )
        .unwrap();
    engine
        .sync_branch(
            src_br,
            rs_transport.as_ref(),
            rs_br,
            SyncOptions {
                sync_id: "rs-init".into(),
                anchor_label: Some("rs".into()),
                ..Default::default()
            },
            30,
        )
        .unwrap();

    let mut updated_bytes = Vec::with_capacity(base_bytes.len() + 256);
    updated_bytes.extend_from_slice(&base_bytes[..64]);
    updated_bytes.extend_from_slice(&[0x7E; 256]);
    updated_bytes.extend_from_slice(&base_bytes[64..]);
    src_core
        .fs()
        .truncate(&src_ws, &src_sess, "/model.weights", 0, 39)
        .unwrap();
    src_core
        .fs()
        .write_file(&src_ws, &src_sess, "/model.weights", &updated_bytes, 40)
        .unwrap();
    src_core
        .ver()
        .publish_commit(src_br, Some("v2-shifted".into()), ChangeSummary::default(), 45)
        .unwrap();

    let fc_fault = FaultInjectingSyncTransport::new(fc_transport);
    let r_fc = engine
        .sync_branch(
            src_br,
            &fc_fault,
            fc_br,
            SyncOptions {
                sync_id: "fc-delta".into(),
                mode: SyncMode::Incremental,
                delta_mode: DeltaMode::FastCdc,
                anchor_label: Some("fc".into()),
                ..Default::default()
            },
            50,
        )
        .unwrap();
    assert_eq!(r_fc.delta_inodes_transferred, 1);
    assert_eq!(fc_fault.delta_calls(), 1);
    assert!(
        r_fc.bytes_transferred < 512 * 1024,
        "expected FastCDC delta << 2.5 MiB, transferred={}",
        r_fc.bytes_transferred
    );
    assert!(r_fc.bytes_saved > 2 * 1024 * 1024);

    let rs_fault = FaultInjectingSyncTransport::new(rs_transport);
    let r_rs = engine
        .sync_branch(
            src_br,
            &rs_fault,
            rs_br,
            SyncOptions {
                sync_id: "rs-delta".into(),
                mode: SyncMode::Incremental,
                delta_mode: DeltaMode::Rsync,
                anchor_label: Some("rs".into()),
                ..Default::default()
            },
            51,
        )
        .unwrap();
    assert_eq!(r_rs.delta_inodes_transferred, 1);
    assert_eq!(rs_fault.delta_calls(), 1);
    assert!(
        r_rs.bytes_transferred < 64 * 1024,
        "expected Rsync delta < 64 KiB, transferred={}",
        r_rs.bytes_transferred
    );
    assert!(r_rs.bytes_saved > 2 * 1024 * 1024);

    let (fc_ws, fc_sess) = open_ws(&dst_fastcdc_core, 2, VolumeId(2), fc_br);
    assert_eq!(
        dst_fastcdc_core
            .fs()
            .read_file(&fc_ws, &fc_sess, "/model.weights")
            .unwrap()
            .as_ref(),
        updated_bytes.as_slice()
    );

    let (rs_ws, rs_sess) = open_ws(&dst_rsync_core, 3, VolumeId(3), rs_br);
    assert_eq!(
        dst_rsync_core
            .fs()
            .read_file(&rs_ws, &rs_sess, "/model.weights")
            .unwrap()
            .as_ref(),
        updated_bytes.as_slice()
    );
}

#[test]
fn fault_injection_mid_transfer_and_checkpoint_resume() {
    let src_core = open_mem_core(1);
    let dst_core = open_mem_core(2);
    let (src_br, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (dst_br, dst_init_commit) = dst_core.init_volume(VolumeId(2), 0o755).unwrap();

    let (src_ws, src_sess) = open_ws(&src_core, 1, VolumeId(1), src_br);
    let mut payloads = Vec::new();
    for i in 0..5 {
        let p = deterministic_bytes(32 * 1024, 1000 + i as u64);
        src_core
            .fs()
            .write_file(
                &src_ws,
                &src_sess,
                &format!("/part_{i}.bin"),
                &p,
                20 + i as u64,
            )
            .unwrap();
        payloads.push(p);
    }
    src_core
        .ver()
        .publish_commit(src_br, Some("five-blobs".into()), ChangeSummary::default(), 40)
        .unwrap();

    let ckpt_dir = tempdir().unwrap();
    let ckpt_store = Arc::new(FileSyncCheckpointStore::open_dir(ckpt_dir.path()).unwrap());
    let audit = Arc::new(MemoryAuditSink::new(128));
    let engine = SyncEngine::new(src_core.meta().clone(), src_core.blob().clone())
        .with_checkpoint_store(ckpt_store.clone())
        .with_audit_sink(audit.clone());

    let local_transport = Arc::new(LocalPoolSyncTransport::new(
        dst_core.meta().clone(),
        dst_core.blob().clone(),
    ));
    let fault = FaultInjectingSyncTransport::new(local_transport);
    fault.set_fail_after_blobs(Some(2));

    let err = engine
        .sync_branch(
            src_br,
            &fault,
            dst_br,
            SyncOptions {
                sync_id: "resumable-job".into(),
                max_concurrency: 1,
                resume: false,
                ..Default::default()
            },
            50,
        )
        .unwrap_err();
    assert!(matches!(err, FsError::Io(_)));

    // INV-015: Target HEAD and readable tree MUST remain untouched
    let dst_branch_after_fail = dst_core.meta().get_branch(dst_br).unwrap().unwrap();
    assert_eq!(dst_branch_after_fail.head_commit, dst_init_commit);
    let (dst_ws, dst_sess) = open_ws(&dst_core, 2, VolumeId(2), dst_br);
    assert!(matches!(
        dst_core.fs().stat(&dst_ws, &dst_sess, "/part_0.bin"),
        Err(FsError::NotFound)
    ));

    let saved = ckpt_store.load("resumable-job").unwrap().unwrap();
    assert_eq!(saved.phase, SyncPhase::Aborted);
    assert_eq!(saved.transferred_blobs.len(), 2);

    // Clear mid-transfer fault, inject fail_before_publish
    fault.clear_faults();
    fault.reset_counters();
    fault.set_fail_before_publish(true);

    let err2 = engine
        .sync_branch(
            src_br,
            &fault,
            dst_br,
            SyncOptions {
                sync_id: "resumable-job".into(),
                max_concurrency: 1,
                resume: true,
                ..Default::default()
            },
            60,
        )
        .unwrap_err();
    assert!(matches!(err2, FsError::Io(_)));
    assert_eq!(fault.blob_calls(), 3);
    assert_eq!(
        dst_core.meta().get_branch(dst_br).unwrap().unwrap().head_commit,
        dst_init_commit
    );

    // Clear all faults and resume final publish: 0 blobs re-transferred
    fault.clear_faults();
    fault.reset_counters();
    let receipt = engine
        .sync_branch(
            src_br,
            &fault,
            dst_br,
            SyncOptions {
                sync_id: "resumable-job".into(),
                max_concurrency: 1,
                resume: true,
                ..Default::default()
            },
            70,
        )
        .unwrap();
    assert!(receipt.resumed_from_checkpoint);
    assert_eq!(fault.blob_calls(), 0);
    assert_eq!(receipt.blobs_transferred, 0);
    assert_eq!(receipt.blobs_skipped, 5);

    let (dst_ws2, dst_sess2) = open_ws(&dst_core, 3, VolumeId(2), dst_br);
    for (i, expected) in payloads.iter().enumerate() {
        assert_eq!(
            dst_core
                .fs()
                .read_file(&dst_ws2, &dst_sess2, &format!("/part_{i}.bin"))
                .unwrap()
                .as_ref(),
            expected.as_slice()
        );
    }

    let events = audit.recent(20).unwrap();
    assert!(events.iter().any(|e| e.action == AuditAction::SyncAbort));
    assert!(events.iter().any(|e| e.action == AuditAction::SyncPublish));
}

#[test]
fn target_divergence_and_rollback_abort_cleanly() {
    let src_core = open_mem_core(1);
    let dst_core = open_mem_core(2);
    let (src_br, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (dst_br, dst_c0) = dst_core.init_volume(VolumeId(2), 0o755).unwrap();

    let (src_ws, src_sess) = open_ws(&src_core, 1, VolumeId(1), src_br);
    src_core
        .fs()
        .write_file(
            &src_ws,
            &src_sess,
            "/doc.bin",
            &deterministic_bytes(16 * 1024, 90),
            20,
        )
        .unwrap();
    src_core
        .ver()
        .publish_commit(src_br, Some("src-1".into()), ChangeSummary::default(), 25)
        .unwrap();

    let ckpt_store = Arc::new(InMemorySyncCheckpointStore::new());
    let audit = Arc::new(MemoryAuditSink::new(64));
    let engine = SyncEngine::new(src_core.meta().clone(), src_core.blob().clone())
        .with_checkpoint_store(ckpt_store)
        .with_audit_sink(audit.clone());
    let local_transport = Arc::new(LocalPoolSyncTransport::new(
        dst_core.meta().clone(),
        dst_core.blob().clone(),
    ));
    let fault = FaultInjectingSyncTransport::new(local_transport);

    // 1. Interrupt before publish, then concurrently advance target HEAD -> SyncDiverged
    fault.set_fail_before_publish(true);
    assert!(
        engine
            .sync_branch(
                src_br,
                &fault,
                dst_br,
                SyncOptions {
                    sync_id: "diverge-head".into(),
                    ..Default::default()
                },
                30,
            )
            .is_err()
    );
    fault.clear_faults();

    let concurrent_c = dst_core
        .ver()
        .publish_commit(dst_br, Some("concurrent".into()), ChangeSummary::default(), 35)
        .unwrap();
    let res = engine.sync_branch(
        src_br,
        &fault,
        dst_br,
        SyncOptions {
            sync_id: "diverge-head".into(),
            resume: true,
            ..Default::default()
        },
        40,
    );
    assert!(matches!(res, Err(FsError::SyncDiverged(_))));
    assert_eq!(
        dst_core.meta().get_branch(dst_br).unwrap().unwrap().head_commit,
        concurrent_c.id
    );

    // 2. Interrupt before publish, then rollback target branch (bumping BranchEpoch) -> StaleEpoch
    fault.set_fail_before_publish(true);
    assert!(
        engine
            .sync_branch(
                src_br,
                &fault,
                dst_br,
                SyncOptions {
                    sync_id: "diverge-epoch".into(),
                    ..Default::default()
                },
                45,
            )
            .is_err()
    );
    fault.clear_faults();

    let rolled_back = dst_core.ver().rollback(dst_br, dst_c0, 48).unwrap();
    assert_eq!(rolled_back.epoch.0, 2);
    let res2 = engine.sync_branch(
        src_br,
        &fault,
        dst_br,
        SyncOptions {
            sync_id: "diverge-epoch".into(),
            resume: true,
            ..Default::default()
        },
        50,
    );
    assert!(matches!(res2, Err(FsError::StaleEpoch)));
    assert_eq!(
        dst_core.meta().get_branch(dst_br).unwrap().unwrap().head_commit,
        dst_c0
    );

    // 3. Simulated divergence at publish retires staged blobs and leaves target untouched (`INV-015`)
    fault.set_simulate_target_divergence(true);
    let res3 = engine.sync_branch(
        src_br,
        &fault,
        dst_br,
        SyncOptions {
            sync_id: "sim-diverge".into(),
            ..Default::default()
        },
        55,
    );
    assert!(matches!(res3, Err(FsError::SyncDiverged(_))));
    assert_eq!(
        dst_core.meta().get_branch(dst_br).unwrap().unwrap().head_commit,
        dst_c0
    );
    assert!(
        dst_core
            .meta()
            .list_objects()
            .unwrap()
            .iter()
            .all(|o| o.state != BlobState::Staged)
    );
    let events = audit.recent(20).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.action == AuditAction::SyncAbort && e.outcome == AuditOutcome::Denied)
    );
}

#[test]
fn bandwidth_and_concurrency_limits_enforced() {
    let src_core = open_mem_core(1);
    let dst_core = open_mem_core(2);
    let (src_br, _) = src_core.init_volume(VolumeId(1), 0o755).unwrap();
    let (dst_br, _) = dst_core.init_volume(VolumeId(2), 0o755).unwrap();

    let (src_ws, src_sess) = open_ws(&src_core, 1, VolumeId(1), src_br);
    for i in 0..6 {
        src_core
            .fs()
            .write_file(
                &src_ws,
                &src_sess,
                &format!("/bw_{i}.bin"),
                &deterministic_bytes(24 * 1024, 3000 + i as u64),
                20 + i as u64,
            )
            .unwrap();
    }
    src_core
        .ver()
        .publish_commit(src_br, Some("bw-batch".into()), ChangeSummary::default(), 40)
        .unwrap();

    let engine = SyncEngine::new(src_core.meta().clone(), src_core.blob().clone());
    let transport = LocalPoolSyncTransport::new(dst_core.meta().clone(), dst_core.blob().clone());

    let t0 = Instant::now();
    let receipt = engine
        .sync_branch(
            src_br,
            &transport,
            dst_br,
            SyncOptions {
                sync_id: "bw-capped".into(),
                max_bytes_per_sec: Some(144 * 1024),
                max_concurrency: 2,
                ..Default::default()
            },
            50,
        )
        .unwrap();
    let elapsed = t0.elapsed();

    assert_eq!(receipt.blobs_transferred, 6);
    assert_eq!(receipt.bytes_transferred, 6 * 24 * 1024);
    assert!(receipt.peak_concurrency >= 1 && receipt.peak_concurrency <= 2);
    assert!(
        elapsed >= Duration::from_millis(700),
        "expected token bucket pacing >= 700ms for 144 KiB @ 144 KiB/s, got {elapsed:?}"
    );
}
