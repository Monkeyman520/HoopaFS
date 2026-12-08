use std::sync::Arc;

use fs_core::{
    AuditAction, AuditEvent, AuditSink, BlobState, BranchEpoch, BranchId, CapabilitySet,
    ChangeSummary, CommitId, CoreConfig, DurabilityMode, FilesystemProfile, FilesystemProvider,
    FsError, FsResult, HoopaCore, MergeConflictKind, MetadataStore, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId, SetAttr, StagedMergeSession,
    StagedMergeStatus, VolumeId, WorkspaceId, XattrSetFlags,
};
use fs_storage::{
    DualRegionContainer, MemoryBlobStore, MemoryMetadataStore, PackConfig, PackSegmentStore,
    RedbSingleFileStore, RouteCMetadataStore, RouteDMetadataStore,
};
use fs_sync::{
    ConflictResolution, DiffEntryKind, MergeDriver, MergeDriverOutcome, MergeDriverRegistry,
    MergeEngine, compute_branch_diff, compute_commit_diff, find_lca,
};
use parking_lot::Mutex;
use tempfile::tempdir;

#[derive(Default)]
struct RecordingAuditSink {
    events: Mutex<Vec<AuditEvent>>,
}

impl AuditSink for RecordingAuditSink {
    fn record(&self, mut event: AuditEvent) -> FsResult<u64> {
        let mut g = self.events.lock();
        let seq = (g.len() + 1) as u64;
        event.seq = seq;
        g.push(event);
        Ok(seq)
    }

    fn recent(&self, limit: usize) -> FsResult<Vec<AuditEvent>> {
        let g = self.events.lock();
        let start = g.len().saturating_sub(limit);
        Ok(g[start..].to_vec())
    }
}

struct JsonPreferUnionDriver;

impl MergeDriver for JsonPreferUnionDriver {
    fn driver_name(&self) -> &str {
        "json_union"
    }

    fn merge_content(
        &self,
        _path: &str,
        _base: Option<&[u8]>,
        target: Option<&[u8]>,
        source: Option<&[u8]>,
    ) -> FsResult<MergeDriverOutcome> {
        let t = String::from_utf8_lossy(target.unwrap_or_default());
        let s = String::from_utf8_lossy(source.unwrap_or_default());
        let merged = format!("{{\"target\":{},\"source\":{}}}", t.trim(), s.trim());
        Ok(MergeDriverOutcome::Merged(merged.into_bytes()))
    }
}

fn default_ws(
    core: &HoopaCore,
    ws_id: u64,
    branch: BranchId,
) -> (fs_core::Workspace, fs_core::Session) {
    let ws = core.open_workspace(
        WorkspaceId(ws_id),
        VolumeId(1),
        branch,
        ROOT_INODE_ID,
        PortabilityProfile::Portable,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let sess = core.new_session(SessionId(ws_id), ws.id, "test");
    (ws, sess)
}

fn run_metadata_merge_sync_conformance(open_store: &dyn Fn() -> Arc<dyn MetadataStore>) {
    let store = open_store();
    let vol = VolumeId(1);
    let (main_br, c0) = store.init_volume(vol, 0o755, 100).unwrap();

    // Create two child commits on main and side branches
    let br_side = store
        .create_branch(vol, "side".into(), c0, 101)
        .unwrap()
        .id;
    let c_main = store
        .publish_commit(main_br, Some("main-1".into()), ChangeSummary::default(), 102)
        .unwrap()
        .id;
    let c_side = store
        .publish_commit(br_side, Some("side-1".into()), ChangeSummary::default(), 103)
        .unwrap()
        .id;

    // 1. publish_merge_commit creates two-parent commit and appends ChangeFeedEntry
    let merge_node = store
        .publish_merge_commit(
            vol,
            main_br,
            vec![c_main, c_side],
            Some("merge side into main".into()),
            ChangeSummary {
                created: 1,
                ..Default::default()
            },
            104,
        )
        .unwrap();
    assert_eq!(merge_node.parents, vec![c_main, c_side]);
    let main_meta = store.get_branch(main_br).unwrap().unwrap();
    assert_eq!(main_meta.head_commit, merge_node.id);
    let feed = store.watch_commits(main_br, 0, 10).unwrap();
    assert!(feed.iter().any(|e| e.commit_id == merge_node.id));

    // 2. put/get/list/delete_merge_session & persistence across reopen
    let sess_id = fs_core::MergeSessionId(store.allocate_ids(1).unwrap());
    let sess = StagedMergeSession {
        session_id: sess_id,
        volume_id: vol,
        target_branch: main_br,
        target_head_commit: merge_node.id,
        target_epoch: main_meta.epoch,
        source_commit: c_side,
        base_commit: Some(c0),
        status: StagedMergeStatus::InProgress,
        staged_blobs: vec![fs_core::BlobId(99)],
        conflicts: Vec::new(),
        clean_merged_paths: vec!["/a.txt".into()],
        created_ns: 105,
    };
    store.put_merge_session(sess.clone()).unwrap();
    assert_eq!(store.get_merge_session(sess_id).unwrap(), Some(sess.clone()));
    assert_eq!(
        store.list_merge_sessions(Some(main_br)).unwrap(),
        vec![sess.clone()]
    );

    let durable = store.capabilities().durable_persistence;
    let store2 = if durable {
        drop(store);
        let reopened = open_store();
        assert_eq!(
            reopened.get_merge_session(sess_id).unwrap(),
            Some(sess.clone())
        );
        assert_eq!(
            reopened.get_branch(main_br).unwrap().unwrap().head_commit,
            merge_node.id
        );
        assert!(reopened.delete_merge_session(sess_id).unwrap());
        assert_eq!(reopened.get_merge_session(sess_id).unwrap(), None);
        drop(reopened);

        let reopened2 = open_store();
        assert_eq!(reopened2.get_merge_session(sess_id).unwrap(), None);
        reopened2
    } else {
        assert!(store.delete_merge_session(sess_id).unwrap());
        assert_eq!(store.get_merge_session(sess_id).unwrap(), None);
        store
    };

    // 3. export_commit_tree / import_commit_snapshot / advance_branch_head_checked
    let export = store2.export_commit_tree(c_side).unwrap();
    assert_eq!(export.node.id, c_side);

    // Import into a fresh RouteC store (to test snapshot table isolation) without mutating HEAD (`INV-015`)
    let target_dir = tempdir().unwrap();
    let target_store = RouteCMetadataStore::open_dir(
        target_dir.path(),
        PoolId(2),
        DurabilityMode::Durable,
        None,
    )
    .unwrap();
    let (target_br, target_init) = target_store.init_volume(vol, 0o755, 200).unwrap();
    target_store.import_commit_snapshot(export.clone()).unwrap();
    // Idempotent second import
    target_store.import_commit_snapshot(export).unwrap();
    assert_eq!(
        target_store.get_branch(target_br).unwrap().unwrap().head_commit,
        target_init
    );

    // Wrong expected_head -> SyncDiverged
    let target_meta = target_store.get_branch(target_br).unwrap().unwrap();
    assert!(matches!(
        target_store.advance_branch_head_checked(
            target_br,
            CommitId(9999),
            target_meta.epoch,
            c_side,
            ChangeSummary::default(),
            201,
        ),
        Err(FsError::SyncDiverged(_))
    ));
    // Wrong epoch -> StaleEpoch
    assert!(matches!(
        target_store.advance_branch_head_checked(
            target_br,
            target_init,
            BranchEpoch(999),
            c_side,
            ChangeSummary::default(),
            202,
        ),
        Err(FsError::StaleEpoch)
    ));
    // Correct (head, epoch) -> advances cleanly
    let advanced = target_store
        .advance_branch_head_checked(
            target_br,
            target_init,
            target_meta.epoch,
            c_side,
            ChangeSummary::default(),
            203,
        )
        .unwrap();
    assert_eq!(advanced.head_commit, c_side);
}

#[test]
fn metadata_store_merge_sync_conformance_all_five_stores() {
    // 1. Memory
    run_metadata_merge_sync_conformance(&|| Arc::new(MemoryMetadataStore::new(PoolId(1))));

    // 2. RouteD
    let rd_dir = tempdir().unwrap();
    let rd_path = rd_dir.path().to_path_buf();
    run_metadata_merge_sync_conformance(&|| {
        Arc::new(
            RouteDMetadataStore::open_dir(&rd_path, PoolId(1), DurabilityMode::Durable, 64)
                .unwrap(),
        )
    });

    // 3. RouteC
    let rc_dir = tempdir().unwrap();
    let rc_path = rc_dir.path().to_path_buf();
    run_metadata_merge_sync_conformance(&|| {
        Arc::new(
            RouteCMetadataStore::open_dir(&rc_path, PoolId(1), DurabilityMode::Durable, None)
                .unwrap(),
        )
    });

    // 4. DualRegionContainer
    let dr_dir = tempdir().unwrap();
    let dr_path = dr_dir.path().join("dual.img");
    run_metadata_merge_sync_conformance(&|| {
        Arc::new(
            DualRegionContainer::open_file(
                &dr_path,
                PoolId(1),
                DurabilityMode::Durable,
                PoolReservesConfig::default(),
            )
            .unwrap(),
        )
    });

    // 5. RedbSingleFileStore
    let rs_dir = tempdir().unwrap();
    let rs_path = rs_dir.path().join("work.redb");
    run_metadata_merge_sync_conformance(&|| {
        Arc::new(
            RedbSingleFileStore::open_file(
                &rs_path,
                PoolId(1),
                None,
                DurabilityMode::Durable,
                PoolReservesConfig::default(),
            )
            .unwrap(),
        )
    });
}

#[test]
fn branch_and_commit_diff_covers_all_entry_kinds_and_posix_attrs() {
    let meta = Arc::new(MemoryMetadataStore::new(PoolId(1)));
    let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let core = HoopaCore::new(
        meta.clone(),
        blob.clone(),
        CoreConfig {
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Writeback,
            ..Default::default()
        },
    )
    .unwrap();

    let (main_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let (ws_m, sess_m) = default_ws(&core, 1, main_br);

    core.fs()
        .write_file(&ws_m, &sess_m, "/keep_mod.txt", b"v1", 10)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/to_del.txt", b"bye", 11)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/to_rename.txt", b"ren", 12)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/type_swap.txt", b"file", 13)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/meta_only.txt", b"same", 14)
        .unwrap();
    core.fs()
        .symlink(&ws_m, &sess_m, "/link_a", "/target_1", 15)
        .unwrap();
    let base_commit = core
        .ver()
        .publish_commit(main_br, Some("base".into()), ChangeSummary::default(), 16)
        .unwrap()
        .id;

    let feat_br = core
        .ver()
        .create_branch(VolumeId(1), "feat".into(), base_commit, 20)
        .unwrap()
        .id;
    let (ws_f, sess_f) = default_ws(&core, 2, feat_br);

    core.fs()
        .write_file(&ws_f, &sess_f, "/added.txt", b"new", 21)
        .unwrap();
    core.fs()
        .write_file(&ws_f, &sess_f, "/keep_mod.txt", b"v2-updated", 22)
        .unwrap();
    core.fs().unlink(&ws_f, &sess_f, "/to_del.txt").unwrap();
    core.fs()
        .rename(&ws_f, &sess_f, "/to_rename.txt", "/renamed.txt")
        .unwrap();
    core.fs().unlink(&ws_f, &sess_f, "/type_swap.txt").unwrap();
    core.fs()
        .mkdir(&ws_f, &sess_f, "/type_swap.txt", 0o755, 23)
        .unwrap();
    core.fs()
        .set_attr(
            &ws_f,
            &sess_f,
            "/meta_only.txt",
            SetAttr {
                mode: Some(0o600),
                ..Default::default()
            },
            23,
        )
        .unwrap();
    core.fs()
        .setxattr(
            &ws_f,
            &sess_f,
            "/meta_only.txt",
            "user.tag",
            b"v1",
            XattrSetFlags::Default,
            23,
        )
        .unwrap();
    core.fs()
        .link(&ws_f, &sess_f, "/meta_only.txt", "/meta_hardlink.txt")
        .unwrap();
    core.fs().unlink(&ws_f, &sess_f, "/link_a").unwrap();
    core.fs()
        .symlink(&ws_f, &sess_f, "/link_a", "/target_2", 24)
        .unwrap();
    let feat_commit = core
        .ver()
        .publish_commit(feat_br, Some("feat".into()), ChangeSummary::default(), 25)
        .unwrap()
        .id;

    let branch_diff =
        compute_branch_diff(meta.as_ref(), blob.as_ref(), main_br, feat_br).unwrap();
    let commit_diff =
        compute_commit_diff(meta.as_ref(), blob.as_ref(), base_commit, feat_commit).unwrap();
    assert_eq!(branch_diff.entries, commit_diff.entries);

    assert_eq!(
        branch_diff.get("/added.txt").unwrap().kind,
        DiffEntryKind::Added
    );
    assert_eq!(
        branch_diff.get("/to_del.txt").unwrap().kind,
        DiffEntryKind::Removed
    );
    assert_eq!(
        branch_diff.get("/keep_mod.txt").unwrap().kind,
        DiffEntryKind::Modified
    );
    assert_eq!(
        branch_diff.get("/type_swap.txt").unwrap().kind,
        DiffEntryKind::TypeChanged
    );
    assert_eq!(
        branch_diff.get("/link_a").unwrap().kind,
        DiffEntryKind::Modified
    );
    assert_eq!(
        branch_diff
            .get("/link_a")
            .unwrap()
            .target_symlink_target
            .as_deref(),
        Some("/target_2")
    );

    let meta_entry = branch_diff.get("/meta_only.txt").unwrap();
    assert_eq!(meta_entry.kind, DiffEntryKind::MetadataChanged);
    assert!(meta_entry.metadata_changes.contains(&"mode".to_string()));
    assert!(meta_entry.metadata_changes.contains(&"xattrs".to_string()));
    assert!(
        meta_entry
            .metadata_changes
            .contains(&"hardlink_targets".to_string())
    );
    assert_eq!(
        meta_entry.target_hardlink_targets,
        vec!["/meta_hardlink.txt".to_string()]
    );

    let hl_added = branch_diff.get("/meta_hardlink.txt").unwrap();
    assert_eq!(hl_added.kind, DiffEntryKind::Added);
    assert_eq!(
        hl_added.target_hardlink_targets,
        vec!["/meta_only.txt".to_string()]
    );

    assert!(
        branch_diff
            .renames
            .contains(&("/to_rename.txt".into(), "/renamed.txt".into()))
    );
    assert_eq!(
        branch_diff
            .get("/renamed.txt")
            .unwrap()
            .renamed_from
            .as_deref(),
        Some("/to_rename.txt")
    );
}

#[test]
fn three_way_merge_auto_merges_and_surfaces_all_conflict_kinds() {
    let meta = Arc::new(MemoryMetadataStore::new(PoolId(1)));
    let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let audit = Arc::new(RecordingAuditSink::default());
    let core = HoopaCore::new(
        meta.clone(),
        blob.clone(),
        CoreConfig {
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Writeback,
            ..Default::default()
        },
    )
    .unwrap();

    let (main_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
    let (ws_m, sess_m) = default_ws(&core, 1, main_br);

    core.fs()
        .write_file(
            &ws_m,
            &sess_m,
            "/auto.txt",
            b"line1\nline2\nline3\nline4\n",
            10,
        )
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/overlap.txt", b"a\nb\nc\n", 11)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/bin.dat", &[0, 1, 2, 3], 12)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/mod_del.txt", b"orig", 13)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/del_mod.txt", b"orig2", 14)
        .unwrap();
    let base_commit = core
        .ver()
        .publish_commit(main_br, Some("base".into()), ChangeSummary::default(), 15)
        .unwrap()
        .id;

    let side_br = core
        .ver()
        .create_branch(VolumeId(1), "side".into(), base_commit, 20)
        .unwrap()
        .id;
    let (ws_s, sess_s) = default_ws(&core, 2, side_br);

    // Target edits
    core.fs()
        .write_file(
            &ws_m,
            &sess_m,
            "/auto.txt",
            b"LINE1\nline2\nline3\nline4\n",
            21,
        )
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/overlap.txt", b"a\nTARGET\nc\n", 22)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/bin.dat", &[0, 9, 2, 3], 23)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/mod_del.txt", b"target-edited", 24)
        .unwrap();
    core.fs().unlink(&ws_m, &sess_m, "/del_mod.txt").unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/add_add.txt", b"target-add", 25)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/type_mm.txt", b"as-file", 26)
        .unwrap();
    core.fs()
        .write_file(&ws_m, &sess_m, "/only_target.txt", b"t-only", 27)
        .unwrap();
    let target_head = core
        .ver()
        .publish_commit(main_br, Some("target".into()), ChangeSummary::default(), 28)
        .unwrap()
        .id;

    // Source edits
    core.fs()
        .write_file(
            &ws_s,
            &sess_s,
            "/auto.txt",
            b"line1\nline2\nline3\nLINE4\n",
            31,
        )
        .unwrap();
    core.fs()
        .write_file(&ws_s, &sess_s, "/overlap.txt", b"a\nSOURCE\nc\n", 32)
        .unwrap();
    core.fs()
        .write_file(&ws_s, &sess_s, "/bin.dat", &[0, 8, 2, 3], 33)
        .unwrap();
    core.fs().unlink(&ws_s, &sess_s, "/mod_del.txt").unwrap();
    core.fs()
        .write_file(&ws_s, &sess_s, "/del_mod.txt", b"source-edited", 34)
        .unwrap();
    core.fs()
        .write_file(&ws_s, &sess_s, "/add_add.txt", b"source-add", 35)
        .unwrap();
    core.fs()
        .mkdir(&ws_s, &sess_s, "/type_mm.txt", 0o755, 36)
        .unwrap();
    core.fs()
        .write_file(&ws_s, &sess_s, "/only_source.txt", b"s-only", 37)
        .unwrap();
    let source_head = core
        .ver()
        .publish_commit(side_br, Some("source".into()), ChangeSummary::default(), 38)
        .unwrap()
        .id;

    assert_eq!(
        find_lca(meta.as_ref(), target_head, source_head).unwrap(),
        Some(base_commit)
    );

    let engine = MergeEngine::new(meta.clone(), blob.clone()).with_audit_sink(audit.clone());
    let session = engine.begin_merge(main_br, source_head, 40).unwrap();
    assert_eq!(session.status, StagedMergeStatus::InProgress);
    assert_eq!(session.base_commit, Some(base_commit));
    assert!(session.clean_merged_paths.contains(&"/auto.txt".to_string()));
    assert!(
        session
            .clean_merged_paths
            .contains(&"/only_source.txt".to_string())
    );

    // Verify INV-016: target HEAD and target files are untouched while merge is staged
    assert_eq!(
        meta.get_branch(main_br).unwrap().unwrap().head_commit,
        target_head
    );
    assert!(core.fs().stat(&ws_m, &sess_m, "/only_source.txt").is_err());

    let conflict_kind = |p: &str| {
        session
            .conflicts
            .iter()
            .find(|c| c.path == p)
            .map(|c| c.kind)
    };
    assert_eq!(
        conflict_kind("/overlap.txt"),
        Some(MergeConflictKind::ContentOverlap)
    );
    assert_eq!(
        conflict_kind("/bin.dat"),
        Some(MergeConflictKind::BinaryConflict)
    );
    assert_eq!(
        conflict_kind("/mod_del.txt"),
        Some(MergeConflictKind::ModifyDelete)
    );
    assert_eq!(
        conflict_kind("/del_mod.txt"),
        Some(MergeConflictKind::DeleteModify)
    );
    assert_eq!(
        conflict_kind("/add_add.txt"),
        Some(MergeConflictKind::AddAdd)
    );
    assert_eq!(
        conflict_kind("/type_mm.txt"),
        Some(MergeConflictKind::TypeMismatch)
    );

    // Cannot commit with unresolved conflicts
    assert!(matches!(
        engine.commit_merge(session.session_id, None, 41),
        Err(FsError::MergeConflict(_))
    ));

    // Resolve all conflicts using manual bytes, named drivers, and KeepDeleted
    engine
        .resolve_conflict(
            session.session_id,
            "/overlap.txt",
            ConflictResolution::ManualBytes(b"a\nMERGED\nc\n".to_vec()),
        )
        .unwrap();
    engine
        .resolve_conflict(
            session.session_id,
            "/bin.dat",
            ConflictResolution::Driver("theirs".into()),
        )
        .unwrap();
    engine
        .resolve_conflict(
            session.session_id,
            "/mod_del.txt",
            ConflictResolution::Driver("ours".into()),
        )
        .unwrap();
    engine
        .resolve_conflict(
            session.session_id,
            "/del_mod.txt",
            ConflictResolution::KeepDeleted,
        )
        .unwrap();
    engine
        .resolve_conflict(
            session.session_id,
            "/type_mm.txt",
            ConflictResolution::ManualBytes(b"resolved-file".to_vec()),
        )
        .unwrap();
    let ready = engine
        .resolve_conflict(
            session.session_id,
            "/add_add.txt",
            ConflictResolution::Driver("theirs".into()),
        )
        .unwrap();
    assert_eq!(ready.status, StagedMergeStatus::ReadyToCommit);

    let merge_commit = engine
        .commit_merge(session.session_id, Some("complete merge".into()), 50)
        .unwrap();
    assert_eq!(merge_commit.parents, vec![target_head, source_head]);
    assert_eq!(
        meta.get_branch(main_br).unwrap().unwrap().head_commit,
        merge_commit.id
    );
    assert_eq!(engine.get_session(session.session_id).unwrap(), None);
    assert!(meta.verify_integrity().unwrap().is_empty());

    // Read merged tree back via HoopaCore
    let read_str = |p: &str| -> String {
        let bytes = core.fs().read_file(&ws_m, &sess_m, p).unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    };
    assert_eq!(read_str("/auto.txt"), "LINE1\nline2\nline3\nLINE4\n");
    assert_eq!(read_str("/overlap.txt"), "a\nMERGED\nc\n");
    assert_eq!(read_str("/only_target.txt"), "t-only");
    assert_eq!(read_str("/only_source.txt"), "s-only");
    assert_eq!(read_str("/mod_del.txt"), "target-edited");
    assert_eq!(read_str("/add_add.txt"), "source-add");
    assert_eq!(read_str("/type_mm.txt"), "resolved-file");
    assert!(core.fs().stat(&ws_m, &sess_m, "/del_mod.txt").is_err());

    let bin_bytes = core.fs().read_file(&ws_m, &sess_m, "/bin.dat").unwrap();
    assert_eq!(&bin_bytes[..], &[0, 8, 2, 3]);

    // Verify AuditEvents recorded
    let events = audit.recent(10).unwrap();
    assert!(events.iter().any(|e| e.action == AuditAction::MergeBegin));
    assert!(events.iter().any(|e| e.action == AuditAction::MergeCommit));

    // LCA of merge_commit and source_head is now source_head
    assert_eq!(
        find_lca(meta.as_ref(), merge_commit.id, source_head).unwrap(),
        Some(source_head)
    );
}

#[test]
fn custom_merge_driver_dispatch_and_abort_and_persistence_inv016() {
    let dir = tempdir().unwrap();
    let meta_dir = dir.path().join("meta");
    let pack_dir = dir.path().join("pack");

    let open_core = || {
        let meta = Arc::new(
            RouteDMetadataStore::open_dir(&meta_dir, PoolId(1), DurabilityMode::Durable, 64)
                .unwrap(),
        );
        let blob = Arc::new(
            PackSegmentStore::open_dir(
                &pack_dir,
                PackConfig {
                    durability: DurabilityMode::Durable,
                    reserves: PoolReservesConfig::default(),
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        let core = HoopaCore::new(
            meta.clone(),
            blob.clone(),
            CoreConfig {
                profile: FilesystemProfile::DurableStorage,
                durability: DurabilityMode::Durable,
                ..Default::default()
            },
        )
        .unwrap();
        (core, meta, blob)
    };

    let (main_br, side_commit, target_head, session_id, staged_blobs) = {
        let (core, meta, blob) = open_core();
        let (main_br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let (ws_m, sess_m) = default_ws(&core, 1, main_br);
        core.fs()
            .write_file(&ws_m, &sess_m, "/cfg.json", b"{\"v\":0}", 10)
            .unwrap();
        core.fs()
            .write_file(&ws_m, &sess_m, "/conflict.txt", b"base", 11)
            .unwrap();
        let base = core
            .ver()
            .publish_commit(main_br, Some("base".into()), ChangeSummary::default(), 12)
            .unwrap()
            .id;

        let side_br = core
            .ver()
            .create_branch(VolumeId(1), "side".into(), base, 13)
            .unwrap()
            .id;
        let (ws_s, sess_s) = default_ws(&core, 2, side_br);

        core.fs()
            .write_file(&ws_m, &sess_m, "/cfg.json", b"1", 20)
            .unwrap();
        core.fs()
            .write_file(&ws_m, &sess_m, "/conflict.txt", b"target", 21)
            .unwrap();
        let target_head = core
            .ver()
            .publish_commit(main_br, Some("t".into()), ChangeSummary::default(), 22)
            .unwrap()
            .id;

        core.fs()
            .write_file(&ws_s, &sess_s, "/cfg.json", b"2", 30)
            .unwrap();
        core.fs()
            .write_file(&ws_s, &sess_s, "/conflict.txt", b"source", 31)
            .unwrap();
        let side_commit = core
            .ver()
            .publish_commit(side_br, Some("s".into()), ChangeSummary::default(), 32)
            .unwrap()
            .id;

        let mut drivers = MergeDriverRegistry::new();
        drivers.register_driver(Arc::new(JsonPreferUnionDriver));
        drivers.bind_extension("json", "json_union");

        let engine = MergeEngine::new(meta.clone(), blob.clone()).with_drivers(drivers);
        let session = engine.begin_merge(main_br, side_commit, 40).unwrap();

        // /cfg.json was cleanly auto-merged by custom json_union driver (`VER-011`)
        assert!(session.clean_merged_paths.contains(&"/cfg.json".to_string()));
        assert_eq!(session.conflicts.len(), 1);
        assert_eq!(session.conflicts[0].path, "/conflict.txt");
        assert!(!session.staged_blobs.is_empty());

        (
            main_br,
            side_commit,
            target_head,
            session.session_id,
            session.staged_blobs,
        )
    };

    // Reopen pool mid-conflict: session & staged blobs persist, target HEAD untouched (`INV-016`)
    {
        let (core, meta, blob) = open_core();
        assert_eq!(
            meta.get_branch(main_br).unwrap().unwrap().head_commit,
            target_head
        );

        let mut drivers = MergeDriverRegistry::new();
        drivers.register_driver(Arc::new(JsonPreferUnionDriver));
        drivers.bind_extension("json", "json_union");
        let engine = MergeEngine::new(meta.clone(), blob.clone()).with_drivers(drivers);

        let persisted = engine.get_session(session_id).unwrap().unwrap();
        assert_eq!(persisted.status, StagedMergeStatus::InProgress);
        assert_eq!(persisted.conflicts.len(), 1);

        // Abort merge discards staged work cleanly without altering target HEAD
        let aborted = engine.abort_merge(session_id, 50).unwrap();
        assert_eq!(aborted.status, StagedMergeStatus::Aborted);
        assert_eq!(engine.get_session(session_id).unwrap(), None);
        assert_eq!(
            meta.get_branch(main_br).unwrap().unwrap().head_commit,
            target_head
        );
        for bid in staged_blobs {
            if let Some(obj) = meta.get_object(bid).unwrap() {
                assert_eq!(obj.state, BlobState::Retired);
            }
        }

        // Now begin a new merge, advance target branch concurrently, and verify commit_merge fails cleanly
        let s2 = engine.begin_merge(main_br, side_commit, 60).unwrap();
        engine
            .resolve_conflict(
                s2.session_id,
                "/conflict.txt",
                ConflictResolution::ManualBytes(b"resolved".to_vec()),
            )
            .unwrap();
        core.ver()
            .publish_commit(
                main_br,
                Some("concurrent advance".into()),
                ChangeSummary::default(),
                61,
            )
            .unwrap();
        assert!(matches!(
            engine.commit_merge(s2.session_id, None, 62),
            Err(FsError::Conflict(_))
        ));

        // Rollback bumps epoch -> commit_merge fails with StaleEpoch
        core.ver().rollback(main_br, target_head, 63).unwrap();
        assert!(matches!(
            engine.commit_merge(s2.session_id, None, 64),
            Err(FsError::StaleEpoch)
        ));
    }
}
