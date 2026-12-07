use proto_common::{BranchId, DurabilityMode, FsError, HandleFastPath, WorkspaceId};
use proto_io::{HandleCapabilities, HandleIoEngine};
use proto_layout::{PackConfig, PackSegmentStore};
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn handle_fast_path_enforces_namespace_caps_quota_and_estale() {
    let tmp = tempdir().unwrap();
    let pack = Arc::new(PackSegmentStore::open(tmp.path(), PackConfig::default()).unwrap());
    let io = HandleIoEngine::new(pack);

    let ws = WorkspaceId(1);
    let b = BranchId(0);
    io.set_workspace_quota(ws, 4096, 1024);

    // INV-012: namespace root escape rejected
    let esc = io.open(
        ws,
        b,
        "../../etc/passwd",
        false,
        HandleCapabilities {
            can_read: true,
            can_write: false,
        },
    );
    assert!(matches!(esc, Err(FsError::InvalidArgument(_))));

    let h = io
        .open(
            ws,
            b,
            "src/app.rs",
            true,
            HandleCapabilities {
                can_read: true,
                can_write: true,
            },
        )
        .unwrap();

    // Vectored writev + readv
    let n = io.writev(&h, 0, &[b"hello ", b"vectored ", b"io"]).unwrap();
    assert_eq!(n, 17);
    let parts = io.readv(&h, 0, &[6, 9, 3]).unwrap();
    assert_eq!(&parts[0][..], b"hello ");
    assert_eq!(&parts[1][..], b"vectored ");
    assert_eq!(&parts[2][..], b"io");

    // read_into
    let mut dst = [0u8; 8];
    let rn = io.read_into(&h, 6, &mut dst).unwrap();
    assert_eq!(rn, 8);
    assert_eq!(&dst, b"vectored");

    // batch_stat sees unified dirty state (INV-013)
    let stats = io.batch_stat(ws, b, &["src/app.rs"]).unwrap();
    assert_eq!(stats[0].size, 17);

    // DualTrackQuota enforced on fast path (INV-021)
    let over = io.write_at(&h, 0, &[0x99u8; 2048]);
    assert_eq!(over, Err(FsError::NoSpace));

    // Flush to Pack & verify reading back
    io.flush_inode(&h, DurabilityMode::Writeback).unwrap();
    assert_eq!(&io.read_at(&h, 0, 17).unwrap()[..], b"hello vectored io");

    // Capability revocation (INV-021)
    let h2 = io
        .open(
            WorkspaceId(2),
            b,
            "src/app.rs",
            false,
            HandleCapabilities {
                can_read: true,
                can_write: false,
            },
        )
        .unwrap();
    io.revoke_workspace(WorkspaceId(2));
    assert!(matches!(
        io.read_at(&h2, 0, 5),
        Err(FsError::CapabilityUnsupported(_))
    ));

    // Rollback BranchEpoch invalidates old handle with ESTALE (INV-029)
    io.rollback_increment_epoch(b).unwrap();
    assert_eq!(io.read_at(&h, 0, 5), Err(FsError::StaleEpoch));
    assert_eq!(io.write_at(&h, 0, b"x"), Err(FsError::StaleEpoch));
}
