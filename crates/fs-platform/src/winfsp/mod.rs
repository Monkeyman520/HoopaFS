pub mod dispatcher;
#[cfg(not(target_os = "windows"))]
pub mod stub;
#[cfg(target_os = "windows")]
pub mod windows;

pub use dispatcher::{
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_READONLY,
    FILE_DELETE_ON_CLOSE, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_READ_DATA,
    FILE_WRITE_DATA, FSP_CLEANUP_DELETE, STATUS_ACCESS_DENIED, STATUS_DIRECTORY_NOT_EMPTY,
    STATUS_DISK_FULL, STATUS_END_OF_FILE, STATUS_FILE_INVALID, STATUS_FILE_IS_A_DIRECTORY,
    STATUS_INVALID_HANDLE, STATUS_NOT_A_DIRECTORY, STATUS_NOT_SUPPORTED,
    STATUS_OBJECT_NAME_COLLISION, STATUS_OBJECT_NAME_NOT_FOUND, STATUS_SUCCESS,
    WinFspDirEntry, WinFspDispatcher, WinFspError, WinFspFileInfo, WinFspVolumeInfo,
    fs_err_to_ntstatus,
};
#[cfg(not(target_os = "windows"))]
pub use stub::{WinFspAdapter, WinFspMount, probe_winfsp};
#[cfg(target_os = "windows")]
pub use windows::{WinFspAdapter, WinFspLibrary, WinFspMount, probe_winfsp};

#[cfg(test)]
mod tests {
    use super::*;
    use fs_core::{
        CapabilitySet, CoreConfig, DurabilityMode, FilesystemProfile, FsError, HoopaCore, MountKind,
        PoolId, PoolReservesConfig, PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId,
        VolumeId, WorkspaceId, now_unix_ns,
    };
    use fs_storage::{MemoryBlobStore, MemoryMetadataStore};
    use std::sync::Arc;

    fn setup_core() -> (
        Arc<HoopaCore>,
        fs_core::Workspace,
        fs_core::Session,
        fs_core::CommitId,
    ) {
        let meta = Arc::new(MemoryMetadataStore::new(PoolId(1)));
        let blob = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
        let cfg = CoreConfig {
            profile: FilesystemProfile::EphemeralAgent,
            durability: DurabilityMode::Volatile,
            ..Default::default()
        };
        let core = Arc::new(HoopaCore::new(meta, blob, cfg).unwrap());
        let (branch_id, root_commit) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            branch_id,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(1), WorkspaceId(1), "winfsp-test");
        (core, ws, sess, root_commit)
    }

    #[test]
    fn winfsp_probe_and_missing_dll_fail_closed_inv025() {
        let caps = probe_winfsp();
        assert_eq!(caps.kind, MountKind::WinFsp);
        if !caps.supported {
            let (core, ws, sess, _) = setup_core();
            let provider: Arc<dyn fs_core::FilesystemProvider> = core.fs().clone();
            let err = WinFspMount::mount(
                core,
                provider,
                ws,
                sess,
                "H:\\",
                "HoopaFS",
                false,
            )
            .err()
            .expect("missing winfsp-x64.dll must fail closed");
            assert!(matches!(err, FsError::CapabilityUnsupported(_)));
        }
    }

    #[test]
    fn winfsp_dispatcher_crud_rename_readdir_and_estale() {
        let (core, ws, sess, base_commit) = setup_core();
        let provider: Arc<dyn fs_core::FilesystemProvider> = core.fs().clone();
        let disp = WinFspDispatcher::new(
            Arc::clone(&core),
            Arc::clone(&provider),
            ws.clone(),
            sess.clone(),
            "HoopaTest",
            false,
        );

        let vi = disp.get_volume_info().unwrap();
        assert_eq!(vi.volume_label, "HoopaTest");
        assert!(vi.total_size > 0);

        // Create directory and file
        let (dir_ctx, dir_info) = disp
            .create("\\src", FILE_DIRECTORY_FILE, 0, FILE_ATTRIBUTE_DIRECTORY, 0)
            .unwrap();
        assert_ne!(dir_info.file_attributes & FILE_ATTRIBUTE_DIRECTORY, 0);
        disp.close(dir_ctx).unwrap();

        let (file_ctx, _) = disp
            .create(
                "\\src\\hello.txt",
                FILE_NON_DIRECTORY_FILE,
                FILE_READ_DATA | FILE_WRITE_DATA,
                FILE_ATTRIBUTE_NORMAL,
                0,
            )
            .unwrap();
        let (written, info_after_write) = disp
            .write(file_ctx, 0, b"hello winfsp", false, false)
            .unwrap();
        assert_eq!(written, 12);
        assert_eq!(info_after_write.file_size, 12);

        let read_back = disp.read(file_ctx, 0, 64).unwrap();
        assert_eq!(read_back, b"hello winfsp");

        // Flush + truncate
        let flushed = disp.flush(Some(file_ctx)).unwrap().unwrap();
        assert_eq!(flushed.file_size, 12);
        let resized = disp.set_file_size(file_ctx, 5, false).unwrap();
        assert_eq!(resized.file_size, 5);
        assert_eq!(disp.read(file_ctx, 0, 64).unwrap(), b"hello");
        disp.cleanup(file_ctx, None, 0).unwrap();
        disp.close(file_ctx).unwrap();

        // Open + Rename + ReadDirectory
        let (open_ctx, _) = disp
            .open("\\src\\hello.txt", FILE_NON_DIRECTORY_FILE, FILE_READ_DATA)
            .unwrap();
        disp.rename(open_ctx, "\\src\\hello.txt", "\\src\\renamed.txt", false)
            .unwrap();
        disp.close(open_ctx).unwrap();

        let (dir_ctx2, _) = disp.open("\\src", FILE_DIRECTORY_FILE, FILE_READ_DATA).unwrap();
        let entries = disp.read_directory(dir_ctx2, Some("*.txt"), None, 32).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "renamed.txt");

        // Non-empty directory cannot be deleted
        let non_empty_err = disp.can_delete(dir_ctx2, "\\src").unwrap_err();
        assert_eq!(non_empty_err.nt_status, STATUS_DIRECTORY_NOT_EMPTY);
        disp.close(dir_ctx2).unwrap();

        // Rollback branch -> existing open context MUST fail with StaleEpoch (STATUS_FILE_INVALID)
        let (stale_ctx, _) = disp
            .open("\\src\\renamed.txt", FILE_NON_DIRECTORY_FILE, FILE_READ_DATA)
            .unwrap();
        let rolled = core
            .ver()
            .rollback(ws.branch_id, base_commit, now_unix_ns())
            .unwrap();
        disp.invalidate_branch(ws.branch_id, rolled.epoch);

        let stale_err = disp.read(stale_ctx, 0, 16).unwrap_err();
        assert_eq!(stale_err.fs_error, FsError::StaleEpoch);
        assert_eq!(stale_err.nt_status, STATUS_FILE_INVALID);
        disp.close(stale_ctx).unwrap();

        // Delete-on-close cleanup
        let (del_ctx, _) = disp
            .create(
                "\\temp.txt",
                FILE_NON_DIRECTORY_FILE | FILE_DELETE_ON_CLOSE,
                FILE_READ_DATA | FILE_WRITE_DATA,
                FILE_ATTRIBUTE_NORMAL,
                0,
            )
            .unwrap();
        disp.cleanup(del_ctx, Some("\\temp.txt"), FSP_CLEANUP_DELETE)
            .unwrap();
        disp.close(del_ctx).unwrap();
        let missing = disp
            .open("\\temp.txt", FILE_NON_DIRECTORY_FILE, FILE_READ_DATA)
            .unwrap_err();
        assert_eq!(missing.nt_status, STATUS_OBJECT_NAME_NOT_FOUND);
    }
}
