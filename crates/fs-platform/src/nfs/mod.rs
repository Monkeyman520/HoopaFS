pub mod client;
pub mod rpc;
pub mod server;
pub mod xdr;

pub use client::{NfsDirPlusEntry, NfsFattr3, NfsV3BlobStore, NfsV3Client, NfsV3FrozenLower};

pub use rpc::{
    MOUNT_PROG, MOUNT_VERS, NFS_PROG, NFS_VERS, PMAP_PROG, PMAP_VERS, send_rpc_call,
};
#[cfg(target_os = "macos")]
pub use server::mount_macos_nfs;
pub use server::{
    NFS3_OK, NFS3ERR_ACCES, NFS3ERR_BADHANDLE, NFS3ERR_EXIST, NFS3ERR_INVAL, NFS3ERR_ISDIR,
    NFS3ERR_NOENT, NFS3ERR_NOSPC, NFS3ERR_NOTDIR, NFS3ERR_NOTEMPTY, NFS3ERR_NOTSUPP,
    NFS3ERR_ROFS, NFS3ERR_STALE, NfsV3Config, NfsV3LoopbackAdapter, NfsV3Server,
    build_macos_mount_nfs_args, fs_err_to_nfs3, probe_nfsv3_loopback,
};
pub use xdr::{XdrDecoder, XdrEncoder};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nfs::rpc::{
        MOUNTPROC3_EXPORT, MOUNTPROC3_MNT, MOUNTPROC3_NULL, MOUNTPROC3_UMNT, PMAPPROC_GETPORT,
    };
    use crate::nfs::server::{
        ACCESS3_DELETE, ACCESS3_MODIFY, ACCESS3_READ, DATA_SYNC, NFSPROC3_ACCESS, NFSPROC3_COMMIT,
        NFSPROC3_CREATE, NFSPROC3_FSINFO, NFSPROC3_FSSTAT, NFSPROC3_GETATTR, NFSPROC3_LOOKUP,
        NFSPROC3_MKDIR, NFSPROC3_MKNOD, NFSPROC3_NULL, NFSPROC3_PATHCONF, NFSPROC3_READ,
        NFSPROC3_READDIR, NFSPROC3_READDIRPLUS, NFSPROC3_READLINK, NFSPROC3_REMOVE,
        NFSPROC3_RENAME, NFSPROC3_RMDIR, NFSPROC3_SETATTR, NFSPROC3_SYMLINK, NFSPROC3_WRITE,
    };
    use fs_core::{
        CapabilitySet, FsError, PortabilityProfile, QuotaConfig, ROOT_INODE_ID,
        SessionId, VolumeId, WorkspaceId, now_unix_ns,
    };
    use fs_storage::{PoolOpenOptions, StorageBackendKind, open_pool};
    use tempfile::tempdir;
    use std::net::TcpStream;
    use std::path::Path;
    use std::sync::Arc;

    fn encode_sattr3_none(enc: &mut XdrEncoder, mode: Option<u32>, size: Option<u64>) {
        match mode {
            Some(m) => {
                enc.write_bool(true);
                enc.write_u32(m);
            }
            None => enc.write_bool(false),
        }
        enc.write_bool(false); // uid
        enc.write_bool(false); // gid
        match size {
            Some(s) => {
                enc.write_bool(true);
                enc.write_u64(s);
            }
            None => enc.write_bool(false),
        }
        enc.write_u32(0); // atime DONT_CHANGE
        enc.write_u32(0); // mtime DONT_CHANGE
    }

    fn skip_post_op_attr(dec: &mut XdrDecoder<'_>) {
        if dec.read_bool().unwrap() {
            let _ftype = dec.read_u32().unwrap();
            let _mode = dec.read_u32().unwrap();
            let _nlink = dec.read_u32().unwrap();
            let _uid = dec.read_u32().unwrap();
            let _gid = dec.read_u32().unwrap();
            let _size = dec.read_u64().unwrap();
            let _used = dec.read_u64().unwrap();
            let _maj = dec.read_u32().unwrap();
            let _min = dec.read_u32().unwrap();
            let _fsid = dec.read_u64().unwrap();
            let _fileid = dec.read_u64().unwrap();
            let _ = dec.read_u64().unwrap(); // atime
            let _ = dec.read_u64().unwrap(); // mtime
            let _ = dec.read_u64().unwrap(); // ctime
        }
    }

    fn skip_wcc_data(dec: &mut XdrDecoder<'_>) {
        if dec.read_bool().unwrap() {
            let _size = dec.read_u64().unwrap();
            let _mtime = dec.read_u64().unwrap();
            let _ctime = dec.read_u64().unwrap();
        }
        skip_post_op_attr(dec);
    }

    #[test]
    fn nfsv3_error_mapping_covers_spec_codes() {
        assert_eq!(fs_err_to_nfs3(&FsError::StaleEpoch), NFS3ERR_STALE);
        assert_eq!(fs_err_to_nfs3(&FsError::NotFound), NFS3ERR_NOENT);
        assert_eq!(fs_err_to_nfs3(&FsError::AlreadyExists), NFS3ERR_EXIST);
        assert_eq!(fs_err_to_nfs3(&FsError::NotADirectory), NFS3ERR_NOTDIR);
        assert_eq!(fs_err_to_nfs3(&FsError::IsADirectory), NFS3ERR_ISDIR);
        assert_eq!(
            fs_err_to_nfs3(&FsError::PermissionDenied("x".into())),
            NFS3ERR_ACCES
        );
        assert_eq!(fs_err_to_nfs3(&FsError::NoSpace), NFS3ERR_NOSPC);
        assert_eq!(
            fs_err_to_nfs3(&FsError::QuotaExceeded("q".into())),
            NFS3ERR_NOSPC
        );
        assert_eq!(fs_err_to_nfs3(&FsError::NotSupported), NFS3ERR_NOTSUPP);
    }

    #[test]
    fn macos_mount_nfs_args_are_deterministic() {
        let addr = "127.0.0.1:20490".parse().unwrap();
        let args = build_macos_mount_nfs_args(addr, "/hoopafs", Path::new("/tmp/mnt"), true);
        assert_eq!(
            args,
            vec![
                "-o",
                "nfsvers=3,tcp,port=20490,mountport=20490,nolock,noatime,rdonly",
                "127.0.0.1:/hoopafs",
                "/tmp/mnt",
            ]
        );
    }

    #[test]
    fn nfsv3_loopback_full_rpc_e2e_and_estale() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("nfs_e2e.redb");
        let core = Arc::new(
            open_pool(
                StorageBackendKind::RedbSingleFile {
                    path: db_path,
                    inline_threshold: None,
                },
                PoolOpenOptions::default(),
            )
            .unwrap(),
        );
        let (branch_id, base_commit) = core.init_volume(VolumeId(7), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(7),
            VolumeId(7),
            branch_id,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(7), WorkspaceId(7), "nfs-test");
        let provider: Arc<dyn fs_core::FilesystemProvider> = core.fs().clone();

        let mut srv = NfsV3Server::start(
            Arc::clone(&core),
            provider,
            ws.clone(),
            sess,
            NfsV3Config::default(),
        )
        .unwrap();
        let addr = srv.local_addr();
        let mut stream = TcpStream::connect(addr).unwrap();
        let mut xid = 1u32;
        let mut next_xid = || {
            let v = xid;
            xid += 1;
            v
        };

        // 1. PORTMAP GETPORT for NFS_PROG & MOUNT_PROG
        let mut pm_args = XdrEncoder::new();
        pm_args.write_u32(NFS_PROG);
        pm_args.write_u32(NFS_VERS);
        pm_args.write_u32(6); // TCP
        pm_args.write_u32(0);
        let pm_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            PMAP_PROG,
            PMAP_VERS,
            PMAPPROC_GETPORT,
            pm_args.as_slice(),
        )
        .unwrap();
        let port = XdrDecoder::new(&pm_rep).read_u32().unwrap();
        assert_eq!(port, u32::from(addr.port()));

        // 2. MOUNT NULL + EXPORT + MNT
        send_rpc_call(&mut stream, next_xid(), MOUNT_PROG, MOUNT_VERS, MOUNTPROC3_NULL, &[])
            .unwrap();
        let exp_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            MOUNT_PROG,
            MOUNT_VERS,
            MOUNTPROC3_EXPORT,
            &[],
        )
        .unwrap();
        let mut exp_dec = XdrDecoder::new(&exp_rep);
        assert!(exp_dec.read_bool().unwrap());
        assert_eq!(exp_dec.read_string().unwrap(), "/hoopafs");

        let mut mnt_args = XdrEncoder::new();
        mnt_args.write_string("/hoopafs");
        let mnt_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            MOUNT_PROG,
            MOUNT_VERS,
            MOUNTPROC3_MNT,
            mnt_args.as_slice(),
        )
        .unwrap();
        let mut mnt_dec = XdrDecoder::new(&mnt_rep);
        assert_eq!(mnt_dec.read_u32().unwrap(), 0);
        let root_fh = mnt_dec.read_opaque().unwrap().to_vec();

        // 3. NFS NULL + GETATTR + ACCESS + FSSTAT + FSINFO + PATHCONF
        send_rpc_call(&mut stream, next_xid(), NFS_PROG, NFS_VERS, NFSPROC3_NULL, &[]).unwrap();

        let mut ga_args = XdrEncoder::new();
        ga_args.write_opaque(&root_fh);
        let ga_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_GETATTR,
            ga_args.as_slice(),
        )
        .unwrap();
        let mut ga_dec = XdrDecoder::new(&ga_rep);
        assert_eq!(ga_dec.read_u32().unwrap(), NFS3_OK);
        assert_eq!(ga_dec.read_u32().unwrap(), 2); // NF3DIR

        let mut acc_args = XdrEncoder::new();
        acc_args.write_opaque(&root_fh);
        acc_args.write_u32(ACCESS3_READ | ACCESS3_MODIFY | ACCESS3_DELETE);
        let acc_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_ACCESS,
            acc_args.as_slice(),
        )
        .unwrap();
        let mut acc_dec = XdrDecoder::new(&acc_rep);
        assert_eq!(acc_dec.read_u32().unwrap(), NFS3_OK);
        skip_post_op_attr(&mut acc_dec);
        assert_eq!(
            acc_dec.read_u32().unwrap(),
            ACCESS3_READ | ACCESS3_MODIFY | ACCESS3_DELETE
        );

        for proc_id in [NFSPROC3_FSSTAT, NFSPROC3_FSINFO, NFSPROC3_PATHCONF] {
            let rep = send_rpc_call(
                &mut stream,
                next_xid(),
                NFS_PROG,
                NFS_VERS,
                proc_id,
                ga_args.as_slice(),
            )
            .unwrap();
            assert_eq!(XdrDecoder::new(&rep).read_u32().unwrap(), NFS3_OK);
        }

        // MKNOD rejected cleanly with NFS3ERR_NOTSUPP
        let mknod_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_MKNOD,
            &[],
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&mknod_rep).read_u32().unwrap(), NFS3ERR_NOTSUPP);

        // 4. MKDIR /work + CREATE /work/data.bin + WRITE + COMMIT + READ + SETATTR
        let mut mkdir_args = XdrEncoder::new();
        mkdir_args.write_opaque(&root_fh);
        mkdir_args.write_string("work");
        encode_sattr3_none(&mut mkdir_args, Some(0o755), None);
        let mkdir_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_MKDIR,
            mkdir_args.as_slice(),
        )
        .unwrap();
        let mut mk_dec = XdrDecoder::new(&mkdir_rep);
        assert_eq!(mk_dec.read_u32().unwrap(), NFS3_OK);
        assert!(mk_dec.read_bool().unwrap());
        let dir_fh = mk_dec.read_opaque().unwrap().to_vec();

        let mut create_args = XdrEncoder::new();
        create_args.write_opaque(&dir_fh);
        create_args.write_string("data.bin");
        create_args.write_u32(1); // GUARDED
        encode_sattr3_none(&mut create_args, Some(0o644), None);
        let cr_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_CREATE,
            create_args.as_slice(),
        )
        .unwrap();
        let mut cr_dec = XdrDecoder::new(&cr_rep);
        assert_eq!(cr_dec.read_u32().unwrap(), NFS3_OK);
        assert!(cr_dec.read_bool().unwrap());
        let file_fh = cr_dec.read_opaque().unwrap().to_vec();

        let payload = b"nfsv3-loopback-payload";
        let mut wr_args = XdrEncoder::new();
        wr_args.write_opaque(&file_fh);
        wr_args.write_u64(0);
        wr_args.write_u32(payload.len() as u32);
        wr_args.write_u32(DATA_SYNC);
        wr_args.write_opaque(payload);
        let wr_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_WRITE,
            wr_args.as_slice(),
        )
        .unwrap();
        let mut wr_dec = XdrDecoder::new(&wr_rep);
        assert_eq!(wr_dec.read_u32().unwrap(), NFS3_OK);
        skip_wcc_data(&mut wr_dec);
        assert_eq!(wr_dec.read_u32().unwrap(), payload.len() as u32);

        let mut commit_args = XdrEncoder::new();
        commit_args.write_opaque(&file_fh);
        commit_args.write_u64(0);
        commit_args.write_u32(payload.len() as u32);
        let commit_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_COMMIT,
            commit_args.as_slice(),
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&commit_rep).read_u32().unwrap(), NFS3_OK);

        let mut rd_args = XdrEncoder::new();
        rd_args.write_opaque(&file_fh);
        rd_args.write_u64(0);
        rd_args.write_u32(64);
        let rd_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_READ,
            rd_args.as_slice(),
        )
        .unwrap();
        let mut rd_dec = XdrDecoder::new(&rd_rep);
        assert_eq!(rd_dec.read_u32().unwrap(), NFS3_OK);
        skip_post_op_attr(&mut rd_dec);
        assert_eq!(rd_dec.read_u32().unwrap(), payload.len() as u32);
        assert!(rd_dec.read_bool().unwrap()); // eof
        assert_eq!(rd_dec.read_opaque().unwrap(), payload);

        // SETATTR truncate to 5 bytes
        let mut sa_args = XdrEncoder::new();
        sa_args.write_opaque(&file_fh);
        encode_sattr3_none(&mut sa_args, None, Some(5));
        sa_args.write_bool(false); // no guard
        let sa_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_SETATTR,
            sa_args.as_slice(),
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&sa_rep).read_u32().unwrap(), NFS3_OK);

        // 5. SYMLINK + READLINK + LOOKUP + RENAME + READDIR + READDIRPLUS
        let mut sym_args = XdrEncoder::new();
        sym_args.write_opaque(&dir_fh);
        sym_args.write_string("link.bin");
        encode_sattr3_none(&mut sym_args, None, None);
        sym_args.write_string("data.bin");
        let sym_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_SYMLINK,
            sym_args.as_slice(),
        )
        .unwrap();
        let mut sym_dec = XdrDecoder::new(&sym_rep);
        assert_eq!(sym_dec.read_u32().unwrap(), NFS3_OK);
        assert!(sym_dec.read_bool().unwrap());
        let sym_fh = sym_dec.read_opaque().unwrap().to_vec();

        let mut rl_args = XdrEncoder::new();
        rl_args.write_opaque(&sym_fh);
        let rl_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_READLINK,
            rl_args.as_slice(),
        )
        .unwrap();
        let mut rl_dec = XdrDecoder::new(&rl_rep);
        assert_eq!(rl_dec.read_u32().unwrap(), NFS3_OK);
        skip_post_op_attr(&mut rl_dec);
        assert_eq!(rl_dec.read_string().unwrap(), "data.bin");

        let mut ren_args = XdrEncoder::new();
        ren_args.write_opaque(&dir_fh);
        ren_args.write_string("data.bin");
        ren_args.write_opaque(&dir_fh);
        ren_args.write_string("final.bin");
        let ren_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_RENAME,
            ren_args.as_slice(),
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&ren_rep).read_u32().unwrap(), NFS3_OK);

        let mut lkp_args = XdrEncoder::new();
        lkp_args.write_opaque(&dir_fh);
        lkp_args.write_string("final.bin");
        let lkp_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_LOOKUP,
            lkp_args.as_slice(),
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&lkp_rep).read_u32().unwrap(), NFS3_OK);

        let mut rdp_args = XdrEncoder::new();
        rdp_args.write_opaque(&dir_fh);
        rdp_args.write_u64(0);
        rdp_args.write_opaque_fixed(&[0u8; 8]);
        rdp_args.write_u32(4096);
        rdp_args.write_u32(8192);
        let rdp_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_READDIRPLUS,
            rdp_args.as_slice(),
        )
        .unwrap();
        let mut rdp_dec = XdrDecoder::new(&rdp_rep);
        assert_eq!(rdp_dec.read_u32().unwrap(), NFS3_OK);
        skip_post_op_attr(&mut rdp_dec);
        let _ = rdp_dec.read_opaque_fixed(8).unwrap();
        let mut names = Vec::new();
        while rdp_dec.read_bool().unwrap() {
            let _fid = rdp_dec.read_u64().unwrap();
            names.push(rdp_dec.read_string().unwrap());
            let _cookie = rdp_dec.read_u64().unwrap();
            skip_post_op_attr(&mut rdp_dec);
            if rdp_dec.read_bool().unwrap() {
                let _ = rdp_dec.read_opaque().unwrap();
            }
        }
        assert!(names.contains(&"final.bin".to_string()));
        assert!(names.contains(&"link.bin".to_string()));

        // READDIR
        let mut rd_dir_args = XdrEncoder::new();
        rd_dir_args.write_opaque(&dir_fh);
        rd_dir_args.write_u64(0);
        rd_dir_args.write_opaque_fixed(&[0u8; 8]);
        rd_dir_args.write_u32(4096);
        let rd_dir_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_READDIR,
            rd_dir_args.as_slice(),
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&rd_dir_rep).read_u32().unwrap(), NFS3_OK);

        // 6. REMOVE + RMDIR
        for fname in ["final.bin", "link.bin"] {
            let mut rm_args = XdrEncoder::new();
            rm_args.write_opaque(&dir_fh);
            rm_args.write_string(fname);
            let rm_rep = send_rpc_call(
                &mut stream,
                next_xid(),
                NFS_PROG,
                NFS_VERS,
                NFSPROC3_REMOVE,
                rm_args.as_slice(),
            )
            .unwrap();
            assert_eq!(XdrDecoder::new(&rm_rep).read_u32().unwrap(), NFS3_OK);
        }

        let mut rmdir_args = XdrEncoder::new();
        rmdir_args.write_opaque(&root_fh);
        rmdir_args.write_string("work");
        let rmdir_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_RMDIR,
            rmdir_args.as_slice(),
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&rmdir_rep).read_u32().unwrap(), NFS3_OK);

        // 7. Rollback branch -> old root_fh MUST return NFS3ERR_STALE!
        core.ver()
            .rollback(ws.branch_id, base_commit, now_unix_ns())
            .unwrap();
        let stale_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_GETATTR,
            ga_args.as_slice(),
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&stale_rep).read_u32().unwrap(), NFS3ERR_STALE);

        // Re-MNT succeeds with new epoch FH
        let remnt_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            MOUNT_PROG,
            MOUNT_VERS,
            MOUNTPROC3_MNT,
            mnt_args.as_slice(),
        )
        .unwrap();
        let mut remnt_dec = XdrDecoder::new(&remnt_rep);
        assert_eq!(remnt_dec.read_u32().unwrap(), 0);
        let new_root_fh = remnt_dec.read_opaque().unwrap().to_vec();
        let mut new_ga = XdrEncoder::new();
        new_ga.write_opaque(&new_root_fh);
        let ok_rep = send_rpc_call(
            &mut stream,
            next_xid(),
            NFS_PROG,
            NFS_VERS,
            NFSPROC3_GETATTR,
            new_ga.as_slice(),
        )
        .unwrap();
        assert_eq!(XdrDecoder::new(&ok_rep).read_u32().unwrap(), NFS3_OK);

        // UMNT
        send_rpc_call(
            &mut stream,
            next_xid(),
            MOUNT_PROG,
            MOUNT_VERS,
            MOUNTPROC3_UMNT,
            mnt_args.as_slice(),
        )
        .unwrap();
        drop(stream);
        srv.stop();
    }

    #[test]
    fn nfsv3_client_blob_store_and_frozen_lower_e2e() {
        use fs_core::{BlobStore, FrozenLower, PoolReservesConfig, ReserveClass};

        let dir = tempdir().unwrap();
        let db_path = dir.path().join("nfs_client_e2e.redb");
        let core = Arc::new(
            open_pool(
                StorageBackendKind::RedbSingleFile {
                    path: db_path,
                    inline_threshold: None,
                },
                PoolOpenOptions::default(),
            )
            .unwrap(),
        );
        let (branch_id, _) = core.init_volume(VolumeId(12), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(12),
            VolumeId(12),
            branch_id,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(12), WorkspaceId(12), "nfs-client");
        let provider: Arc<dyn fs_core::FilesystemProvider> = core.fs().clone();

        let mut srv = NfsV3Server::start(
            Arc::clone(&core),
            provider.clone(),
            ws.clone(),
            sess.clone(),
            NfsV3Config::default(),
        )
        .unwrap();
        let addr = srv.local_addr();

        // Exercise NfsV3BlobStore over loopback TCP
        let blob_store = NfsV3BlobStore::connect(
            addr,
            "/hoopafs",
            "pool_blobs",
            PoolReservesConfig::default(),
            true,
        )
        .unwrap();
        let caps = blob_store.capabilities();
        assert!(caps.supports_remote_blob);
        assert!(caps.supports_range_read);
        assert!(!caps.shared_transaction_domain);

        let bid = blob_store.allocate_blob_id();
        let payload = b"hello-over-nfsv3-client-blob-store";
        let loc = blob_store
            .write_blob(bid, payload, ReserveClass::UserWrite)
            .unwrap();
        blob_store.verify_blob(&loc).unwrap();
        assert_eq!(
            blob_store.read_blob_range(&loc, 6, 4).unwrap().as_ref(),
            b"over"
        );

        // Exercise NfsV3FrozenLower over loopback TCP
        let lower = NfsV3FrozenLower::connect(addr, "/hoopafs").unwrap();
        let dir_ino = lower
            .lookup(lower.root_inode(), "pool_blobs")
            .unwrap()
            .unwrap();
        let entries = lower.readdir(dir_ino).unwrap();
        assert_eq!(entries.len(), 1);
        let file_meta = lower.stat(entries[0].inode_id).unwrap();
        assert_eq!(file_meta.size, payload.len() as u64);
        assert_eq!(
            lower.read_range(entries[0].inode_id, 0, payload.len()).unwrap().as_ref(),
            payload
        );

        blob_store.delete_blob(&loc).unwrap();
        srv.stop();
    }
}
