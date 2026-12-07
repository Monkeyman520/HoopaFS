use proto_common::FsError;
use proto_image::format::{ImageEntryKind, ImageFileEntry, ImageManifest, BLOCK_SIZE, HEADER_SIZE};
use proto_image::lazy_mount::write_pfs_from_parts;
use proto_image::{
    export_directory_tree, restore_directory_tree, LazyImageMount, WritableOverlayMount,
};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use tempfile::tempdir;

#[test]
fn lazy_mount_detects_single_byte_bitflip_and_avoids_full_scan() {
    let tmp = tempdir().unwrap();
    let src = tmp.path().join("src");
    fs::create_dir_all(&src).unwrap();

    // 4 blocks = 256 KiB total across 2 files
    let big1 = vec![0x11u8; 200 * 1024];
    let big2 = vec![0x22u8; 64 * 1024];
    fs::write(src.join("a.bin"), &big1).unwrap();
    fs::write(src.join("b.bin"), &big2).unwrap();

    let pfs = tmp.path().join("work.pfs");
    export_directory_tree(&src, &pfs).unwrap();
    let pfs_len = fs::metadata(&pfs).unwrap().len();

    {
        let mount = LazyImageMount::open_lazy(&pfs).unwrap();
        // Lazy mount reads only Header/Manifest/Merkle, NOT the 264 KiB data blocks
        assert!(mount.bytes_read() < pfs_len / 2);

        // Read 128 bytes at offset 100 from b.bin (only reads block 3 / 4, NOT all blocks!)
        let before = mount.bytes_read();
        let slice = mount.read_file_range("b.bin", 100, 128).unwrap();
        assert_eq!(slice, vec![0x22u8; 128]);
        assert!(mount.bytes_read() - before <= BLOCK_SIZE as u64);

        // Writable overlay does NOT mutate work.pfs and flags self_contained = false
        let ov = WritableOverlayMount::new(&mount);
        assert!(!ov.self_contained);
        ov.write_file("b.bin", b"overlaid").unwrap();
        assert_eq!(ov.read_file("b.bin").unwrap(), b"overlaid");
        assert_eq!(mount.read_file_range("b.bin", 0, 8).unwrap(), vec![0x22u8; 8]);
    }

    // Flip 1 byte inside block 0 (a.bin); b.bin still reads & verifies cleanly,
    // while reading a.bin detects CorruptionDetected immediately! (INV-026, INV-031)
    let hdr_off = {
        let m = LazyImageMount::open_lazy(&pfs).unwrap();
        m.header.data_offset
    };
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&pfs).unwrap();
        f.seek(SeekFrom::Start(hdr_off + 123)).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).unwrap();
        byte[0] ^= 0x01;
        f.seek(SeekFrom::Start(hdr_off + 123)).unwrap();
        f.write_all(&byte).unwrap();
        f.sync_all().unwrap();
    }

    let mount2 = LazyImageMount::open_lazy(&pfs).unwrap();
    assert!(matches!(
        mount2.read_file_range("a.bin", 0, 64),
        Err(FsError::CorruptionDetected(_))
    ));
    // Uncorrupted block for b.bin still passes O(log N) Merkle proof!
    assert_eq!(mount2.read_file_range("b.bin", 0, 16).unwrap(), vec![0x22u8; 16]);
}

#[test]
fn rejects_unknown_required_features_path_escapes_and_resource_bombs() {
    let tmp = tempdir().unwrap();

    // 1. Unknown required feature flag
    let p_feat = tmp.path().join("bad_feat.pfs");
    let valid_manifest = ImageManifest {
        entries: vec![ImageFileEntry {
            path: "ok.txt".into(),
            kind: ImageEntryKind::File,
            mode: 0o644,
            size: 3,
            data_offset: 0,
            symlink_target: None,
        }],
        diagnostics: vec![],
    };
    write_pfs_from_parts(&p_feat, &valid_manifest, b"abc", 1 << 42, 0).unwrap();
    assert!(matches!(
        LazyImageMount::open_lazy(&p_feat),
        Err(FsError::CapabilityUnsupported(_))
    ));

    // 2. Path traversal escape (`../evil`)
    let p_esc = tmp.path().join("bad_escape.pfs");
    let esc_manifest = ImageManifest {
        entries: vec![ImageFileEntry {
            path: "../evil.txt".into(),
            kind: ImageEntryKind::File,
            mode: 0o644,
            size: 3,
            data_offset: 0,
            symlink_target: None,
        }],
        diagnostics: vec![],
    };
    write_pfs_from_parts(&p_esc, &esc_manifest, b"abc", 0, 0).unwrap();
    assert!(matches!(
        LazyImageMount::open_lazy(&p_esc),
        Err(FsError::InvalidArgument(_))
    ));

    // 3. Header length / resource bomb manipulation
    let p_bomb = tmp.path().join("bad_bomb.pfs");
    write_pfs_from_parts(&p_bomb, &valid_manifest, b"abc", 0, 0).unwrap();
    let mut raw = fs::read(&p_bomb).unwrap();
    // Overwrite manifest_len (bytes 40..48) to huge 10 GiB and recompute header CRC
    raw[40..48].copy_from_slice(&(10u64 * 1024 * 1024 * 1024).to_le_bytes());
    let new_crc = crc32fast::hash(&raw[..HEADER_SIZE - 4]);
    raw[HEADER_SIZE - 4..HEADER_SIZE].copy_from_slice(&new_crc.to_le_bytes());
    fs::write(&p_bomb, &raw).unwrap();
    assert!(matches!(
        LazyImageMount::open_lazy(&p_bomb),
        Err(FsError::InvalidArgument(_))
    ));
}

#[test]
fn multi_repo_git_export_restore_and_external_diagnostics() {
    let tmp = tempdir().unwrap();
    let ws = tmp.path().join("ws");
    fs::create_dir_all(ws.join("repo-a/.git/objects/pack")).unwrap();
    fs::create_dir_all(ws.join("repo-a/src")).unwrap();
    fs::create_dir_all(ws.join("repo-b/.git/objects/info")).unwrap();

    fs::write(ws.join("repo-a/.git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::write(ws.join("repo-a/.git/objects/pack/pack-01.idx"), b"PACKIDX").unwrap();
    fs::write(ws.join("repo-a/src/lib.rs"), b"pub fn hi() {}\n").unwrap();
    fs::write(ws.join("repo-a/.gitattributes"), b"*.bin filter=lfs diff=lfs\n").unwrap();
    fs::write(ws.join("repo-b/.git/objects/info/alternates"), b"/external/objs\n").unwrap();

    let pfs = tmp.path().join("ws.pfs");
    let manifest = export_directory_tree(&ws, &pfs).unwrap();
    assert!(manifest.diagnostics.iter().any(|d| d.code == "GIT_LFS"));
    assert!(manifest.diagnostics.iter().any(|d| d.code == "GIT_ALTERNATES"));

    let restored = tmp.path().join("restored");
    let diags = restore_directory_tree(&pfs, &restored).unwrap();
    assert_eq!(diags.len(), manifest.diagnostics.len());
    assert_eq!(
        fs::read(restored.join("repo-a/src/lib.rs")).unwrap(),
        b"pub fn hi() {}\n"
    );
    assert_eq!(
        fs::read(restored.join("repo-a/.git/objects/pack/pack-01.idx")).unwrap(),
        b"PACKIDX"
    );
}
