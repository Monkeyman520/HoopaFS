use proto_common::{BlobId, BlobStore, DurabilityMode};
use proto_layout::layout::MemFrozenLower;
use proto_layout::{
    CopyUpPolicy, DualRegionContainer, FileLayoutConfig, FileLayoutEngine, PackConfig,
    PackSegmentStore, PinGuard, RedbSingleFileStore,
};
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn pack_compaction_respects_reader_pin_and_reclaims_after_release() {
    let tmp = tempdir().unwrap();
    let pack = Arc::new(
        PackSegmentStore::open(
            tmp.path(),
            PackConfig {
                segment_size_bytes: 256, // force rotation quickly
            },
        )
        .unwrap(),
    );

    // Write 3 blobs of 150 bytes each -> seg 1 has blob 1, seg 2 has blob 2, seg 3 has blob 3.
    let data1 = vec![0x11u8; 150];
    let data2 = vec![0x22u8; 150];
    let data3 = vec![0x33u8; 150];
    let loc1 = pack.put_blob(BlobId(1), &data1, DurabilityMode::Durable).unwrap();
    assert_eq!(loc1.segment_id, 1);
    pack.put_blob(BlobId(2), &data2, DurabilityMode::Durable).unwrap();
    pack.put_blob(BlobId(3), &data3, DurabilityMode::Durable).unwrap();

    // Hold a ReaderPin on segment 1 while compacting segment 1!
    let pin = PinGuard::acquire(pack.index(), 1, loc1.location_gen).unwrap();
    let rep = pack.compact_segment(1, DurabilityMode::Durable).unwrap();
    assert_eq!(rep.blobs_migrated, 1);
    assert!(!rep.old_segment_reclaimed);
    assert!(pack.segment_exists_on_disk(1));

    // LocationGeneration must have incremented for BlobId(1)
    let new_loc = pack.index().get_location(BlobId(1)).unwrap();
    assert_ne!(new_loc.segment_id, 1);
    assert_eq!(new_loc.location_gen.0, loc1.location_gen.0 + 1);
    assert_eq!(pack.get_blob(BlobId(1)).unwrap(), data1);

    // Drop ReaderPin and reclaim retired segment 1 (INV-023)
    drop(pin);
    assert!(pack.try_reclaim_retired_segment(1).unwrap());
    assert!(!pack.segment_exists_on_disk(1));
}

#[test]
fn extent_copy_up_vs_full_copy_up_and_eof_zero_fill() {
    let tmp = tempdir().unwrap();
    let pack = Arc::new(PackSegmentStore::open(tmp.path(), PackConfig::default()).unwrap());
    let engine = FileLayoutEngine::new(
        Arc::clone(&pack),
        FileLayoutConfig {
            inline_threshold: 256,
            chunk_size: 64 * 1024,
        },
    );

    let lower = MemFrozenLower {
        data: vec![0xAAu8; 1024 * 1024], // 1 MiB frozen lower
    };

    // Extent Copy-up: partial 4 KiB overwrite should only write 4 KiB to BlobStore!
    let mut ext_layout = FileLayoutEngine::<PackSegmentStore>::create_from_lower(&lower);
    let before = engine.bytes_written_to_store();
    engine
        .write_at(
            &mut ext_layout,
            4096,
            &[0xBBu8; 4096],
            CopyUpPolicy::ExtentCopyUp,
            Some(&lower),
            DurabilityMode::Writeback,
        )
        .unwrap();
    let ext_written = engine.bytes_written_to_store() - before;
    assert_eq!(ext_written, 4096);

    // Verify reads across LowerRef + Delta + LowerRef + EOF-extension hole
    engine
        .write_at(
            &mut ext_layout,
            1024 * 1024 + 4096,
            b"TAIL",
            CopyUpPolicy::ExtentCopyUp,
            Some(&lower),
            DurabilityMode::Writeback,
        )
        .unwrap();
    let mid = engine
        .read_range(&ext_layout, 4090, 4110, Some(&lower))
        .unwrap();
    assert_eq!(&mid[..6], &[0xAAu8; 6]);
    assert_eq!(&mid[6..6 + 4096], &[0xBBu8; 4096]);
    assert_eq!(&mid[6 + 4096..], &[0xAAu8; 8]);

    let gap_and_tail = engine
        .read_range(&ext_layout, 1024 * 1024, 4100, Some(&lower))
        .unwrap();
    assert_eq!(&gap_and_tail[..4096], &[0u8; 4096]);
    assert_eq!(&gap_and_tail[4096..], b"TAIL");

    // Full Copy-up writes entire 1 MiB file on partial overwrite
    let mut full_layout = FileLayoutEngine::<PackSegmentStore>::create_from_lower(&lower);
    let before_full = engine.bytes_written_to_store();
    engine
        .write_at(
            &mut full_layout,
            4096,
            &[0xCCu8; 4096],
            CopyUpPolicy::FullCopyUp,
            Some(&lower),
            DurabilityMode::Writeback,
        )
        .unwrap();
    let full_written = engine.bytes_written_to_store() - before_full;
    assert_eq!(full_written, 1024 * 1024);
}

#[test]
fn single_file_redb_and_dual_region_reopen_roundtrip() {
    let tmp = tempdir().unwrap();
    let redb_path = tmp.path().join("live.redb");
    {
        let r = RedbSingleFileStore::open(&redb_path, 1024, 64 * 1024, DurabilityMode::Durable)
            .unwrap();
        r.put_file(1, b"small inline").unwrap();
        r.put_file(2, &vec![0x5Au8; 10_000]).unwrap();
        assert_eq!(r.get_file(1).unwrap(), b"small inline");
        assert_eq!(r.get_file(2).unwrap(), vec![0x5Au8; 10_000]);
    }
    let r2 =
        RedbSingleFileStore::open(&redb_path, 1024, 64 * 1024, DurabilityMode::Durable).unwrap();
    assert_eq!(r2.get_file(2).unwrap(), vec![0x5Au8; 10_000]);
    drop(r2);

    let dual_path = tmp.path().join("live.dual");
    {
        let d = DualRegionContainer::open(&dual_path, DurabilityMode::Durable).unwrap();
        d.put_file(1, b"hello dual").unwrap();
        d.put_file(2, &vec![0x7Eu8; 128 * 1024]).unwrap();
    }
    let d2 = DualRegionContainer::open(&dual_path, DurabilityMode::Durable).unwrap();
    assert_eq!(d2.get_file(1).unwrap(), b"hello dual");
    assert_eq!(d2.get_file(2).unwrap(), vec![0x7Eu8; 128 * 1024]);
    drop(d2);
}
