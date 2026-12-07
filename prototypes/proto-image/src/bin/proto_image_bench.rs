use proto_common::{BenchArgs, BenchRecord, BenchReport, BenchTier, DurabilityMode, LatencyRecorder};
use proto_image::format::{ImageEntryKind, ImageFileEntry, ImageManifest};
use proto_image::lazy_mount::write_pfs_from_parts;
use proto_image::LazyImageMount;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;
use tempfile::tempdir;

fn main() {
    let args = BenchArgs::from_cli_args();
    let mut report = BenchReport::new(
        "Stage 0B Prototype G: Portable Image (work.pfs) BLAKE3 64KiB Merkle & Lazy Mount",
        &args,
    );

    let total_mb = match args.tier {
        BenchTier::CiFast => 8usize,
        BenchTier::Decision => 64usize,
    };
    let file_count = 64usize;
    let per_file = (total_mb * 1024 * 1024) / file_count;

    let tmp = tempdir().unwrap();
    let pfs = tmp.path().join("dataset.pfs");

    let mut entries = Vec::with_capacity(file_count);
    let mut data_buf = vec![0x3Cu8; per_file * file_count];
    for i in 0..file_count {
        let off = i * per_file;
        data_buf[off] = (i & 0xff) as u8;
        entries.push(ImageFileEntry {
            path: format!("shards/part_{i:04}.bin"),
            kind: ImageEntryKind::File,
            mode: 0o644,
            size: per_file as u64,
            data_offset: off as u64,
            symlink_target: None,
        });
    }
    let manifest = ImageManifest {
        entries,
        diagnostics: vec![],
    };

    let t_export = Instant::now();
    write_pfs_from_parts(&pfs, &manifest, &data_buf, 0, 0).unwrap();
    let export_el = t_export.elapsed();
    let image_size = std::fs::metadata(&pfs).unwrap().len();
    drop(data_buf);

    let mut exp_rec = LatencyRecorder::with_capacity(1);
    exp_rec.record(export_el);
    let mut exp_m = BTreeMap::new();
    exp_m.insert("image_bytes".into(), image_size as f64);
    report.push(BenchRecord {
        prototype: "proto-g".into(),
        engine_or_variant: "work.pfs-BLAKE3-64KiB".into(),
        workload: format!("export_{total_mb}MiB"),
        durability: DurabilityMode::Durable,
        stats: exp_rec.finish_with_elapsed(export_el),
        metrics: exp_m,
    });

    // Cold Lazy Mount + First-File Read + 64 Random 4 KiB Merkle-Verified Reads
    let mut mount_rec = LatencyRecorder::with_capacity(10);
    let mut first_read_rec = LatencyRecorder::with_capacity(10);
    let mut bytes_read_ratio = 0.0f64;

    for _ in 0..10 {
        let t0 = Instant::now();
        let mnt = LazyImageMount::open_lazy(&pfs).unwrap();
        mount_rec.record(t0.elapsed());

        let t1 = Instant::now();
        let b = mnt.read_file_range("shards/part_0032.bin", 0, 4096).unwrap();
        first_read_rec.record(t1.elapsed());
        assert_eq!(b.len(), 4096);
        bytes_read_ratio = mnt.bytes_read() as f64 / image_size.max(1) as f64;
    }

    let mut mm = BTreeMap::new();
    mm.insert("bytes_read_ratio".into(), bytes_read_ratio);
    report.push(BenchRecord {
        prototype: "proto-g".into(),
        engine_or_variant: "LazyMount-O(logN)".into(),
        workload: format!("cold_mount_{total_mb}MiB"),
        durability: DurabilityMode::Durable,
        stats: mount_rec.finish(),
        metrics: mm.clone(),
    });
    report.push(BenchRecord {
        prototype: "proto-g".into(),
        engine_or_variant: "LazyMount-O(logN)".into(),
        workload: "first_4k_merkle_verified_read".into(),
        durability: DurabilityMode::Durable,
        stats: first_read_rec.finish(),
        metrics: mm,
    });

    let mnt = LazyImageMount::open_lazy(&pfs).unwrap();
    let mut rand_rec = LatencyRecorder::with_capacity(128);
    for i in 0..128usize {
        let file_idx = (i * 17) % file_count;
        let off = ((i * 8192) % per_file.saturating_sub(4096).max(1)) as u64;
        let t0 = Instant::now();
        let d = mnt
            .read_file_range(&format!("shards/part_{file_idx:04}.bin"), off, 4096)
            .unwrap();
        rand_rec.record(t0.elapsed());
        assert!(!d.is_empty());
    }
    let mut rm = BTreeMap::new();
    rm.insert(
        "block_verifications".into(),
        mnt.block_verifications.load(std::sync::atomic::Ordering::Relaxed) as f64,
    );
    report.push(BenchRecord {
        prototype: "proto-g".into(),
        engine_or_variant: "LazyMount-O(logN)".into(),
        workload: "128_random_4k_merkle_reads".into(),
        durability: DurabilityMode::Durable,
        stats: rand_rec.finish(),
        metrics: rm,
    });

    let base = Path::new(&args.out_dir).join(format!("proto-g-{}", args.tier));
    let (jp, mp) = report.write_outputs(&base).unwrap();
    println!("Wrote Prototype G reports:\n  JSON: {jp}\n  MD:   {mp}");
}
