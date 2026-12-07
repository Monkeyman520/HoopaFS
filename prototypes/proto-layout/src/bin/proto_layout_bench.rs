use proto_common::{
    BenchArgs, BenchRecord, BenchReport, BenchTier, BlobId, BlobStore, DurabilityMode,
    LatencyRecorder,
};
use proto_layout::layout::MemFrozenLower;
use proto_layout::{
    CopyUpPolicy, DualRegionContainer, FileLayoutConfig, FileLayoutEngine, LocalDirBlobStore,
    NativeFsBaseline, PackConfig, PackSegmentStore, RedbSingleFileStore,
};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tempfile::tempdir;

fn main() {
    let args = BenchArgs::from_cli_args();
    let mut report = BenchReport::new(
        "Stage 0A Prototype C: Data Layout, Pack vs Directory & Single-File Live Image",
        &args,
    );

    let small_count = match args.tier {
        BenchTier::CiFast => 5_000usize,
        BenchTier::Decision => 100_000usize,
    };

    // 1. Pack/Segment (16/64/256 MiB) vs Local Directory vs Host Native FS (Writeback 100K + Durable Group-Commit vs subset)
    let payloads: Vec<Vec<u8>> = (0..256)
        .map(|i| vec![(i & 0xff) as u8; 512 + (i * 13) % 3500])
        .collect();

    for seg_mb in [16u64, 64, 256] {
        for dur in [DurabilityMode::Writeback, DurabilityMode::Durable] {
            let tmp = tempdir().unwrap();
            let pack = PackSegmentStore::open(
                tmp.path(),
                PackConfig {
                    segment_size_bytes: seg_mb * 1024 * 1024,
                },
            )
            .unwrap();
            let mut rec = LatencyRecorder::with_capacity(small_count / 250 + 1);
            let t_wall = Instant::now();
            let mut idx = 0usize;
            while idx < small_count {
                let end = (idx + 250).min(small_count);
                let batch: Vec<(BlobId, &[u8])> = (idx..end)
                    .map(|k| (BlobId(k as u64 + 1), payloads[k % payloads.len()].as_slice()))
                    .collect();
                let t0 = Instant::now();
                pack.put_batch(&batch, dur).unwrap();
                rec.record(t0.elapsed());
                idx = end;
            }
            let wall = t_wall.elapsed();
            let mut stats = rec.finish_with_elapsed(wall);
            stats.count = small_count;
            stats.ops_per_sec = small_count as f64 / wall.as_secs_f64().max(1e-9);

            // Delete 50% of blobs and run compaction on segment 1 if multiple segments exist, else check reclaim
            let before_compact_disk = pack.total_disk_bytes();
            for k in (0..small_count).step_by(2) {
                pack.delete_blob(BlobId(k as u64 + 1)).unwrap();
            }
            let comp_t0 = Instant::now();
            let comp_rep = if pack.index().get_location(BlobId(2)).is_some() {
                pack.compact_segment(1, dur).ok()
            } else {
                None
            };
            let comp_ms = comp_t0.elapsed().as_secs_f64() * 1000.0;

            let mut m = BTreeMap::new();
            m.insert(
                "host_inodes".into(),
                pack.host_inodes_created.load(std::sync::atomic::Ordering::Relaxed) as f64,
            );
            m.insert(
                "open_syscalls".into(),
                pack.open_syscalls.load(std::sync::atomic::Ordering::Relaxed) as f64,
            );
            m.insert(
                "fsync_calls".into(),
                pack.fsync_calls.load(std::sync::atomic::Ordering::Relaxed) as f64,
            );
            m.insert("pre_compact_disk_bytes".into(), before_compact_disk as f64);
            m.insert("post_compact_disk_bytes".into(), pack.total_disk_bytes() as f64);
            m.insert("compact_ms".into(), comp_ms);
            if let Some(cr) = comp_rep {
                m.insert("compact_temp_bytes".into(), cr.temp_peak_bytes as f64);
            }

            report.push(BenchRecord {
                prototype: "proto-c".into(),
                engine_or_variant: format!("Pack-{seg_mb}MiB"),
                workload: format!("small_files_{small_count}_write_compact"),
                durability: dur,
                stats,
                metrics: m,
            });
            drop(pack);
        }
    }

    // Local Directory Blob Store & Native OS FS comparison
    // Note: Creating+deleting 100K individual NTFS files takes >3 minutes on Windows;
    // run 10,000 Writeback files (labeled small_files_10000_write) and 500 per-file-fsync Durable files.
    let dir_wb_count = match args.tier {
        BenchTier::CiFast => 5_000usize,
        BenchTier::Decision => 10_000usize,
    };
    {
        let tmp = tempdir().unwrap();
        let dir_store = LocalDirBlobStore::open(tmp.path()).unwrap();
        let mut rec = LatencyRecorder::with_capacity(dir_wb_count);
        let t_wall = Instant::now();
        for k in 0..dir_wb_count {
            let t0 = Instant::now();
            dir_store
                .put_blob(
                    BlobId(k as u64 + 1),
                    &payloads[k % payloads.len()],
                    DurabilityMode::Writeback,
                )
                .unwrap();
            rec.record(t0.elapsed());
        }
        let wall = t_wall.elapsed();
        let mut m = BTreeMap::new();
        m.insert(
            "host_inodes".into(),
            dir_store.host_inodes_created.load(std::sync::atomic::Ordering::Relaxed) as f64,
        );
        m.insert(
            "open_syscalls".into(),
            dir_store.open_syscalls.load(std::sync::atomic::Ordering::Relaxed) as f64,
        );
        m.insert("fsync_calls".into(), 0.0);
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: "LocalDir-ST004".into(),
            workload: format!("small_files_{dir_wb_count}_write"),
            durability: DurabilityMode::Writeback,
            stats: rec.finish_with_elapsed(wall),
            metrics: m,
        });
    }
    let native_count = dir_wb_count;
    {
        let tmp = tempdir().unwrap();
        let native = NativeFsBaseline::open(tmp.path()).unwrap();
        let mut rec = LatencyRecorder::with_capacity(native_count);
        let t_wall = Instant::now();
        for k in 0..native_count {
            let t0 = Instant::now();
            native
                .write_file(k as u64 + 1, &payloads[k % payloads.len()], DurabilityMode::Writeback)
                .unwrap();
            rec.record(t0.elapsed());
        }
        let wall = t_wall.elapsed();
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: "Native-OS-FS".into(),
            workload: format!("small_files_{native_count}_write"),
            durability: DurabilityMode::Writeback,
            stats: rec.finish_with_elapsed(wall),
            metrics: BTreeMap::new(),
        });
    }
    // Durable per-file comparison (500 files on Directory)
    let dur_sample = 500usize.min(small_count);
    {
        let tmp = tempdir().unwrap();
        let dir_store = LocalDirBlobStore::open(tmp.path()).unwrap();
        let mut rec = LatencyRecorder::with_capacity(dur_sample);
        let t_wall = Instant::now();
        for k in 0..dur_sample {
            let t0 = Instant::now();
            dir_store
                .put_blob(
                    BlobId(k as u64 + 1),
                    &payloads[k % payloads.len()],
                    DurabilityMode::Durable,
                )
                .unwrap();
            rec.record(t0.elapsed());
        }
        let wall = t_wall.elapsed();
        let mut m = BTreeMap::new();
        m.insert(
            "host_inodes".into(),
            dir_store.host_inodes_created.load(std::sync::atomic::Ordering::Relaxed) as f64,
        );
        m.insert(
            "fsync_calls".into(),
            dir_store.fsync_calls.load(std::sync::atomic::Ordering::Relaxed) as f64,
        );
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: "LocalDir-ST004".into(),
            workload: format!("small_files_{dur_sample}_per_file_fsync"),
            durability: DurabilityMode::Durable,
            stats: rec.finish_with_elapsed(wall),
            metrics: m,
        });
    }

    // 2. Live Image: redb single-file inline threshold sweep vs Dual-Region Single-File Container
    let sf_count = match args.tier {
        BenchTier::CiFast => 400usize,
        BenchTier::Decision => 1_500usize,
    };
    let mut rng = ChaCha8Rng::seed_from_u64(args.seed);
    let mixed_files: Vec<Vec<u8>> = (0..sf_count)
        .map(|i| {
            let len = if i % 10 == 0 {
                32 * 1024 // 10% larger 32 KiB build artifacts
            } else {
                128 + (rng.gen::<usize>() % 3000) // small source/config files
            };
            vec![(i & 0xff) as u8; len]
        })
        .collect();
    let raw_bytes: u64 = mixed_files.iter().map(|v| v.len() as u64).sum();

    for inline_thresh in [0usize, 256, 1024, 4096, 16 * 1024, 64 * 1024] {
        // Writeback (per-file no-fsync)
        {
            let tmp = tempdir().unwrap();
            let path = tmp.path().join("live_wb.redb");
            let store = RedbSingleFileStore::open(&path, inline_thresh, 64 * 1024, DurabilityMode::Writeback).unwrap();
            let mut rec = LatencyRecorder::with_capacity(sf_count);
            let t_wall = Instant::now();
            for (i, data) in mixed_files.iter().enumerate() {
                let t0 = Instant::now();
                store.put_file(i as u64 + 1, data).unwrap();
                rec.record(t0.elapsed());
            }
            let wall = t_wall.elapsed();
            let fsz = store.file_size_bytes();
            let mut m = BTreeMap::new();
            m.insert("file_size_bytes".into(), fsz as f64);
            m.insert("space_amp".into(), fsz as f64 / raw_bytes.max(1) as f64);
            report.push(BenchRecord {
                prototype: "proto-c".into(),
                engine_or_variant: format!("redb-inline-{inline_thresh}B"),
                workload: format!("live_image_mixed_{sf_count}"),
                durability: DurabilityMode::Writeback,
                stats: rec.finish_with_elapsed(wall),
                metrics: m,
            });
            drop(store);
        }
        // Durable Group Commit (50 files per fsync batch across sf_count)
        {
            let tmp = tempdir().unwrap();
            let path = tmp.path().join("live_dur_batch.redb");
            let store = RedbSingleFileStore::open(&path, inline_thresh, 64 * 1024, DurabilityMode::Durable).unwrap();
            let mut rec = LatencyRecorder::with_capacity(sf_count / 50 + 1);
            let t_wall = Instant::now();
            let mut idx = 0usize;
            while idx < sf_count {
                let end = (idx + 50).min(sf_count);
                let batch: Vec<(u64, &[u8])> = (idx..end)
                    .map(|i| (i as u64 + 1, mixed_files[i].as_slice()))
                    .collect();
                let t0 = Instant::now();
                store.put_batch(&batch).unwrap();
                rec.record(t0.elapsed());
                idx = end;
            }
            let wall = t_wall.elapsed();
            let mut stats = rec.finish_with_elapsed(wall);
            stats.count = sf_count;
            stats.ops_per_sec = sf_count as f64 / wall.as_secs_f64().max(1e-9);
            let fsz = store.file_size_bytes();
            let mut m = BTreeMap::new();
            m.insert("file_size_bytes".into(), fsz as f64);
            m.insert("space_amp".into(), fsz as f64 / raw_bytes.max(1) as f64);
            report.push(BenchRecord {
                prototype: "proto-c".into(),
                engine_or_variant: format!("redb-inline-{inline_thresh}B"),
                workload: format!("live_image_batch50_{sf_count}"),
                durability: DurabilityMode::Durable,
                stats,
                metrics: m,
            });
            drop(store);
        }
    }

    // Single-tx Durable 100-file latency probe for redb vs DualRegion
    let single_probe = 100usize.min(sf_count);
    for inline_thresh in [1024usize, 16 * 1024] {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("live_probe.redb");
        let store = RedbSingleFileStore::open(&path, inline_thresh, 64 * 1024, DurabilityMode::Durable).unwrap();
        let mut rec = LatencyRecorder::with_capacity(single_probe);
        let t_wall = Instant::now();
        for (i, data) in mixed_files[..single_probe].iter().enumerate() {
            let t0 = Instant::now();
            store.put_file(i as u64 + 1, data).unwrap();
            rec.record(t0.elapsed());
        }
        let wall = t_wall.elapsed();
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: format!("redb-inline-{inline_thresh}B"),
            workload: format!("live_image_single_tx_{single_probe}"),
            durability: DurabilityMode::Durable,
            stats: rec.finish_with_elapsed(wall),
            metrics: BTreeMap::new(),
        });
        drop(store);
    }

    // DualRegion Writeback + Durable Group Commit (batch 50) + Durable 100-file single-tx probe
    {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("live_wb.dual");
        let dual = DualRegionContainer::open(&path, DurabilityMode::Writeback).unwrap();
        let mut rec = LatencyRecorder::with_capacity(sf_count);
        let t_wall = Instant::now();
        for (i, data) in mixed_files.iter().enumerate() {
            let t0 = Instant::now();
            dual.put_file(i as u64 + 1, data).unwrap();
            rec.record(t0.elapsed());
        }
        let wall = t_wall.elapsed();
        let fsz = dual.file_size_bytes();
        let mut m = BTreeMap::new();
        m.insert("file_size_bytes".into(), fsz as f64);
        m.insert("space_amp".into(), fsz as f64 / raw_bytes.max(1) as f64);
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: "DualRegion-Container".into(),
            workload: format!("live_image_mixed_{sf_count}"),
            durability: DurabilityMode::Writeback,
            stats: rec.finish_with_elapsed(wall),
            metrics: m,
        });
        drop(dual);
    }
    {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("live_dur_batch.dual");
        let dual = DualRegionContainer::open(&path, DurabilityMode::Durable).unwrap();
        let mut rec = LatencyRecorder::with_capacity(sf_count / 50 + 1);
        let t_wall = Instant::now();
        let mut idx = 0usize;
        while idx < sf_count {
            let end = (idx + 50).min(sf_count);
            let batch: Vec<(u64, &[u8])> = (idx..end)
                .map(|i| (i as u64 + 1, mixed_files[i].as_slice()))
                .collect();
            let t0 = Instant::now();
            dual.put_batch(&batch).unwrap();
            rec.record(t0.elapsed());
            idx = end;
        }
        let wall = t_wall.elapsed();
        let mut stats = rec.finish_with_elapsed(wall);
        stats.count = sf_count;
        stats.ops_per_sec = sf_count as f64 / wall.as_secs_f64().max(1e-9);
        let fsz = dual.file_size_bytes();
        let mut m = BTreeMap::new();
        m.insert("file_size_bytes".into(), fsz as f64);
        m.insert("space_amp".into(), fsz as f64 / raw_bytes.max(1) as f64);
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: "DualRegion-Container".into(),
            workload: format!("live_image_batch50_{sf_count}"),
            durability: DurabilityMode::Durable,
            stats,
            metrics: m,
        });
        drop(dual);
    }
    {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("live_probe.dual");
        let dual = DualRegionContainer::open(&path, DurabilityMode::Durable).unwrap();
        let mut rec = LatencyRecorder::with_capacity(single_probe);
        let t_wall = Instant::now();
        for (i, data) in mixed_files[..single_probe].iter().enumerate() {
            let t0 = Instant::now();
            dual.put_file(i as u64 + 1, data).unwrap();
            rec.record(t0.elapsed());
        }
        let wall = t_wall.elapsed();
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: "DualRegion-Container".into(),
            workload: format!("live_image_single_tx_{single_probe}"),
            durability: DurabilityMode::Durable,
            stats: rec.finish_with_elapsed(wall),
            metrics: BTreeMap::new(),
        });
        drop(dual);
    }

    // 3. Chunk size sweep & 4 KiB random overwrite + Frozen-Lower Extent Copy-up vs Full Copy-up
    let big_len = match args.tier {
        BenchTier::CiFast => 4 * 1024 * 1024usize,
        BenchTier::Decision => 16 * 1024 * 1024usize,
    };
    let big_data = vec![0x55u8; big_len];
    let overwrites = 64usize;

    for chunk_kb in [64usize, 256, 1024, 4096] {
        let tmp = tempdir().unwrap();
        let pack = Arc::new(PackSegmentStore::open(tmp.path(), PackConfig::default()).unwrap());
        let eng = FileLayoutEngine::new(
            Arc::clone(&pack),
            FileLayoutConfig {
                inline_threshold: 1024,
                chunk_size: chunk_kb * 1024,
            },
        );
        let mut layout = eng.write_full(&big_data, DurabilityMode::Writeback).unwrap();
        let before = eng.bytes_written_to_store();
        let mut rec = LatencyRecorder::with_capacity(overwrites);
        let patch = [0x99u8; 4096];
        for i in 0..overwrites {
            let off = ((i * 197_131) % (big_len - 4096)) as u64;
            let t0 = Instant::now();
            eng.write_at(
                &mut layout,
                off,
                &patch,
                CopyUpPolicy::ExtentCopyUp,
                None,
                DurabilityMode::Writeback,
            )
            .unwrap();
            rec.record(t0.elapsed());
        }
        let written = eng.bytes_written_to_store() - before;
        let mut m = BTreeMap::new();
        m.insert("extent_count".into(), layout.extents.len() as f64);
        m.insert(
            "write_amp".into(),
            written as f64 / (overwrites * 4096) as f64,
        );
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: format!("Chunk-{chunk_kb}KiB"),
            workload: "random_4k_overwrite".into(),
            durability: DurabilityMode::Writeback,
            stats: rec.finish(),
            metrics: m,
        });
    }

    // Extent Copy-up vs Full Copy-up on Frozen Lower
    let lower = MemFrozenLower { data: big_data };
    for policy in [CopyUpPolicy::ExtentCopyUp, CopyUpPolicy::FullCopyUp] {
        let tmp = tempdir().unwrap();
        let pack = Arc::new(PackSegmentStore::open(tmp.path(), PackConfig::default()).unwrap());
        let eng = FileLayoutEngine::new(Arc::clone(&pack), FileLayoutConfig::default());
        let mut layout = FileLayoutEngine::<PackSegmentStore>::create_from_lower(&lower);
        let before = eng.bytes_written_to_store();
        let patch = [0x77u8; 4096];
        let mut rec = LatencyRecorder::with_capacity(8);
        for i in 0..8usize {
            let t0 = Instant::now();
            eng.write_at(
                &mut layout,
                (i * 65536) as u64,
                &patch,
                policy,
                Some(&lower),
                DurabilityMode::Writeback,
            )
            .unwrap();
            rec.record(t0.elapsed());
        }
        let written = eng.bytes_written_to_store() - before;
        let mut m = BTreeMap::new();
        m.insert("bytes_written".into(), written as f64);
        m.insert("write_amp_vs_logical_patch".into(), written as f64 / (8.0 * 4096.0));
        report.push(BenchRecord {
            prototype: "proto-c".into(),
            engine_or_variant: format!("{policy:?}"),
            workload: "frozen_lower_partial_overwrite".into(),
            durability: DurabilityMode::Writeback,
            stats: rec.finish(),
            metrics: m,
        });
    }

    let base = Path::new(&args.out_dir).join(format!("proto-c-{}", args.tier));
    let (jp, mp) = report.write_outputs(&base).unwrap();
    println!("Wrote Prototype C reports:\n  JSON: {jp}\n  MD:   {mp}");
}
