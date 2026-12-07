use proto_common::{
    BenchArgs, BenchRecord, BenchReport, BenchTier, BranchId, DurabilityMode, HandleFastPath,
    LatencyRecorder, WorkspaceId,
};
use proto_io::{HandleCapabilities, HandleIoEngine};
use proto_layout::{PackConfig, PackSegmentStore};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

#[cfg(target_os = "linux")]
use proto_io::{CoherenceMode, Fuse3Mount, FuserMount};

fn bench_file_read_4k(
    path: &Path,
    file_bytes: usize,
    ops_count: usize,
    prototype: &str,
    variant: &str,
) -> BenchRecord {
    let mut f = File::open(path).unwrap();
    let mut buf = [0u8; 4096];
    // Warm one page before timing
    let _ = f.read_exact(&mut buf);
    let mut rec = LatencyRecorder::with_capacity(ops_count);
    for i in 0..ops_count {
        let off = ((i * 4096) % (file_bytes - 4096)) as u64;
        let t0 = Instant::now();
        f.seek(SeekFrom::Start(off)).unwrap();
        f.read_exact(&mut buf).unwrap();
        rec.record(t0.elapsed());
    }
    BenchRecord {
        prototype: prototype.into(),
        engine_or_variant: variant.into(),
        workload: "read_4k_flushed".into(),
        durability: DurabilityMode::Writeback,
        stats: rec.finish(),
        metrics: BTreeMap::new(),
    }
}

#[cfg(target_os = "linux")]
fn bench_fs_stat(path: &Path, ops_count: usize, prototype: &str, variant: &str) -> BenchRecord {
    let _ = std::fs::metadata(path).unwrap();
    let mut rec = LatencyRecorder::with_capacity(ops_count);
    for _ in 0..ops_count {
        let t0 = Instant::now();
        let meta = std::fs::metadata(path).unwrap();
        rec.record(t0.elapsed());
        assert!(meta.len() > 0);
    }
    BenchRecord {
        prototype: prototype.into(),
        engine_or_variant: variant.into(),
        workload: "stat_ops".into(),
        durability: DurabilityMode::Writeback,
        stats: rec.finish(),
        metrics: BTreeMap::new(),
    }
}

#[cfg(target_os = "linux")]
fn wait_for_fuse_file(path: &Path) {
    for _ in 0..40 {
        if std::fs::metadata(path).is_ok() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
}

fn main() {
    let args = BenchArgs::from_cli_args();
    #[cfg(target_os = "linux")]
    let title = "Stage 0B Prototype E: Handle Fast Path, Vectored IO & Linux FUSE (fuser vs fuse3) Benchmark (WSL2 Arch Linux)";
    #[cfg(not(target_os = "linux"))]
    let title = "Stage 0B Prototype E: Handle Fast Path, Vectored IO & Native OS Baseline (Windows)";

    let mut report = BenchReport::new(title, &args);

    let (file_bytes, ops_count) = match args.tier {
        BenchTier::CiFast => (1024 * 1024usize, 500usize),
        BenchTier::Decision => (16 * 1024 * 1024usize, 2_000usize),
    };

    #[cfg(target_os = "linux")]
    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    #[cfg(not(target_os = "linux"))]
    let tmp = tempfile::tempdir().unwrap();

    #[cfg(target_os = "linux")]
    let logical_name = "model.safetensors";
    #[cfg(not(target_os = "linux"))]
    let logical_name = "weights/model.safetensors";

    let pack = Arc::new(PackSegmentStore::open(&tmp.path().join("pack"), PackConfig::default()).unwrap());
    let io = Arc::new(HandleIoEngine::new(Arc::clone(&pack)));
    let ws = WorkspaceId(1);
    let b = BranchId(0);

    let h = io
        .open(
            ws,
            b,
            logical_name,
            true,
            HandleCapabilities {
                can_read: true,
                can_write: true,
            },
        )
        .unwrap();
    let payload = vec![0x5Au8; file_bytes];
    io.write_at(&h, 0, &payload).unwrap();
    io.flush_inode(&h, DurabilityMode::Writeback).unwrap();

    // 1. Handle Fast Path `read_into` (L1 ImmutableBlobCache hot hit, 4 KiB reads)
    {
        let mut buf = [0u8; 4096];
        let _ = io.read_into_with_cache(&h, 0, &mut buf, true).unwrap();
        let before_tel = io.telemetry();
        let mut rec = LatencyRecorder::with_capacity(ops_count);
        for i in 0..ops_count {
            let off = ((i * 4096) % (file_bytes - 4096)) as u64;
            let t0 = Instant::now();
            let n = io.read_into_with_cache(&h, off, &mut buf, true).unwrap();
            rec.record(t0.elapsed());
            assert_eq!(n, 4096);
        }
        let after_tel = io.telemetry();
        let mut m = BTreeMap::new();
        m.insert(
            "path_resolutions".into(),
            (after_tel.path_resolutions - before_tel.path_resolutions) as f64,
        );
        m.insert(
            "copy_bytes_per_op".into(),
            (after_tel.buffer_copy_bytes - before_tel.buffer_copy_bytes) as f64 / ops_count as f64,
        );
        report.push(BenchRecord {
            prototype: "proto-e".into(),
            engine_or_variant: "HandleFastPath-L1Cache-read_into".into(),
            workload: "read_4k_flushed".into(),
            durability: DurabilityMode::Writeback,
            stats: rec.finish(),
            metrics: m,
        });
    }

    // 2. Handle Fast Path `read_into` (Direct Pack Range Read, L1 bypassed)
    {
        io.clear_l1_cache();
        let before_tel = io.telemetry();
        let mut buf = [0u8; 4096];
        let mut rec = LatencyRecorder::with_capacity(ops_count);
        for i in 0..ops_count {
            let off = ((i * 4096) % (file_bytes - 4096)) as u64;
            let t0 = Instant::now();
            let n = io.read_into_with_cache(&h, off, &mut buf, false).unwrap();
            rec.record(t0.elapsed());
            assert_eq!(n, 4096);
        }
        let after_tel = io.telemetry();
        let mut m = BTreeMap::new();
        m.insert(
            "path_resolutions".into(),
            (after_tel.path_resolutions - before_tel.path_resolutions) as f64,
        );
        m.insert(
            "copy_bytes_per_op".into(),
            (after_tel.buffer_copy_bytes - before_tel.buffer_copy_bytes) as f64 / ops_count as f64,
        );
        report.push(BenchRecord {
            prototype: "proto-e".into(),
            engine_or_variant: "HandleFastPath-RangeRead-read_into".into(),
            workload: "read_4k_flushed".into(),
            durability: DurabilityMode::Writeback,
            stats: rec.finish(),
            metrics: m,
        });
    }

    // 3. Vectored `readv` (4 x 4 KiB = 16 KiB per call, Range Read uncached)
    {
        io.clear_l1_cache();
        let before_tel = io.telemetry();
        let vec_ops = ops_count / 2;
        let mut rec = LatencyRecorder::with_capacity(vec_ops);
        for i in 0..vec_ops {
            let off = ((i * 16384) % (file_bytes - 16384)) as u64;
            let t0 = Instant::now();
            let slices = io.readv(&h, off, &[4096, 4096, 4096, 4096]).unwrap();
            rec.record(t0.elapsed());
            assert_eq!(slices.len(), 4);
        }
        let after_tel = io.telemetry();
        let mut m = BTreeMap::new();
        m.insert(
            "path_resolutions".into(),
            (after_tel.path_resolutions - before_tel.path_resolutions) as f64,
        );
        m.insert(
            "copy_bytes_per_op".into(),
            (after_tel.buffer_copy_bytes - before_tel.buffer_copy_bytes) as f64 / vec_ops as f64,
        );
        report.push(BenchRecord {
            prototype: "proto-e".into(),
            engine_or_variant: "Vectored-readv-4x4KiB".into(),
            workload: "read_16k_vectored".into(),
            durability: DurabilityMode::Writeback,
            stats: rec.finish(),
            metrics: m,
        });
    }

    // 4. Path-resolving VFS read baseline
    {
        io.clear_l1_cache();
        let before_tel = io.telemetry();
        let path_ops = ops_count / 2;
        let mut rec = LatencyRecorder::with_capacity(path_ops);
        for i in 0..path_ops {
            let off = ((i * 4096) % (file_bytes - 4096)) as u64;
            let t0 = Instant::now();
            let b_slice = io
                .path_vfs_read_at(ws, b, logical_name, off, 4096)
                .unwrap();
            rec.record(t0.elapsed());
            assert_eq!(b_slice.len(), 4096);
        }
        let after_tel = io.telemetry();
        let mut m = BTreeMap::new();
        m.insert(
            "path_resolutions".into(),
            (after_tel.path_resolutions - before_tel.path_resolutions) as f64,
        );
        report.push(BenchRecord {
            prototype: "proto-e".into(),
            engine_or_variant: "PathVFS-PerOpOpen".into(),
            workload: "read_4k_flushed".into(),
            durability: DurabilityMode::Writeback,
            stats: rec.finish(),
            metrics: m,
        });
    }

    // 5. Host Native OS File handle baseline
    let native_path = tmp.path().join("native.bin");
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&native_path)
            .unwrap();
        f.write_all(&payload).unwrap();
    }
    #[cfg(target_os = "linux")]
    let native_label = "Native-Linux-FileHandle";
    #[cfg(not(target_os = "linux"))]
    let native_label = "Native-OS-FileHandle";
    report.push(bench_file_read_4k(
        &native_path,
        file_bytes,
        ops_count,
        "proto-e",
        native_label,
    ));

    // 6-11. Linux FUSE (`fuser` vs `fuse3`) comparative reads and `stat` operations
    #[cfg(target_os = "linux")]
    {
        for (mode, label) in [
            (CoherenceMode::StrictCoherence, "FUSE-fuser-StrictCoherence"),
            (CoherenceMode::Balanced, "FUSE-fuser-Balanced"),
            (CoherenceMode::ExclusiveMount, "FUSE-fuser-ExclusiveMount"),
        ] {
            let mnt_dir = tempfile::tempdir_in("/tmp").unwrap();
            let mnt = FuserMount::mount(Arc::clone(&io), ws, b, mode, mnt_dir.path()).unwrap();
            let fpath = mnt.mountpoint().join(logical_name);
            wait_for_fuse_file(&fpath);
            report.push(bench_file_read_4k(
                &fpath,
                file_bytes,
                ops_count,
                "proto-e-linux",
                label,
            ));
            if mode == CoherenceMode::StrictCoherence {
                report.push(bench_fs_stat(
                    &fpath,
                    ops_count,
                    "proto-e-linux",
                    "FUSE-fuser-StrictCoherence-stat",
                ));
            }
            drop(mnt);
        }

        for (mode, label) in [
            (CoherenceMode::StrictCoherence, "FUSE-fuse3-StrictCoherence"),
            (CoherenceMode::ExclusiveMount, "FUSE-fuse3-ExclusiveMount"),
        ] {
            let mnt_dir = tempfile::tempdir_in("/tmp").unwrap();
            let mnt = Fuse3Mount::mount(Arc::clone(&io), ws, b, mode, mnt_dir.path()).unwrap();
            let fpath = mnt.mountpoint().join(logical_name);
            wait_for_fuse_file(&fpath);
            report.push(bench_file_read_4k(
                &fpath,
                file_bytes,
                ops_count,
                "proto-e-linux",
                label,
            ));
            if mode == CoherenceMode::StrictCoherence {
                report.push(bench_fs_stat(
                    &fpath,
                    ops_count,
                    "proto-e-linux",
                    "FUSE-fuse3-StrictCoherence-stat",
                ));
            }
            drop(mnt);
        }

        // Core `batch_stat` vs `Native-Linux-stat`
        {
            let mut rec = LatencyRecorder::with_capacity(ops_count);
            for _ in 0..ops_count {
                let t0 = Instant::now();
                let st = io.batch_stat(ws, b, &[logical_name]).unwrap();
                rec.record(t0.elapsed());
                assert_eq!(st.len(), 1);
            }
            report.push(BenchRecord {
                prototype: "proto-e-linux".into(),
                engine_or_variant: "Core-batch_stat".into(),
                workload: "stat_ops".into(),
                durability: DurabilityMode::Writeback,
                stats: rec.finish(),
                metrics: BTreeMap::new(),
            });
            report.push(bench_fs_stat(
                &native_path,
                ops_count,
                "proto-e-linux",
                "Native-Linux-stat",
            ));
        }
    }

    #[cfg(target_os = "linux")]
    let file_stem = format!("proto-e-linux-fuse-{}", args.tier);
    #[cfg(not(target_os = "linux"))]
    let file_stem = format!("proto-e-{}", args.tier);

    let base = Path::new(&args.out_dir).join(file_stem);
    let (jp, mp) = report.write_outputs(&base).unwrap();
    println!("Wrote Prototype E reports:\n  JSON: {jp}\n  MD:   {mp}");
}
