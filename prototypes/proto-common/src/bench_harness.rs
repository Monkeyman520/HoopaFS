use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::types::DurabilityMode;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BenchTier {
    CiFast,
    Decision,
}

impl std::fmt::Display for BenchTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CiFast => write!(f, "ci-fast"),
            Self::Decision => write!(f, "decision"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BenchArgs {
    pub tier: BenchTier,
    pub seed: u64,
    pub out_dir: String,
    pub command: String,
}

impl BenchArgs {
    pub fn from_cli_args() -> Self {
        let args: Vec<String> = std::env::args().collect();
        let command = args.join(" ");
        let mut tier = BenchTier::CiFast;
        let mut seed = 0x5EED_0001_u64;
        let mut out_dir = "docs/benchmarks/stage-0".to_string();

        let mut i = 1;
        while i < args.len() {
            match args[i].as_str() {
                "--tier" if i + 1 < args.len() => {
                    tier = match args[i + 1].as_str() {
                        "decision" => BenchTier::Decision,
                        _ => BenchTier::CiFast,
                    };
                    i += 2;
                }
                "--seed" if i + 1 < args.len() => {
                    seed = args[i + 1].parse::<u64>().unwrap_or(seed);
                    i += 2;
                }
                "--out" if i + 1 < args.len() => {
                    out_dir = args[i + 1].clone();
                    i += 2;
                }
                _ => {
                    i += 1;
                }
            }
        }

        Self {
            tier,
            seed,
            out_dir,
            command,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencyStats {
    pub count: usize,
    pub total_ms: f64,
    pub ops_per_sec: f64,
    pub mean_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub p999_us: f64,
}

pub struct LatencyRecorder {
    samples_ns: Vec<u64>,
    wall_start: Instant,
}

impl LatencyRecorder {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            samples_ns: Vec::with_capacity(cap),
            wall_start: Instant::now(),
        }
    }

    pub fn record(&mut self, d: Duration) {
        self.samples_ns.push(d.as_nanos() as u64);
    }

    pub fn finish(self) -> LatencyStats {
        let elapsed = self.wall_start.elapsed();
        self.finish_with_elapsed(elapsed)
    }

    pub fn finish_with_elapsed(mut self, elapsed: Duration) -> LatencyStats {
        let count = self.samples_ns.len();
        if count == 0 {
            return LatencyStats {
                count: 0,
                total_ms: elapsed.as_secs_f64() * 1000.0,
                ops_per_sec: 0.0,
                mean_us: 0.0,
                p50_us: 0.0,
                p95_us: 0.0,
                p99_us: 0.0,
                p999_us: 0.0,
            };
        }
        self.samples_ns.sort_unstable();
        let sum_ns: u128 = self.samples_ns.iter().map(|&x| x as u128).sum();
        let total_secs = elapsed.as_secs_f64().max(1e-9);
        let pct = |p: f64| -> f64 {
            let idx = ((count as f64 - 1.0) * p).round() as usize;
            self.samples_ns[idx.min(count - 1)] as f64 / 1000.0
        };
        LatencyStats {
            count,
            total_ms: total_secs * 1000.0,
            ops_per_sec: count as f64 / total_secs,
            mean_us: (sum_ns as f64 / count as f64) / 1000.0,
            p50_us: pct(0.50),
            p95_us: pct(0.95),
            p99_us: pct(0.99),
            p999_us: pct(0.999),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchRecord {
    pub prototype: String,
    pub engine_or_variant: String,
    pub workload: String,
    pub durability: DurabilityMode,
    pub stats: LatencyStats,
    pub metrics: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
    pub title: String,
    pub host_os: String,
    pub host_arch: String,
    pub cpu_threads: usize,
    pub tier: BenchTier,
    pub seed: u64,
    pub command: String,
    pub records: Vec<BenchRecord>,
}

impl BenchReport {
    pub fn new(title: impl Into<String>, args: &BenchArgs) -> Self {
        let cpu_threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        Self {
            title: title.into(),
            host_os: std::env::consts::OS.to_string(),
            host_arch: std::env::consts::ARCH.to_string(),
            cpu_threads,
            tier: args.tier,
            seed: args.seed,
            command: args.command.clone(),
            records: Vec::new(),
        }
    }

    pub fn push(&mut self, record: BenchRecord) {
        self.records.push(record);
    }

    pub fn to_markdown(&self) -> String {
        let mut md = String::new();
        md.push_str(&format!("# {}\n\n", self.title));
        md.push_str(&format!("- **Host:** `{} / {}` ({} logical threads)\n", self.host_os, self.host_arch, self.cpu_threads));
        md.push_str(&format!("- **Tier:** `{}` | **Seed:** `{}`\n", self.tier, self.seed));
        md.push_str(&format!("- **Command:** `{}`\n\n", self.command));
        md.push_str("> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.\n\n");

        for mode in [DurabilityMode::Volatile, DurabilityMode::Writeback, DurabilityMode::Durable] {
            let group: Vec<&BenchRecord> = self
                .records
                .iter()
                .filter(|r| r.durability == mode)
                .collect();
            if group.is_empty() {
                continue;
            }
            md.push_str(&format!("## Durability: {}\n\n", mode));
            md.push_str("| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |\n");
            md.push_str("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n");
            for r in group {
                let extra = if r.metrics.is_empty() {
                    "-".to_string()
                } else {
                    r.metrics
                        .iter()
                        .map(|(k, v)| format!("{k}={v:.2}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                md.push_str(&format!(
                    "| {} | {} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {} |\n",
                    r.engine_or_variant,
                    r.workload,
                    r.stats.count,
                    r.stats.ops_per_sec,
                    r.stats.p50_us,
                    r.stats.p95_us,
                    r.stats.p99_us,
                    r.stats.p999_us,
                    extra
                ));
            }
            md.push('\n');
        }
        md
    }

    pub fn write_outputs(&self, base_path: &Path) -> std::io::Result<(String, String)> {
        if let Some(parent) = base_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let json_path = base_path.with_extension("json");
        let md_path = base_path.with_extension("md");
        let json = serde_json::to_string_pretty(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
        fs::write(&json_path, json)?;
        fs::write(&md_path, self.to_markdown())?;
        Ok((
            json_path.to_string_lossy().to_string(),
            md_path.to_string_lossy().to_string(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn bench_report_emits_both_tiers_and_groups_durability() {
        let dir = tempdir().unwrap();
        for tier in [BenchTier::CiFast, BenchTier::Decision] {
            let args = BenchArgs {
                tier,
                seed: 42,
                out_dir: dir.path().to_string_lossy().to_string(),
                command: format!("smoke --tier {tier}"),
            };
            let mut report = BenchReport::new("Smoke", &args);
            let mut rec = LatencyRecorder::with_capacity(4);
            rec.record(Duration::from_micros(10));
            rec.record(Duration::from_micros(20));
            let mut metrics = BTreeMap::new();
            metrics.insert("write_amp".to_string(), 1.25);
            report.push(BenchRecord {
                prototype: "smoke".into(),
                engine_or_variant: "mem".into(),
                workload: "point_read".into(),
                durability: DurabilityMode::Volatile,
                stats: rec.finish(),
                metrics,
            });
            let base = dir.path().join(format!("smoke-{tier}"));
            let (jp, mp) = report.write_outputs(&base).unwrap();
            let md = fs::read_to_string(mp).unwrap();
            let js = fs::read_to_string(jp).unwrap();
            assert!(md.contains("## Durability: Volatile"));
            assert!(js.contains("\"seed\": 42"));
        }
    }
}
