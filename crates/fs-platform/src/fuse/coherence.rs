use fs_core::{FsError, FsResult, FusePassthroughMode};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;

/// Linux FUSE kernel/dentry/page cache coherence policy (`ADR-0011`, `INV-013`).
/// Default is `StrictCoherence` (`FOPEN_DIRECT_IO`, zero TTL) for immediate
/// bidirectional visibility across SDK, MCP, FUSE, and HTTP.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FuseCoherenceMode {
    #[default]
    StrictCoherence,
    Balanced,
    ExclusiveMount,
}

impl FuseCoherenceMode {
    pub fn ttl(self) -> Duration {
        match self {
            Self::StrictCoherence => Duration::ZERO,
            Self::Balanced => Duration::from_millis(250),
            Self::ExclusiveMount => Duration::from_secs(60),
        }
    }

    pub fn direct_io(self) -> bool {
        matches!(self, Self::StrictCoherence)
    }
}

/// Honest kernel capability probe result for Linux `FUSE_PASSTHROUGH` (`INV-025`, `ADR-0017`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FusePassthroughProbe {
    pub supported: bool,
    pub kernel_version: Option<String>,
    pub has_cap_sys_admin: bool,
    pub reason: Option<String>,
}

/// Parses a Linux kernel `uname -r` / `/proc/sys/kernel/osrelease` string and checks `>= 6.9`.
pub fn kernel_supports_fuse_passthrough(release: &str) -> bool {
    let mut parts = release.split(['.', '-', '+']);
    let major: u32 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let minor: u32 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    major > 6 || (major == 6 && minor >= 9)
}

/// Probes host support for Linux 6.9+ read-only `FUSE_PASSTHROUGH` (`INV-025`).
pub fn probe_fuse_passthrough() -> FusePassthroughProbe {
    #[cfg(target_os = "linux")]
    {
        let release = std::fs::read_to_string("/proc/sys/kernel/osrelease")
            .ok()
            .map(|s| s.trim().to_string());
        let kernel_ok = release
            .as_deref()
            .map(kernel_supports_fuse_passthrough)
            .unwrap_or(false);
        let has_cap_sys_admin = linux_has_cap_sys_admin();
        let supported = kernel_ok && has_cap_sys_admin;
        let reason = if !kernel_ok {
            Some(format!(
                "kernel {:?} is below Linux 6.9 required for FUSE_PASSTHROUGH",
                release
            ))
        } else if !has_cap_sys_admin {
            Some("CAP_SYS_ADMIN is required by kernel FUSE_PASSTHROUGH fd registration".into())
        } else {
            None
        };
        FusePassthroughProbe {
            supported,
            kernel_version: release,
            has_cap_sys_admin,
            reason,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        FusePassthroughProbe {
            supported: false,
            kernel_version: None,
            has_cap_sys_admin: false,
            reason: Some(format!(
                "FUSE_PASSTHROUGH is only supported on Linux 6.9+, not {}",
                std::env::consts::OS
            )),
        }
    }
}

#[cfg(target_os = "linux")]
fn linux_has_cap_sys_admin() -> bool {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return false;
    };
    for line in status.lines() {
        if let Some(hex) = line.strip_prefix("CapEff:") {
            if let Ok(mask) = u64::from_str_radix(hex.trim(), 16) {
                // CAP_SYS_ADMIN == 21
                return (mask & (1u64 << 21)) != 0;
            }
        }
    }
    false
}

/// Linux `FUSE_PASSTHROUGH` configuration (`ADR-0011`, `ADR-0017`, `INV-025`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FusePassthroughConfig {
    pub enabled: bool,
    pub backing_fd_limit: usize,
    #[serde(default)]
    pub mode: FusePassthroughMode,
}

impl FusePassthroughConfig {
    pub fn with_mode(mode: FusePassthroughMode, backing_fd_limit: usize) -> Self {
        Self {
            enabled: mode != FusePassthroughMode::Disabled,
            backing_fd_limit,
            mode,
        }
    }

    /// Resolves effective passthrough mode while staying backward-compatible with `enabled: true`.
    pub fn effective_mode(&self) -> FusePassthroughMode {
        if self.mode != FusePassthroughMode::Disabled {
            self.mode
        } else if self.enabled {
            FusePassthroughMode::Required
        } else {
            FusePassthroughMode::Disabled
        }
    }

    /// Validates against an explicit `FusePassthroughProbe`, returning `Ok(active)`.
    pub fn resolve_with_probe(&self, probe: &FusePassthroughProbe) -> FsResult<bool> {
        match self.effective_mode() {
            FusePassthroughMode::Disabled => Ok(false),
            FusePassthroughMode::Opportunistic => Ok(probe.supported),
            FusePassthroughMode::Required => {
                if probe.supported {
                    Ok(true)
                } else {
                    Err(FsError::CapabilityUnsupported(
                        probe
                            .reason
                            .clone()
                            .unwrap_or_else(|| "FUSE_PASSTHROUGH unsupported on host".into()),
                    ))
                }
            }
        }
    }

    /// Validates against the live host probe (`INV-025`).
    pub fn validate(&self) -> FsResult<bool> {
        let probe = probe_fuse_passthrough();
        self.resolve_with_probe(&probe)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FuseMountConfig {
    pub mountpoint: PathBuf,
    pub coherence: FuseCoherenceMode,
    pub allow_other: bool,
    pub passthrough: Option<FusePassthroughConfig>,
}

impl FuseMountConfig {
    pub fn new(mountpoint: impl Into<PathBuf>) -> Self {
        Self {
            mountpoint: mountpoint.into(),
            coherence: FuseCoherenceMode::StrictCoherence,
            allow_other: false,
            passthrough: None,
        }
    }
}
