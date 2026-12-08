use fs_core::{DesktopMountCapabilities, FsError, FsResult, MountKind};
use serde::{Deserialize, Serialize};

/// Honest capability probe result for optional profiling-gated Linux `io_uring` (`IO-003`, `CONSTITUTION.md` Art. 4.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IoUringProbe {
    pub supported: bool,
    pub kernel_version: Option<String>,
    pub reason: Option<String>,
}

/// Optional profiling-gated Linux `io_uring` submission seam (`IO-003`).
/// Never mandatory for production paths (`CONSTITUTION.md` Article 4.2).
pub trait IoUringSeam: Send + Sync {
    fn seam_name(&self) -> &str;
    fn is_available(&self) -> bool;
    fn read_registered(
        &self,
        raw_fd: i64,
        offset: u64,
        buf: &mut [u8],
    ) -> FsResult<usize>;
}

/// Probes host availability of Linux `io_uring` (`CONSTITUTION.md` Art. 4.2, `INV-025`).
pub fn probe_io_uring() -> IoUringProbe {
    #[cfg(target_os = "linux")]
    {
        let release = std::fs::read_to_string("/proc/sys/kernel/osrelease")
            .ok()
            .map(|s| s.trim().to_string());
        let mut parts = release.as_deref().unwrap_or("").split(['.', '-', '+']);
        let major: u32 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        let minor: u32 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        let kernel_ok = major > 5 || (major == 5 && minor >= 10);
        // Probe io_uring_setup syscall lightly by creating & immediately closing a minimal 2-entry ring.
        let (supported, reason) = if !kernel_ok {
            (
                false,
                Some(format!(
                    "kernel {:?} below Linux 5.10 baseline for io_uring seam",
                    release
                )),
            )
        } else {
            let mut params = [0u8; 120];
            let fd = unsafe {
                libc::syscall(libc::SYS_io_uring_setup, 2u32, params.as_mut_ptr())
            };
            if fd >= 0 {
                unsafe {
                    libc::close(fd as libc::c_int);
                }
                (true, None)
            } else {
                let err = std::io::Error::last_os_error();
                (
                    false,
                    Some(format!("io_uring_setup unavailable: {}", err)),
                )
            }
        };
        IoUringProbe {
            supported,
            kernel_version: release,
            reason,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        IoUringProbe {
            supported: false,
            kernel_version: None,
            reason: Some(format!(
                "io_uring seam is Linux-only, unavailable on {}",
                std::env::consts::OS
            )),
        }
    }
}

/// Cross-platform fallback `IoUringSeam` that reports `CapabilityUnsupported` honestly (`INV-025`).
#[derive(Debug, Default)]
pub struct UnconfiguredIoUringSeam;

impl IoUringSeam for UnconfiguredIoUringSeam {
    fn seam_name(&self) -> &str {
        "unconfigured-io-uring-seam"
    }

    fn is_available(&self) -> bool {
        false
    }

    fn read_registered(
        &self,
        _raw_fd: i64,
        _offset: u64,
        _buf: &mut [u8],
    ) -> FsResult<usize> {
        Err(FsError::CapabilityUnsupported(
            "Linux io_uring seam is profiling-gated and not enabled; use RegisteredBufferPool + IoSubmissionRing"
                .into(),
        ))
    }
}

pub fn io_uring_capability_summary() -> DesktopMountCapabilities {
    let p = probe_io_uring();
    DesktopMountCapabilities {
        kind: MountKind::LinuxFuse,
        supported: p.supported,
        reason: p.reason,
    }
}
