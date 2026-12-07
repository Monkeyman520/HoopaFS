pub mod coherence;
#[cfg(target_os = "linux")]
pub mod linux;
#[cfg(not(target_os = "linux"))]
pub mod stub;

pub use coherence::{FuseCoherenceMode, FuseMountConfig, FusePassthroughConfig};
#[cfg(target_os = "linux")]
pub use linux::FuserMount;
#[cfg(not(target_os = "linux"))]
pub use stub::FuserMount;

#[cfg(test)]
mod tests {
    use super::*;
    use fs_core::FsError;

    #[test]
    fn passthrough_hook_rejects_honestly_in_p0() {
        let cfg = FusePassthroughConfig {
            enabled: true,
            backing_fd_limit: 16,
        };
        assert!(matches!(
            cfg.validate().unwrap_err(),
            FsError::CapabilityUnsupported(_)
        ));
        assert_eq!(FuseCoherenceMode::default(), FuseCoherenceMode::StrictCoherence);
    }
}
