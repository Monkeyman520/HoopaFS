pub mod coherence;
#[cfg(target_os = "linux")]
pub mod linux;
#[cfg(not(target_os = "linux"))]
pub mod stub;

pub use coherence::{
    FuseCoherenceMode, FuseMountConfig, FusePassthroughConfig, FusePassthroughProbe,
    kernel_supports_fuse_passthrough, probe_fuse_passthrough,
};
#[cfg(target_os = "linux")]
pub use linux::FuserMount;
#[cfg(not(target_os = "linux"))]
pub use stub::FuserMount;

#[cfg(test)]
mod tests {
    use super::*;
    use fs_core::{FsError, FusePassthroughMode};

    #[test]
    fn passthrough_probe_and_modes_behave_honestly() {
        assert!(kernel_supports_fuse_passthrough("6.9.0"));
        assert!(kernel_supports_fuse_passthrough("6.18.58.1-microsoft-standard-WSL2"));
        assert!(!kernel_supports_fuse_passthrough("6.8.12-generic"));
        assert!(!kernel_supports_fuse_passthrough("5.15.0"));

        let unsupported = FusePassthroughProbe {
            supported: false,
            kernel_version: Some("6.6.0".into()),
            has_cap_sys_admin: false,
            reason: Some("kernel too old".into()),
        };
        let supported = FusePassthroughProbe {
            supported: true,
            kernel_version: Some("6.18.0".into()),
            has_cap_sys_admin: true,
            reason: None,
        };

        let req_cfg = FusePassthroughConfig::with_mode(FusePassthroughMode::Required, 16);
        assert!(matches!(
            req_cfg.resolve_with_probe(&unsupported).unwrap_err(),
            FsError::CapabilityUnsupported(_)
        ));
        assert!(req_cfg.resolve_with_probe(&supported).unwrap());

        let opp_cfg = FusePassthroughConfig::with_mode(FusePassthroughMode::Opportunistic, 16);
        assert!(!opp_cfg.resolve_with_probe(&unsupported).unwrap());
        assert!(opp_cfg.resolve_with_probe(&supported).unwrap());

        let legacy_enabled = FusePassthroughConfig {
            enabled: true,
            backing_fd_limit: 8,
            ..Default::default()
        };
        assert_eq!(legacy_enabled.effective_mode(), FusePassthroughMode::Required);
        assert_eq!(FuseCoherenceMode::default(), FuseCoherenceMode::StrictCoherence);
    }
}
