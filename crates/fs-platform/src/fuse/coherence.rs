use fs_core::{FsError, FsResult};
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

/// Reserved P1/P2 kernel `FUSE_PASSTHROUGH` read-only extension hook (`ADR-0005`, `ADR-0011`).
/// Not active in P0: enabling it returns `CapabilityUnsupported` (`ENOTSUP`, `INV-025`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FusePassthroughConfig {
    pub enabled: bool,
    pub backing_fd_limit: usize,
}

impl FusePassthroughConfig {
    pub fn validate(&self) -> FsResult<()> {
        if self.enabled {
            return Err(FsError::CapabilityUnsupported(
                "FUSE_PASSTHROUGH is reserved for P1/P2 and disabled in P0 (ENOTSUP)".into(),
            ));
        }
        Ok(())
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
