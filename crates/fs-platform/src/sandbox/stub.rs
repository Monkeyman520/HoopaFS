use fs_core::{FsError, FsResult};

use super::{SandboxCapabilities, SandboxOutput, SandboxPolicy};

pub fn probe_capabilities() -> SandboxCapabilities {
    SandboxCapabilities {
        platform: std::env::consts::OS.to_string(),
        landlock_abi: None,
        no_new_privs_supported: false,
        seccomp_supported: false,
        user_mount_ns_supported: false,
        diagnostics: vec![format!(
            "Linux sandbox primitives (Landlock, User/Mount NS, Seccomp) are unsupported on {} (ENOTSUP)",
            std::env::consts::OS
        )],
    }
}

pub fn run_sandboxed(
    _policy: &SandboxPolicy,
    _program: &str,
    _args: &[&str],
) -> FsResult<SandboxOutput> {
    Err(FsError::CapabilityUnsupported(format!(
        "Linux sandbox is unavailable on platform {} (ENOTSUP)",
        std::env::consts::OS
    )))
}
