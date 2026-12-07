use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use fs_core::FsResult;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(not(target_os = "linux"))]
mod stub;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxMode {
    pub enable_landlock: bool,
    pub enable_no_new_privs: bool,
    pub enable_rlimits: bool,
    pub enable_seccomp: bool,
    pub enable_user_mount_ns: bool,
    pub allow_system_libs: bool,
    pub require_hard_enforcement: bool,
}

impl Default for SandboxMode {
    fn default() -> Self {
        Self {
            enable_landlock: true,
            enable_no_new_privs: true,
            enable_rlimits: true,
            enable_seccomp: false,
            enable_user_mount_ns: false,
            allow_system_libs: true,
            require_hard_enforcement: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxPolicy {
    pub allowed_ro_paths: Vec<PathBuf>,
    pub allowed_rw_paths: Vec<PathBuf>,
    pub mount_root: Option<PathBuf>,
    pub max_open_files: Option<u64>,
    pub max_file_size_bytes: Option<u64>,
    pub max_address_space_bytes: Option<u64>,
    pub modes: SandboxMode,
}

impl Default for SandboxPolicy {
    fn default() -> Self {
        Self {
            allowed_ro_paths: Vec::new(),
            allowed_rw_paths: Vec::new(),
            mount_root: None,
            max_open_files: Some(1024),
            max_file_size_bytes: None,
            max_address_space_bytes: None,
            modes: SandboxMode::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxCapabilities {
    pub platform: String,
    pub landlock_abi: Option<u32>,
    pub no_new_privs_supported: bool,
    pub seccomp_supported: bool,
    pub user_mount_ns_supported: bool,
    pub diagnostics: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxOutput {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

pub fn probe_sandbox_capabilities() -> SandboxCapabilities {
    #[cfg(target_os = "linux")]
    {
        linux::probe_capabilities()
    }
    #[cfg(not(target_os = "linux"))]
    {
        stub::probe_capabilities()
    }
}

pub struct SandboxLauncher;

impl SandboxLauncher {
    pub fn run_command(
        policy: &SandboxPolicy,
        program: &str,
        args: &[&str],
    ) -> FsResult<SandboxOutput> {
        #[cfg(target_os = "linux")]
        {
            linux::run_sandboxed(policy, program, args)
        }
        #[cfg(not(target_os = "linux"))]
        {
            stub::run_sandboxed(policy, program, args)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_linux_host_reports_enotsup_honestly() {
        let caps = probe_sandbox_capabilities();
        #[cfg(not(target_os = "linux"))]
        {
            use fs_core::FsError;
            assert!(caps.landlock_abi.is_none());
            assert!(!caps.user_mount_ns_supported);
            let policy = SandboxPolicy::default();
            let err = SandboxLauncher::run_command(&policy, "echo", &["hi"]).unwrap_err();
            assert!(matches!(err, FsError::CapabilityUnsupported(_)));
        }
        #[cfg(target_os = "linux")]
        {
            assert_eq!(caps.platform, "linux");
        }
    }
}
