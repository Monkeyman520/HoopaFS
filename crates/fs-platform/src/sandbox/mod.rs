use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use fs_core::{AuditAction, AuditEvent, AuditOutcome, AuditSink, FsError, FsResult, now_unix_ns};

#[cfg(target_os = "linux")]
mod linux;
pub mod macos;
#[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
mod stub;
#[cfg(target_os = "windows")]
mod windows;

pub use macos::generate_seatbelt_profile;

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
    #[cfg(target_os = "windows")]
    {
        windows::probe_capabilities()
    }
    #[cfg(target_os = "macos")]
    {
        macos::probe_capabilities()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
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
        #[cfg(target_os = "windows")]
        {
            windows::run_sandboxed(policy, program, args)
        }
        #[cfg(target_os = "macos")]
        {
            macos::run_sandboxed(policy, program, args)
        }
        #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
        {
            stub::run_sandboxed(policy, program, args)
        }
    }

    pub fn run_command_with_audit(
        policy: &SandboxPolicy,
        program: &str,
        args: &[&str],
        audit: &dyn AuditSink,
    ) -> FsResult<SandboxOutput> {
        let res = Self::run_command(policy, program, args);
        let (outcome, detail) = match &res {
            Ok(out) => (
                if out.exit_code == 0 {
                    AuditOutcome::Success
                } else {
                    AuditOutcome::Denied
                },
                format!("sandboxed {:?} exited with {}", program, out.exit_code),
            ),
            Err(FsError::CapabilityUnsupported(m))
            | Err(FsError::PermissionDenied(m))
            | Err(FsError::NamespaceEscape(m)) => (
                AuditOutcome::Denied,
                format!("sandboxed {:?} denied: {}", program, m),
            ),
            Err(e) => (
                AuditOutcome::Failed,
                format!("sandboxed {:?} failed: {}", program, e),
            ),
        };
        let _ = audit.record(AuditEvent::new(
            AuditAction::SandboxEnforce,
            outcome,
            std::env::consts::OS,
            detail,
            now_unix_ns(),
        ));
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sandbox_capabilities_report_honestly_per_platform() {
        let caps = probe_sandbox_capabilities();
        assert_eq!(caps.platform, std::env::consts::OS);
        #[cfg(target_os = "linux")]
        {
            assert_eq!(caps.platform, "linux");
        }
        #[cfg(target_os = "windows")]
        {
            assert!(caps.landlock_abi.is_none());
            assert!(!caps.user_mount_ns_supported);
            assert!(
                caps.diagnostics
                    .iter()
                    .any(|d| d.contains("Job Object") && d.contains("Restricted Token"))
            );
        }
        #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
        {
            use fs_core::FsError;
            assert!(caps.landlock_abi.is_none());
            assert!(!caps.user_mount_ns_supported);
            let policy = SandboxPolicy::default();
            let err = SandboxLauncher::run_command(&policy, "echo", &["hi"]).unwrap_err();
            assert!(matches!(err, FsError::CapabilityUnsupported(_)));
        }
    }

    #[cfg(target_os = "windows")]
    #[test]
    fn windows_sandbox_job_object_restricted_token_and_denial() {
        use fs_core::FsError;
        use tempfile::tempdir;

        let allowed = tempdir().unwrap();
        let forbidden = tempdir().unwrap();
        let allowed_file = allowed.path().join("inside.txt");
        let forbidden_write = forbidden.path().join("blocked.txt");
        std::fs::write(&allowed_file, b"ok-win-sandbox").unwrap();

        let policy = SandboxPolicy {
            allowed_ro_paths: vec![allowed.path().to_path_buf()],
            allowed_rw_paths: vec![],
            mount_root: Some(allowed.path().to_path_buf()),
            max_open_files: None,
            max_file_size_bytes: None,
            max_address_space_bytes: Some(128 * 1024 * 1024),
            modes: SandboxMode {
                enable_rlimits: true,
                allow_system_libs: true,
                require_hard_enforcement: true,
                ..Default::default()
            },
        };

        // 1. Reading allowed path inside confined working dir succeeds under Job + Restricted Token
        let out_ok = SandboxLauncher::run_command(
            &policy,
            "cmd.exe",
            &["/C", "type", allowed_file.to_str().unwrap()],
        )
        .unwrap();
        assert_eq!(out_ok.exit_code, 0, "stderr: {}", String::from_utf8_lossy(&out_ok.stderr));
        assert_eq!(out_ok.stdout, b"ok-win-sandbox");

        // 2. Writing to unauthorized Medium-integrity host path is denied by Low-Integrity Restricted Token (SEC-015)
        let write_cmd = format!("echo hacked > \"{}\"", forbidden_write.display());
        let out_denied = SandboxLauncher::run_command(&policy, "cmd.exe", &["/C", &write_cmd]).unwrap();
        assert_ne!(out_denied.exit_code, 0);
        assert!(!forbidden_write.exists());

        // 3. Invalid mount_root fails closed cleanly
        let bad_policy = SandboxPolicy {
            mount_root: Some(allowed.path().join("nonexistent_root")),
            ..Default::default()
        };
        let err = SandboxLauncher::run_command(&bad_policy, "cmd.exe", &["/C", "echo", "hi"])
            .unwrap_err();
        assert!(matches!(err, FsError::NotADirectory));

        // 4. allow_system_libs=false blocks launching system executable outside allowed paths
        let strict_policy = SandboxPolicy {
            mount_root: Some(allowed.path().to_path_buf()),
            modes: SandboxMode {
                allow_system_libs: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let esc_err =
            SandboxLauncher::run_command(&strict_policy, "C:\\Windows\\System32\\cmd.exe", &["/C", "echo"])
                .unwrap_err();
        assert!(matches!(esc_err, FsError::NamespaceEscape(_)));

        // 5. Job Object memory bound enforcement (512 KiB limit denies normal process commit)
        let tight_mem_policy = SandboxPolicy {
            mount_root: Some(allowed.path().to_path_buf()),
            max_address_space_bytes: Some(512 * 1024),
            modes: SandboxMode {
                enable_rlimits: true,
                allow_system_libs: true,
                require_hard_enforcement: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mem_res = SandboxLauncher::run_command(&tight_mem_policy, "cmd.exe", &["/C", "echo", "mem"]);
        match mem_res {
            Ok(out) => assert_ne!(out.exit_code, 0, "expected Job Object memory limit to reject 512KiB-capped process"),
            Err(_) => {}
        }

        // 6. AuditSink records SandboxEnforce
        struct TestSink(parking_lot::Mutex<Vec<AuditEvent>>);
        impl AuditSink for TestSink {
            fn record(&self, mut ev: AuditEvent) -> FsResult<u64> {
                let mut g = self.0.lock();
                ev.seq = (g.len() + 1) as u64;
                g.push(ev);
                Ok(g.len() as u64)
            }
        }
        let sink = TestSink(parking_lot::Mutex::new(Vec::new()));
        let audited = SandboxLauncher::run_command_with_audit(
            &policy,
            "cmd.exe",
            &["/C", "type", allowed_file.to_str().unwrap()],
            &sink,
        )
        .unwrap();
        assert_eq!(audited.exit_code, 0);
        let recorded = sink.0.lock();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].action, AuditAction::SandboxEnforce);
        assert_eq!(recorded[0].outcome, AuditOutcome::Success);
    }
}
