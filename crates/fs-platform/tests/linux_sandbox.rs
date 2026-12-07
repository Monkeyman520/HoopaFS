#[cfg(target_os = "linux")]
mod linux_tests {
    use fs_core::FsError;
    use fs_platform::{
        SandboxLauncher, SandboxMode, SandboxPolicy, probe_sandbox_capabilities,
    };
    use tempfile::tempdir;

    #[test]
    fn linux_sandbox_landlock_and_user_mount_ns_confinement() {
        let caps = probe_sandbox_capabilities();
        assert_eq!(caps.platform, "linux");
        assert!(caps.no_new_privs_supported);

        let allowed = tempdir().unwrap();
        let forbidden = tempdir().unwrap();
        let allowed_file = allowed.path().join("inside.txt");
        let forbidden_file = forbidden.path().join("secret.txt");
        std::fs::write(&allowed_file, b"ok-sandbox").unwrap();
        std::fs::write(&forbidden_file, b"forbidden-secret").unwrap();

        // 1. Test Landlock + PR_SET_NO_NEW_PRIVS + rlimits + seccomp
        if caps.landlock_abi.is_some() {
            let policy = SandboxPolicy {
                allowed_ro_paths: vec![allowed.path().to_path_buf()],
                allowed_rw_paths: vec![allowed.path().to_path_buf()],
                mount_root: None,
                max_open_files: Some(256),
                max_file_size_bytes: Some(1024 * 1024),
                max_address_space_bytes: None,
                modes: SandboxMode {
                    enable_landlock: true,
                    enable_no_new_privs: true,
                    enable_rlimits: true,
                    enable_seccomp: caps.seccomp_supported,
                    enable_user_mount_ns: false,
                    allow_system_libs: true,
                    require_hard_enforcement: true,
                },
            };

            let out_ok = SandboxLauncher::run_command(
                &policy,
                "/bin/cat",
                &[allowed_file.to_str().unwrap()],
            )
            .unwrap();
            assert_eq!(out_ok.exit_code, 0);
            assert_eq!(out_ok.stdout, b"ok-sandbox");

            let out_denied = SandboxLauncher::run_command(
                &policy,
                "/bin/cat",
                &[forbidden_file.to_str().unwrap()],
            )
            .unwrap();
            assert_ne!(out_denied.exit_code, 0);
        }

        // 2. Test User/Mount Namespace + Landlock composable confinement
        if caps.user_mount_ns_supported {
            let ns_policy = SandboxPolicy {
                allowed_ro_paths: vec![allowed.path().to_path_buf()],
                allowed_rw_paths: vec![allowed.path().to_path_buf()],
                mount_root: None,
                max_open_files: Some(256),
                max_file_size_bytes: None,
                max_address_space_bytes: None,
                modes: SandboxMode {
                    enable_landlock: caps.landlock_abi.is_some(),
                    enable_no_new_privs: true,
                    enable_rlimits: true,
                    enable_seccomp: false,
                    enable_user_mount_ns: true,
                    allow_system_libs: true,
                    require_hard_enforcement: true,
                },
            };
            let out_ns = SandboxLauncher::run_command(
                &ns_policy,
                "/bin/cat",
                &[allowed_file.to_str().unwrap()],
            )
            .unwrap();
            assert_eq!(out_ns.exit_code, 0);
            assert_eq!(out_ns.stdout, b"ok-sandbox");
        }

        // 3. Negative test: invalid/nonexistent mount_root or hard enforcement failure returns explicit error (INV-025)
        let bad_policy = SandboxPolicy {
            mount_root: Some(allowed.path().join("nonexistent_root")),
            modes: SandboxMode {
                enable_landlock: false,
                enable_no_new_privs: true,
                enable_rlimits: false,
                enable_seccomp: false,
                enable_user_mount_ns: true,
                allow_system_libs: true,
                require_hard_enforcement: true,
            },
            ..Default::default()
        };
        let err = SandboxLauncher::run_command(&bad_policy, "/bin/true", &[]).unwrap_err();
        assert!(matches!(
            err,
            FsError::NotADirectory | FsError::CapabilityUnsupported(_)
        ));
    }
}
