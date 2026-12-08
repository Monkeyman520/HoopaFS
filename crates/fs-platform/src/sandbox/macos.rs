use fs_core::{FsError, FsResult};
use std::path::Path;

use super::SandboxPolicy;
#[cfg(target_os = "macos")]
use super::{SandboxCapabilities, SandboxOutput};

fn escape_sbpl_path(p: &Path) -> FsResult<String> {
    let raw = p.to_str().ok_or_else(|| {
        FsError::InvalidArgument(format!("sandbox path {:?} is not valid UTF-8", p))
    })?;
    if raw.is_empty() || raw.contains('\0') {
        return Err(FsError::InvalidArgument(format!(
            "invalid sandbox path {:?}",
            p
        )));
    }
    Ok(raw.replace('\\', "\\\\").replace('"', "\\\""))
}

/// Generates a deterministic Apple Seatbelt (`.sb`) profile enforcing deny-by-default
/// with allow-only rules for `mount_root`, `allowed_ro_paths`, and `allowed_rw_paths` (`SEC-015`).
pub fn generate_seatbelt_profile(policy: &SandboxPolicy) -> FsResult<String> {
    let mut lines = vec![
        "(version 1)".to_string(),
        "(deny default)".to_string(),
        "(allow process*)".to_string(),
        "(allow signal (target self))".to_string(),
        "(allow sysctl-read)".to_string(),
        "(allow file-read-metadata (literal \"/\"))".to_string(),
    ];

    if policy.modes.allow_system_libs {
        lines.push("(allow mach-lookup)".to_string());
        lines.push(
            "(allow file-read*\n    (subpath \"/System\")\n    (subpath \"/usr/lib\")\n    (subpath \"/usr/share\")\n    (subpath \"/Library\")\n    (subpath \"/bin\")\n    (subpath \"/usr/bin\")\n    (subpath \"/private/var/db/dyld\")\n    (literal \"/dev/null\")\n    (literal \"/dev/urandom\")\n    (literal \"/dev/random\"))"
                .to_string(),
        );
    }

    if let Some(ref root) = policy.mount_root {
        let esc = escape_sbpl_path(root)?;
        lines.push(format!(
            "(allow file-read* file-write* (subpath \"{}\"))",
            esc
        ));
    }

    for ro in &policy.allowed_ro_paths {
        let esc = escape_sbpl_path(ro)?;
        lines.push(format!("(allow file-read* (subpath \"{}\"))", esc));
    }

    for rw in &policy.allowed_rw_paths {
        let esc = escape_sbpl_path(rw)?;
        lines.push(format!(
            "(allow file-read* file-write* (subpath \"{}\"))",
            esc
        ));
    }

    Ok(lines.join("\n") + "\n")
}

#[cfg(target_os = "macos")]
pub fn probe_capabilities() -> SandboxCapabilities {
    let seatbelt_present = Path::new("/usr/bin/sandbox-exec").exists();
    let mut diagnostics = Vec::new();
    if seatbelt_present {
        diagnostics.push("macOS Seatbelt (/usr/bin/sandbox-exec) + setrlimit available".to_string());
    } else {
        diagnostics.push("/usr/bin/sandbox-exec unavailable on host (ENOTSUP)".to_string());
    }
    SandboxCapabilities {
        platform: "macos".to_string(),
        landlock_abi: None,
        no_new_privs_supported: false,
        seccomp_supported: false,
        user_mount_ns_supported: false,
        diagnostics,
    }
}

#[cfg(target_os = "macos")]
pub fn run_sandboxed(
    policy: &SandboxPolicy,
    program: &str,
    args: &[&str],
) -> FsResult<SandboxOutput> {
    use std::io::Write;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};

    if !Path::new("/usr/bin/sandbox-exec").exists() {
        return Err(FsError::CapabilityUnsupported(
            "/usr/bin/sandbox-exec is unavailable on this macOS host (ENOTSUP)".into(),
        ));
    }

    if let Some(ref root) = policy.mount_root {
        if !root.is_dir() {
            return Err(FsError::NotADirectory);
        }
    }

    let profile = generate_seatbelt_profile(policy)?;
    let mut profile_file = tempfile::NamedTempFile::new()
        .map_err(|e| FsError::Io(format!("failed to create Seatbelt profile temp file: {}", e)))?;
    profile_file
        .write_all(profile.as_bytes())
        .map_err(|e| FsError::Io(format!("failed to write Seatbelt profile: {}", e)))?;
    let profile_path = profile_file.path().to_path_buf();

    let mut cmd = Command::new("/usr/bin/sandbox-exec");
    cmd.arg("-f").arg(&profile_path).arg(program).args(args);
    if let Some(ref root) = policy.mount_root {
        cmd.current_dir(root);
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

    if policy.modes.enable_rlimits {
        let max_files = policy.max_open_files;
        let max_fsize = policy.max_file_size_bytes;
        let max_as = policy.max_address_space_bytes;
        unsafe {
            cmd.pre_exec(move || {
                if let Some(n) = max_files {
                    let rl = libc::rlimit {
                        rlim_cur: n as libc::rlim_t,
                        rlim_max: n as libc::rlim_t,
                    };
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &rl) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                if let Some(sz) = max_fsize {
                    let rl = libc::rlimit {
                        rlim_cur: sz as libc::rlim_t,
                        rlim_max: sz as libc::rlim_t,
                    };
                    if libc::setrlimit(libc::RLIMIT_FSIZE, &rl) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                if let Some(mem) = max_as {
                    let rl = libc::rlimit {
                        rlim_cur: mem as libc::rlim_t,
                        rlim_max: mem as libc::rlim_t,
                    };
                    if libc::setrlimit(libc::RLIMIT_AS, &rl) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
    }

    let out = cmd
        .output()
        .map_err(|e| FsError::Io(format!("failed to execute sandbox-exec: {}", e)))?;
    Ok(SandboxOutput {
        exit_code: out.status.code().unwrap_or(-1),
        stdout: out.stdout,
        stderr: out.stderr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::SandboxMode;
    use std::path::PathBuf;

    #[test]
    fn seatbelt_profile_generator_emits_deny_default_and_allow_only_paths() {
        let policy = SandboxPolicy {
            allowed_ro_paths: vec![PathBuf::from("/opt/ro-data")],
            allowed_rw_paths: vec![PathBuf::from("/tmp/work\"dir")],
            mount_root: Some(PathBuf::from("/Volumes/HoopaRoot")),
            max_open_files: Some(256),
            max_file_size_bytes: None,
            max_address_space_bytes: None,
            modes: SandboxMode {
                allow_system_libs: true,
                ..Default::default()
            },
        };
        let sb = generate_seatbelt_profile(&policy).unwrap();
        assert!(sb.starts_with("(version 1)\n(deny default)\n"));
        assert!(sb.contains("(allow file-read* file-write* (subpath \"/Volumes/HoopaRoot\"))"));
        assert!(sb.contains("(allow file-read* (subpath \"/opt/ro-data\"))"));
        assert!(sb.contains("(allow file-read* file-write* (subpath \"/tmp/work\\\"dir\"))"));
        assert!(sb.contains("(subpath \"/System\")"));

        let mut no_sys = policy.clone();
        no_sys.modes.allow_system_libs = false;
        let sb_nosys = generate_seatbelt_profile(&no_sys).unwrap();
        assert!(!sb_nosys.contains("(subpath \"/System\")"));
    }

    #[test]
    fn seatbelt_profile_rejects_empty_or_nul_paths() {
        let mut bad = SandboxPolicy::default();
        bad.allowed_ro_paths.push(PathBuf::from(""));
        assert!(matches!(
            generate_seatbelt_profile(&bad).unwrap_err(),
            FsError::InvalidArgument(_)
        ));
    }
}
