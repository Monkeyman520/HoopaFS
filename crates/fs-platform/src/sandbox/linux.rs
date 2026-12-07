use std::ffi::CString;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;

use fs_core::{FsError, FsResult};

use super::{SandboxCapabilities, SandboxOutput, SandboxPolicy};

const SYS_LANDLOCK_CREATE_RULESET: libc::c_long = 444;
const SYS_LANDLOCK_ADD_RULE: libc::c_long = 445;
const SYS_LANDLOCK_RESTRICT_SELF: libc::c_long = 446;
const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1 << 0;
const LANDLOCK_RULE_PATH_BENEATH: u32 = 1;

const LL_ACCESS_EXECUTE: u64 = 1 << 0;
const LL_ACCESS_WRITE_FILE: u64 = 1 << 1;
const LL_ACCESS_READ_FILE: u64 = 1 << 2;
const LL_ACCESS_READ_DIR: u64 = 1 << 3;
const LL_ACCESS_REMOVE_DIR: u64 = 1 << 4;
const LL_ACCESS_REMOVE_FILE: u64 = 1 << 5;
const LL_ACCESS_MAKE_DIR: u64 = 1 << 7;
const LL_ACCESS_MAKE_REG: u64 = 1 << 8;
const LL_ACCESS_MAKE_SYM: u64 = 1 << 12;
const LL_ACCESS_REFER: u64 = 1 << 13;
const LL_ACCESS_TRUNCATE: u64 = 1 << 14;

const LL_FILE_RO_MASK: u64 = LL_ACCESS_EXECUTE | LL_ACCESS_READ_FILE;
const LL_DIR_RO_MASK: u64 = LL_FILE_RO_MASK | LL_ACCESS_READ_DIR;
const LL_FILE_RW_MASK: u64 = LL_FILE_RO_MASK | LL_ACCESS_WRITE_FILE;
const LL_V1_RW_MASK: u64 = LL_DIR_RO_MASK
    | LL_ACCESS_WRITE_FILE
    | LL_ACCESS_REMOVE_DIR
    | LL_ACCESS_REMOVE_FILE
    | LL_ACCESS_MAKE_DIR
    | LL_ACCESS_MAKE_REG
    | LL_ACCESS_MAKE_SYM;

#[repr(C)]
struct LandlockRulesetAttr {
    handled_access_fs: u64,
}

#[repr(C, packed)]
struct LandlockPathBeneathAttr {
    allowed_access: u64,
    parent_fd: i32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct SockFilter {
    code: u16,
    jt: u8,
    jf: u8,
    k: u32,
}

#[repr(C)]
struct SockFprog {
    len: u16,
    filter: *const SockFilter,
}

fn landlock_abi_version() -> Option<u32> {
    let ver = unsafe {
        libc::syscall(
            SYS_LANDLOCK_CREATE_RULESET,
            std::ptr::null::<LandlockRulesetAttr>(),
            0usize,
            LANDLOCK_CREATE_RULESET_VERSION,
        )
    };
    if ver > 0 {
        Some(ver as u32)
    } else {
        None
    }
}

fn probe_user_mount_ns() -> bool {
    unsafe {
        let pid = libc::fork();
        if pid < 0 {
            return false;
        }
        if pid == 0 {
            let rc = libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS);
            libc::_exit(if rc == 0 { 0 } else { 1 });
        }
        let mut status: libc::c_int = 0;
        let _ = libc::waitpid(pid, &mut status, 0);
        libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0
    }
}

pub fn probe_capabilities() -> SandboxCapabilities {
    let mut diagnostics = Vec::new();
    let landlock_abi = landlock_abi_version();
    if landlock_abi.is_none() {
        diagnostics.push("Landlock LSM unavailable on running kernel".to_string());
    }

    let no_new_privs_supported =
        unsafe { libc::prctl(libc::PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0) } >= 0;
    if !no_new_privs_supported {
        diagnostics.push("PR_GET_NO_NEW_PRIVS unsupported".to_string());
    }

    let seccomp_supported = unsafe { libc::prctl(libc::PR_GET_SECCOMP, 0, 0, 0, 0) } >= 0;
    if !seccomp_supported {
        diagnostics.push("seccomp unsupported".to_string());
    }

    let user_mount_ns_supported = probe_user_mount_ns();
    if !user_mount_ns_supported {
        diagnostics.push("unprivileged user+mount namespace (CLONE_NEWUSER|CLONE_NEWNS) denied".to_string());
    }

    SandboxCapabilities {
        platform: "linux".to_string(),
        landlock_abi,
        no_new_privs_supported,
        seccomp_supported,
        user_mount_ns_supported,
        diagnostics,
    }
}

fn open_path_fd(path: &Path) -> FsResult<(OwnedFd, bool)> {
    let is_dir = std::fs::metadata(path)
        .map(|m| m.is_dir())
        .unwrap_or(false);
    let cstr = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| FsError::InvalidArgument("path contains NUL byte".into()))?;
    let fd = unsafe { libc::open(cstr.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
    if fd < 0 {
        return Err(FsError::Io(format!(
            "failed to open sandbox path {:?}: {}",
            path,
            std::io::Error::last_os_error()
        )));
    }
    Ok((unsafe { OwnedFd::from_raw_fd(fd) }, is_dir))
}

fn handled_fs_mask(abi: u32) -> u64 {
    let mut mask = LL_V1_RW_MASK;
    if abi >= 2 {
        mask |= LL_ACCESS_REFER;
    }
    if abi >= 3 {
        mask |= LL_ACCESS_TRUNCATE;
    }
    mask
}

fn build_seccomp_filter() -> FsResult<Vec<SockFilter>> {
    #[cfg(target_arch = "x86_64")]
    const ARCH: u32 = 0xC000_003E;
    #[cfg(target_arch = "aarch64")]
    const ARCH: u32 = 0xC000_00B7;
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    return Err(FsError::CapabilityUnsupported(
        "seccomp filter architecture unsupported".into(),
    ));

    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    {
        const BPF_LD: u16 = 0x00;
        const BPF_W: u16 = 0x00;
        const BPF_ABS: u16 = 0x20;
        const BPF_JMP: u16 = 0x05;
        const BPF_JEQ: u16 = 0x10;
        const BPF_K: u16 = 0x00;
        const BPF_RET: u16 = 0x06;
        const SECCOMP_RET_ALLOW: u32 = 0x7FFF_0000;
        const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;
        const SECCOMP_RET_KILL_PROCESS: u32 = 0x8000_0000;

        let denied_nrs = [
            libc::SYS_ptrace as u32,
            libc::SYS_kexec_load as u32,
            libc::SYS_reboot as u32,
            libc::SYS_init_module as u32,
            libc::SYS_finit_module as u32,
            libc::SYS_delete_module as u32,
            libc::SYS_bpf as u32,
        ];

        let mut filters = Vec::with_capacity(4 + denied_nrs.len() + 2);
        // Load arch (offset 4 in seccomp_data)
        filters.push(SockFilter {
            code: BPF_LD | BPF_W | BPF_ABS,
            jt: 0,
            jf: 0,
            k: 4,
        });
        filters.push(SockFilter {
            code: BPF_JMP | BPF_JEQ | BPF_K,
            jt: 1,
            jf: 0,
            k: ARCH,
        });
        filters.push(SockFilter {
            code: BPF_RET | BPF_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_KILL_PROCESS,
        });
        // Load syscall nr (offset 0 in seccomp_data)
        filters.push(SockFilter {
            code: BPF_LD | BPF_W | BPF_ABS,
            jt: 0,
            jf: 0,
            k: 0,
        });
        let deny_jump_base = denied_nrs.len() as u8;
        for (i, nr) in denied_nrs.iter().enumerate() {
            let jump_to_deny = deny_jump_base - 1 - (i as u8) + 1;
            filters.push(SockFilter {
                code: BPF_JMP | BPF_JEQ | BPF_K,
                jt: jump_to_deny,
                jf: 0,
                k: *nr,
            });
        }
        filters.push(SockFilter {
            code: BPF_RET | BPF_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ALLOW,
        });
        filters.push(SockFilter {
            code: BPF_RET | BPF_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ERRNO | (libc::EPERM as u32),
        });
        Ok(filters)
    }
}

unsafe fn write_proc_file(path: *const libc::c_char, content: &[u8]) -> Result<(), libc::c_int> {
    let fd = libc::open(path, libc::O_WRONLY | libc::O_CLOEXEC);
    if fd < 0 {
        return Err(*libc::__errno_location());
    }
    let written = libc::write(fd, content.as_ptr().cast(), content.len());
    let err = *libc::__errno_location();
    libc::close(fd);
    if written < 0 || (written as usize) != content.len() {
        return Err(err);
    }
    Ok(())
}

pub fn run_sandboxed(
    policy: &SandboxPolicy,
    program: &str,
    args: &[&str],
) -> FsResult<SandboxOutput> {
    let caps = probe_capabilities();
    if policy.modes.require_hard_enforcement {
        if policy.modes.enable_landlock && caps.landlock_abi.is_none() {
            return Err(FsError::CapabilityUnsupported(
                "Landlock LSM required by SandboxPolicy but unsupported by host kernel (ENOTSUP)"
                    .into(),
            ));
        }
        if policy.modes.enable_no_new_privs && !caps.no_new_privs_supported {
            return Err(FsError::CapabilityUnsupported(
                "PR_SET_NO_NEW_PRIVS required but unsupported (ENOTSUP)".into(),
            ));
        }
        if policy.modes.enable_seccomp && !caps.seccomp_supported {
            return Err(FsError::CapabilityUnsupported(
                "seccomp required by SandboxPolicy but unsupported (ENOTSUP)".into(),
            ));
        }
        if policy.modes.enable_user_mount_ns && !caps.user_mount_ns_supported {
            return Err(FsError::CapabilityUnsupported(
                "Linux User/Mount Namespace required by SandboxPolicy but denied by host (ENOTSUP)"
                    .into(),
            ));
        }
    }

    // Pre-open path descriptors for Landlock rules before fork/namespace pivot.
    let mut ro_fds: Vec<(OwnedFd, bool)> = Vec::new();
    let mut rw_fds: Vec<(OwnedFd, bool)> = Vec::new();
    if policy.modes.enable_landlock && caps.landlock_abi.is_some() {
        for p in &policy.allowed_ro_paths {
            ro_fds.push(open_path_fd(p)?);
        }
        if policy.modes.allow_system_libs {
            for sys in ["/usr", "/lib", "/lib64", "/bin", "/etc/ld.so.cache"] {
                let p = Path::new(sys);
                if p.exists() {
                    if let Ok(fd) = open_path_fd(p) {
                        ro_fds.push(fd);
                    }
                }
            }
        }
        for p in &policy.allowed_rw_paths {
            rw_fds.push(open_path_fd(p)?);
        }
    }

    let ro_raw_fds: Vec<(RawFd, bool)> = ro_fds.iter().map(|(f, d)| (f.as_raw_fd(), *d)).collect();
    let rw_raw_fds: Vec<(RawFd, bool)> = rw_fds.iter().map(|(f, d)| (f.as_raw_fd(), *d)).collect();
    let mount_root_cstr: Option<CString> = match &policy.mount_root {
        Some(p) => {
            if !p.is_dir() {
                return Err(FsError::NotADirectory);
            }
            Some(
                CString::new(p.as_os_str().as_bytes())
                    .map_err(|_| FsError::InvalidArgument("mount_root contains NUL".into()))?,
            )
        }
        None => None,
    };

    let uid = unsafe { libc::geteuid() };
    let gid = unsafe { libc::getegid() };
    let uid_map_bytes = format!("0 {} 1\n", uid).into_bytes();
    let gid_map_bytes = format!("0 {} 1\n", gid).into_bytes();
    let setgroups_c = CString::new("/proc/self/setgroups").unwrap();
    let uid_map_c = CString::new("/proc/self/uid_map").unwrap();
    let gid_map_c = CString::new("/proc/self/gid_map").unwrap();
    let root_c = CString::new("/").unwrap();
    let dot_c = CString::new(".").unwrap();

    let seccomp_filters = if policy.modes.enable_seccomp && caps.seccomp_supported {
        Some(build_seccomp_filter()?)
    } else {
        None
    };

    let landlock_abi = caps.landlock_abi;
    let modes = policy.modes.clone();
    let max_open_files = policy.max_open_files;
    let max_file_size_bytes = policy.max_file_size_bytes;
    let max_address_space_bytes = policy.max_address_space_bytes;

    let mut cmd = Command::new(program);
    cmd.args(args);

    unsafe {
        cmd.pre_exec(move || {
            if modes.enable_user_mount_ns {
                if libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if let Err(e) = write_proc_file(setgroups_c.as_ptr(), b"deny") {
                    return Err(std::io::Error::from_raw_os_error(e));
                }
                if let Err(e) = write_proc_file(uid_map_c.as_ptr(), &uid_map_bytes) {
                    return Err(std::io::Error::from_raw_os_error(e));
                }
                if let Err(e) = write_proc_file(gid_map_c.as_ptr(), &gid_map_bytes) {
                    return Err(std::io::Error::from_raw_os_error(e));
                }
                if libc::mount(
                    std::ptr::null(),
                    root_c.as_ptr(),
                    std::ptr::null(),
                    libc::MS_REC | libc::MS_PRIVATE,
                    std::ptr::null(),
                ) != 0
                {
                    return Err(std::io::Error::last_os_error());
                }
                if let Some(ref mroot) = mount_root_cstr {
                    let bound = libc::mount(
                        mroot.as_ptr(),
                        mroot.as_ptr(),
                        std::ptr::null(),
                        libc::MS_BIND | libc::MS_REC,
                        std::ptr::null(),
                    ) == 0;
                    if bound && libc::chdir(mroot.as_ptr()) == 0 {
                        if libc::syscall(libc::SYS_pivot_root, dot_c.as_ptr(), dot_c.as_ptr()) == 0
                        {
                            let _ = libc::umount2(dot_c.as_ptr(), libc::MNT_DETACH);
                            if libc::chdir(root_c.as_ptr()) != 0 {
                                return Err(std::io::Error::last_os_error());
                            }
                        } else if libc::chroot(mroot.as_ptr()) != 0
                            || libc::chdir(root_c.as_ptr()) != 0
                        {
                            return Err(std::io::Error::last_os_error());
                        }
                    } else if libc::chroot(mroot.as_ptr()) != 0 || libc::chdir(root_c.as_ptr()) != 0
                    {
                        return Err(std::io::Error::last_os_error());
                    }
                }
            }

            if modes.enable_rlimits {
                if let Some(nofile) = max_open_files {
                    let lim = libc::rlimit {
                        rlim_cur: nofile,
                        rlim_max: nofile,
                    };
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &lim) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                if let Some(fsize) = max_file_size_bytes {
                    let lim = libc::rlimit {
                        rlim_cur: fsize,
                        rlim_max: fsize,
                    };
                    if libc::setrlimit(libc::RLIMIT_FSIZE, &lim) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                if let Some(as_bytes) = max_address_space_bytes {
                    let lim = libc::rlimit {
                        rlim_cur: as_bytes,
                        rlim_max: as_bytes,
                    };
                    if libc::setrlimit(libc::RLIMIT_AS, &lim) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
            }

            if modes.enable_no_new_privs || modes.enable_landlock || modes.enable_seccomp {
                if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }

            if modes.enable_landlock {
                if let Some(abi) = landlock_abi {
                    let handled = handled_fs_mask(abi);
                    let attr = LandlockRulesetAttr {
                        handled_access_fs: handled,
                    };
                    let ruleset_fd = libc::syscall(
                        SYS_LANDLOCK_CREATE_RULESET,
                        &attr as *const LandlockRulesetAttr,
                        std::mem::size_of::<LandlockRulesetAttr>(),
                        0u32,
                    );
                    if ruleset_fd < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    let ruleset_fd = ruleset_fd as RawFd;
                    for &(fd, is_dir) in &ro_raw_fds {
                        let mask = if is_dir { LL_DIR_RO_MASK } else { LL_FILE_RO_MASK };
                        let rule = LandlockPathBeneathAttr {
                            allowed_access: mask & handled,
                            parent_fd: fd,
                        };
                        if libc::syscall(
                            SYS_LANDLOCK_ADD_RULE,
                            ruleset_fd,
                            LANDLOCK_RULE_PATH_BENEATH,
                            &rule as *const LandlockPathBeneathAttr,
                            0u32,
                        ) != 0
                        {
                            let err = std::io::Error::last_os_error();
                            libc::close(ruleset_fd);
                            return Err(err);
                        }
                    }
                    for &(fd, is_dir) in &rw_raw_fds {
                        let mask = if is_dir {
                            handled
                        } else {
                            (LL_FILE_RW_MASK | if abi >= 3 { LL_ACCESS_TRUNCATE } else { 0 }) & handled
                        };
                        let rule = LandlockPathBeneathAttr {
                            allowed_access: mask,
                            parent_fd: fd,
                        };
                        if libc::syscall(
                            SYS_LANDLOCK_ADD_RULE,
                            ruleset_fd,
                            LANDLOCK_RULE_PATH_BENEATH,
                            &rule as *const LandlockPathBeneathAttr,
                            0u32,
                        ) != 0
                        {
                            let err = std::io::Error::last_os_error();
                            libc::close(ruleset_fd);
                            return Err(err);
                        }
                    }
                    if libc::syscall(SYS_LANDLOCK_RESTRICT_SELF, ruleset_fd, 0u32) != 0 {
                        let err = std::io::Error::last_os_error();
                        libc::close(ruleset_fd);
                        return Err(err);
                    }
                    libc::close(ruleset_fd);
                }
            }

            if let Some(ref prog_vec) = seccomp_filters {
                let prog = SockFprog {
                    len: prog_vec.len() as u16,
                    filter: prog_vec.as_ptr(),
                };
                if libc::prctl(
                    libc::PR_SET_SECCOMP,
                    libc::SECCOMP_MODE_FILTER,
                    &prog as *const SockFprog,
                ) != 0
                {
                    return Err(std::io::Error::last_os_error());
                }
            }

            Ok(())
        });
    }

    let output = cmd
        .output()
        .map_err(|e| FsError::Io(format!("sandboxed command launch failed: {}", e)))?;
    Ok(SandboxOutput {
        exit_code: output.status.code().unwrap_or(-1),
        stdout: output.stdout,
        stderr: output.stderr,
    })
}
