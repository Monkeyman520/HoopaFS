#![cfg(target_os = "windows")]

use fs_core::{FsError, FsResult};
use std::ffi::OsStr;
use std::io::Read;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::FromRawHandle;
use std::path::{Path, PathBuf};
use std::thread;
use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE,
    SetHandleInformation,
};
use windows_sys::Win32::Security::{
    CreateRestrictedToken, CreateWellKnownSid, DISABLE_MAX_PRIVILEGE,
    SECURITY_ATTRIBUTES, SID_AND_ATTRIBUTES, SetTokenInformation, TOKEN_ADJUST_DEFAULT,
    TOKEN_ADJUST_GROUPS, TOKEN_ASSIGN_PRIMARY, TOKEN_DUPLICATE, TOKEN_MANDATORY_LABEL, TOKEN_QUERY,
    TokenIntegrityLevel, WinBuiltinAdministratorsSid, WinLowLabelSid,
};

const SE_GROUP_INTEGRITY: u32 = 0x0000_0020;
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_ACTIVE_PROCESS,
    JOB_OBJECT_LIMIT_JOB_MEMORY, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOB_OBJECT_LIMIT_PROCESS_MEMORY, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectExtendedLimitInformation, SetInformationJobObject,
};
use windows_sys::Win32::System::Pipes::CreatePipe;
use windows_sys::Win32::System::Threading::{
    CREATE_SUSPENDED, CreateProcessAsUserW, DETACHED_PROCESS, GetCurrentProcess,
    GetExitCodeProcess, INFINITE, OpenProcessToken, PROCESS_INFORMATION, ResumeThread,
    STARTF_USESTDHANDLES, STARTUPINFOW, TerminateProcess, WaitForSingleObject,
};

use super::{SandboxCapabilities, SandboxOutput, SandboxPolicy};

struct OwnedHandle(HANDLE);

impl OwnedHandle {
    fn raw(&self) -> HANDLE {
        self.0
    }

    fn into_raw(mut self) -> HANDLE {
        let h = self.0;
        self.0 = std::ptr::null_mut();
        h
    }
}

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

fn to_wide_null(s: &str) -> Vec<u16> {
    OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn quote_win32_arg(arg: &str) -> String {
    if !arg.is_empty() && !arg.chars().any(|c| c == ' ' || c == '\t' || c == '"') {
        return arg.to_string();
    }
    let mut out = String::from("\"");
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        if ch == '\\' {
            backslashes += 1;
        } else if ch == '"' {
            out.push_str(&"\\".repeat(backslashes * 2 + 1));
            out.push('"');
            backslashes = 0;
        } else {
            out.push_str(&"\\".repeat(backslashes));
            backslashes = 0;
            out.push(ch);
        }
    }
    out.push_str(&"\\".repeat(backslashes * 2));
    out.push('"');
    out
}

fn build_cmdline(program: &str, args: &[&str]) -> Vec<u16> {
    let mut parts = Vec::with_capacity(1 + args.len());
    parts.push(quote_win32_arg(program));
    for a in args {
        parts.push(quote_win32_arg(a));
    }
    to_wide_null(&parts.join(" "))
}

pub fn probe_capabilities() -> SandboxCapabilities {
    let mut diagnostics = Vec::new();
    let job_ok = unsafe {
        let j = CreateJobObjectW(std::ptr::null(), std::ptr::null());
        if j.is_null() {
            diagnostics.push(format!(
                "CreateJobObjectW failed (win32 error {})",
                GetLastError()
            ));
            false
        } else {
            CloseHandle(j);
            true
        }
    };

    let mut token_ok = false;
    unsafe {
        let mut tok: HANDLE = std::ptr::null_mut();
        if OpenProcessToken(
            GetCurrentProcess(),
            TOKEN_DUPLICATE | TOKEN_QUERY,
            &mut tok,
        ) != 0
        {
            let _tok_guard = OwnedHandle(tok);
            let mut rtok: HANDLE = std::ptr::null_mut();
            if CreateRestrictedToken(
                tok,
                DISABLE_MAX_PRIVILEGE,
                0,
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
                std::ptr::null(),
                &mut rtok,
            ) != 0
            {
                let _rtok_guard = OwnedHandle(rtok);
                token_ok = true;
            } else {
                diagnostics.push(format!(
                    "CreateRestrictedToken failed (win32 error {})",
                    GetLastError()
                ));
            }
        } else {
            diagnostics.push(format!(
                "OpenProcessToken failed (win32 error {})",
                GetLastError()
            ));
        }
    }

    if job_ok && token_ok {
        diagnostics.push(
            "Windows Job Object (KILL_ON_JOB_CLOSE, process/memory limits) + Restricted Token (DISABLE_MAX_PRIVILEGE + Low Integrity SID) supported"
                .to_string(),
        );
    }

    SandboxCapabilities {
        platform: "windows".to_string(),
        landlock_abi: None,
        no_new_privs_supported: false,
        seccomp_supported: false,
        user_mount_ns_supported: false,
        diagnostics,
    }
}

fn create_inheritable_pipe() -> FsResult<(OwnedHandle, OwnedHandle)> {
    let mut sa = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: std::ptr::null_mut(),
        bInheritHandle: 1,
    };
    let mut read_h: HANDLE = std::ptr::null_mut();
    let mut write_h: HANDLE = std::ptr::null_mut();
    if unsafe { CreatePipe(&mut read_h, &mut write_h, &mut sa, 0) } == 0 {
        return Err(FsError::Io(format!(
            "CreatePipe failed (win32 error {})",
            unsafe { GetLastError() }
        )));
    }
    let read_guard = OwnedHandle(read_h);
    let write_guard = OwnedHandle(write_h);
    if unsafe { SetHandleInformation(read_guard.raw(), HANDLE_FLAG_INHERIT, 0) } == 0 {
        return Err(FsError::Io(format!(
            "SetHandleInformation failed (win32 error {})",
            unsafe { GetLastError() }
        )));
    }
    Ok((read_guard, write_guard))
}

fn create_restricted_low_token() -> FsResult<OwnedHandle> {
    let mut cur_token: HANDLE = std::ptr::null_mut();
    if unsafe {
        OpenProcessToken(
            GetCurrentProcess(),
            TOKEN_DUPLICATE
                | TOKEN_QUERY
                | TOKEN_ADJUST_DEFAULT
                | TOKEN_ADJUST_GROUPS
                | TOKEN_ASSIGN_PRIMARY,
            &mut cur_token,
        )
    } == 0
    {
        return Err(FsError::PermissionDenied(format!(
            "OpenProcessToken failed (win32 error {})",
            unsafe { GetLastError() }
        )));
    }
    let cur_guard = OwnedHandle(cur_token);

    let mut admin_sid_buf = [0u8; 64];
    let mut admin_sid_len = admin_sid_buf.len() as u32;
    let disable_admin = unsafe {
        CreateWellKnownSid(
            WinBuiltinAdministratorsSid,
            std::ptr::null_mut(),
            admin_sid_buf.as_mut_ptr() as *mut _,
            &mut admin_sid_len,
        ) != 0
    };

    let disable_sids = [SID_AND_ATTRIBUTES {
        Sid: admin_sid_buf.as_mut_ptr() as *mut _,
        Attributes: 0,
    }];

    let mut restricted: HANDLE = std::ptr::null_mut();
    let ok = unsafe {
        CreateRestrictedToken(
            cur_guard.raw(),
            DISABLE_MAX_PRIVILEGE,
            if disable_admin { 1 } else { 0 },
            if disable_admin {
                disable_sids.as_ptr()
            } else {
                std::ptr::null()
            },
            0,
            std::ptr::null(),
            0,
            std::ptr::null(),
            &mut restricted,
        )
    };
    if ok == 0 {
        return Err(FsError::CapabilityUnsupported(format!(
            "CreateRestrictedToken failed (win32 error {})",
            unsafe { GetLastError() }
        )));
    }
    let restricted_guard = OwnedHandle(restricted);

    let mut low_sid_buf = [0u8; 64];
    let mut low_sid_len = low_sid_buf.len() as u32;
    if unsafe {
        CreateWellKnownSid(
            WinLowLabelSid,
            std::ptr::null_mut(),
            low_sid_buf.as_mut_ptr() as *mut _,
            &mut low_sid_len,
        )
    } == 0
    {
        return Err(FsError::CapabilityUnsupported(format!(
            "CreateWellKnownSid(WinLowLabelSid) failed (win32 error {})",
            unsafe { GetLastError() }
        )));
    }

    let tml = TOKEN_MANDATORY_LABEL {
        Label: SID_AND_ATTRIBUTES {
            Sid: low_sid_buf.as_mut_ptr() as *mut _,
            Attributes: SE_GROUP_INTEGRITY,
        },
    };
    if unsafe {
        SetTokenInformation(
            restricted_guard.raw(),
            TokenIntegrityLevel,
            &tml as *const _ as *const _,
            std::mem::size_of::<TOKEN_MANDATORY_LABEL>() as u32 + low_sid_len,
        )
    } == 0
    {
        return Err(FsError::CapabilityUnsupported(format!(
            "SetTokenInformation(TokenIntegrityLevel=Low) failed (win32 error {})",
            unsafe { GetLastError() }
        )));
    }

    Ok(restricted_guard)
}

fn create_confined_job(policy: &SandboxPolicy) -> FsResult<OwnedHandle> {
    let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    if job.is_null() {
        return Err(FsError::CapabilityUnsupported(format!(
            "CreateJobObjectW failed (win32 error {})",
            unsafe { GetLastError() }
        )));
    }
    let job_guard = OwnedHandle(job);

    let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
    info.BasicLimitInformation.LimitFlags =
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
    info.BasicLimitInformation.ActiveProcessLimit = 8;

    if policy.modes.enable_rlimits {
        if let Some(mem_bytes) = policy.max_address_space_bytes {
            info.BasicLimitInformation.LimitFlags |=
                JOB_OBJECT_LIMIT_JOB_MEMORY | JOB_OBJECT_LIMIT_PROCESS_MEMORY;
            info.ProcessMemoryLimit = mem_bytes as usize;
            info.JobMemoryLimit = mem_bytes as usize;
        }
    }

    if unsafe {
        SetInformationJobObject(
            job_guard.raw(),
            JobObjectExtendedLimitInformation,
            &info as *const _ as *const _,
            std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    } == 0
    {
        return Err(FsError::CapabilityUnsupported(format!(
            "SetInformationJobObject failed (win32 error {})",
            unsafe { GetLastError() }
        )));
    }

    Ok(job_guard)
}

fn check_program_policy(policy: &SandboxPolicy, program: &str) -> FsResult<()> {
    if program.contains('\0') {
        return Err(FsError::InvalidArgument("program contains NUL byte".into()));
    }
    if !policy.modes.allow_system_libs {
        let p = Path::new(program);
        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        let mut allowed = Vec::new();
        if let Some(ref root) = policy.mount_root {
            allowed.push(std::fs::canonicalize(root).unwrap_or_else(|_| root.clone()));
        }
        for r in &policy.allowed_ro_paths {
            allowed.push(std::fs::canonicalize(r).unwrap_or_else(|_| r.clone()));
        }
        for w in &policy.allowed_rw_paths {
            allowed.push(std::fs::canonicalize(w).unwrap_or_else(|_| w.clone()));
        }
        if !allowed.iter().any(|dir| canon.starts_with(dir)) {
            return Err(FsError::NamespaceEscape(format!(
                "program {:?} is outside SandboxPolicy allowed paths with allow_system_libs=false",
                program
            )));
        }
    }
    Ok(())
}

pub fn run_sandboxed(
    policy: &SandboxPolicy,
    program: &str,
    args: &[&str],
) -> FsResult<SandboxOutput> {
    if let Some(ref root) = policy.mount_root {
        if !root.is_dir() {
            return Err(FsError::NotADirectory);
        }
    }
    check_program_policy(policy, program)?;

    let job = create_confined_job(policy)?;
    let token = create_restricted_low_token()?;

    let (stdout_rd, stdout_wr) = create_inheritable_pipe()?;
    let (stderr_rd, stderr_wr) = create_inheritable_pipe()?;

    let mut cmdline = build_cmdline(program, args);
    let cwd_dir: Option<PathBuf> = policy
        .mount_root
        .clone()
        .or_else(|| policy.allowed_rw_paths.first().cloned())
        .or_else(|| policy.allowed_ro_paths.first().cloned());
    let cwd_wide = cwd_dir.as_ref().map(|p| to_wide_null(&p.to_string_lossy()));

    let mut si: STARTUPINFOW = unsafe { std::mem::zeroed() };
    si.cb = std::mem::size_of::<STARTUPINFOW>() as u32;
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdInput = INVALID_HANDLE_VALUE;
    si.hStdOutput = stdout_wr.raw();
    si.hStdError = stderr_wr.raw();

    let mut pi: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    let created = unsafe {
        CreateProcessAsUserW(
            token.raw(),
            std::ptr::null(),
            cmdline.as_mut_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            1,
            CREATE_SUSPENDED | DETACHED_PROCESS,
            std::ptr::null(),
            cwd_wide
                .as_ref()
                .map_or(std::ptr::null(), |w| w.as_ptr()),
            &si,
            &mut pi,
        )
    };
    if created == 0 {
        let err = unsafe { GetLastError() };
        return Err(FsError::Io(format!(
            "CreateProcessAsUserW({:?}) failed (win32 error {})",
            program, err
        )));
    }
    let proc_guard = OwnedHandle(pi.hProcess);
    let thread_guard = OwnedHandle(pi.hThread);

    if unsafe { AssignProcessToJobObject(job.raw(), proc_guard.raw()) } == 0 {
        let err = unsafe { GetLastError() };
        unsafe {
            TerminateProcess(proc_guard.raw(), 1);
        }
        return Err(FsError::CapabilityUnsupported(format!(
            "AssignProcessToJobObject failed (win32 error {})",
            err
        )));
    }

    // Drop parent's write ends so EOF triggers cleanly when child exits.
    drop(stdout_wr);
    drop(stderr_wr);

    if unsafe { ResumeThread(thread_guard.raw()) } == u32::MAX {
        let err = unsafe { GetLastError() };
        unsafe {
            TerminateProcess(proc_guard.raw(), 1);
        }
        return Err(FsError::Io(format!(
            "ResumeThread failed (win32 error {})",
            err
        )));
    }

    let mut stdout_file = unsafe { std::fs::File::from_raw_handle(stdout_rd.into_raw() as _) };
    let mut stderr_file = unsafe { std::fs::File::from_raw_handle(stderr_rd.into_raw() as _) };
    let out_reader = thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stdout_file.read_to_end(&mut buf);
        buf
    });
    let err_reader = thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stderr_file.read_to_end(&mut buf);
        buf
    });

    unsafe {
        WaitForSingleObject(proc_guard.raw(), INFINITE);
    }
    let mut exit_code: u32 = 1;
    unsafe {
        GetExitCodeProcess(proc_guard.raw(), &mut exit_code);
    }

    let stdout = out_reader.join().unwrap_or_default();
    let stderr = err_reader.join().unwrap_or_default();

    Ok(SandboxOutput {
        exit_code: exit_code as i32,
        stdout,
        stderr,
    })
}
