//! `KeyProvider` and `KmsProvider` implementations (`SEC-014`, `INV-025`):
//! - `PassphraseKeyProvider` (`Argon2id` passphrase slot provider)
//! - `OsKeychainProvider` (Windows Credential Manager, macOS Keychain, Linux Secret Service;
//!   honestly reports `FsError::CapabilityUnsupported` when headless or unavailable)
//! - `FileEnvelopeKmsProvider` & `KmsKeyProvider` (local JSON/hex keyring envelope KMS)

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use parking_lot::RwLock;
use rand::rngs::OsRng;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

use fs_core::{
    CipherSuite, FsError, FsResult, KdfParams, KeyProvider, KeySlotId, KeySlotKind, KeySlotMeta,
    KmsProvider, SharedKmsProvider,
};

use crate::aead::{
    AeadCipher, MasterKey, AAD_KMS_ENVELOPE, AEAD_TAG_LEN, XCHACHA20_NONCE_LEN,
};
use crate::slots::{derive_argon2id_kek, unwrap_with_key, wrap_with_key};

const HEADLESS_ENV_VAR: &str = "HOOPAFS_KEYCHAIN_HEADLESS";
const ENVELOPE_LEN: usize = XCHACHA20_NONCE_LEN + 32 + AEAD_TAG_LEN;

/// `KeyProvider` backed by a secret passphrase and `Argon2id` key derivation.
pub struct PassphraseKeyProvider {
    name: String,
    passphrase: Zeroizing<Vec<u8>>,
    kdf: KdfParams,
}

impl fmt::Debug for PassphraseKeyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PassphraseKeyProvider")
            .field("name", &self.name)
            .field("kdf", &self.kdf)
            .field("passphrase", &"[REDACTED]")
            .finish()
    }
}

impl PassphraseKeyProvider {
    /// Create a provider using default production `Argon2id` parameters (`m=64MiB, t=3, p=4`).
    pub fn new(passphrase: impl AsRef<[u8]>) -> Self {
        Self::with_kdf(passphrase, KdfParams::default())
    }

    /// Create a provider with explicit `KdfParams` (e.g. `KdfParams::fast_for_tests()` in unit tests).
    pub fn with_kdf(passphrase: impl AsRef<[u8]>, kdf: KdfParams) -> Self {
        Self {
            name: "argon2id-passphrase".to_string(),
            passphrase: Zeroizing::new(passphrase.as_ref().to_vec()),
            kdf,
        }
    }

    pub fn kdf(&self) -> KdfParams {
        self.kdf
    }
}

impl KeyProvider for PassphraseKeyProvider {
    fn kind(&self) -> KeySlotKind {
        KeySlotKind::Argon2idPassphrase
    }

    fn provider_name(&self) -> &str {
        &self.name
    }

    fn is_available(&self) -> bool {
        true
    }

    fn unwrap_slot(&self, slot: &KeySlotMeta) -> FsResult<[u8; 32]> {
        if slot.kind != KeySlotKind::Argon2idPassphrase {
            return Err(FsError::InvalidArgument(format!(
                "PassphraseKeyProvider cannot unwrap {:?} slot",
                slot.kind
            )));
        }
        if slot.revoked {
            return Err(FsError::PermissionDenied(format!(
                "key slot {} is revoked",
                slot.slot_id
            )));
        }
        let kek = derive_argon2id_kek(&self.passphrase, &slot.salt, slot.kdf)?;
        let master = unwrap_with_key(&kek, slot)?;
        Ok(*master.as_bytes())
    }

    fn wrap_master_key(
        &self,
        slot_id: KeySlotId,
        label: &str,
        key_epoch: u64,
        master_key: &[u8; 32],
        now_ns: u64,
    ) -> FsResult<KeySlotMeta> {
        let mut salt = [0u8; 32];
        OsRng.fill_bytes(&mut salt);
        let kek = derive_argon2id_kek(&self.passphrase, &salt, self.kdf)?;
        let mk = MasterKey::from_bytes(*master_key);
        wrap_with_key(
            &kek,
            slot_id,
            KeySlotKind::Argon2idPassphrase,
            label,
            key_epoch,
            salt,
            self.kdf,
            None,
            &mk,
            now_ns,
        )
    }
}

/// Native OS Keychain `KeyProvider` (Windows Credential Manager, macOS Keychain, Linux Secret Service).
///
/// Fails closed with `FsError::CapabilityUnsupported` (`INV-025`) when `HOOPAFS_KEYCHAIN_HEADLESS=1`
/// or when the OS credential service is unavailable.
#[derive(Debug, Clone)]
pub struct OsKeychainProvider {
    service_prefix: String,
    forced_headless: bool,
}

impl Default for OsKeychainProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl OsKeychainProvider {
    /// Construct a provider using the default `"HoopaFS"` target prefix.
    pub fn new() -> Self {
        Self {
            service_prefix: "HoopaFS".to_string(),
            forced_headless: false,
        }
    }

    /// Construct a provider with a custom service prefix (useful for isolated tests).
    pub fn with_prefix(service_prefix: impl Into<String>) -> Self {
        Self {
            service_prefix: service_prefix.into(),
            forced_headless: false,
        }
    }

    /// Construct an explicitly headless provider that always fails closed with `CapabilityUnsupported`.
    pub fn headless() -> Self {
        Self {
            service_prefix: "HoopaFS".to_string(),
            forced_headless: true,
        }
    }

    pub fn target_name(&self, label: &str) -> String {
        format!("{}:{}", self.service_prefix, label)
    }

    fn env_headless() -> bool {
        match std::env::var(HEADLESS_ENV_VAR) {
            Ok(v) => matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"),
            Err(_) => false,
        }
    }

    fn ensure_available(&self) -> FsResult<()> {
        if self.forced_headless || Self::env_headless() {
            return Err(FsError::CapabilityUnsupported(
                "OS keychain disabled in headless mode (HOOPAFS_KEYCHAIN_HEADLESS)".into(),
            ));
        }
        platform_keychain::probe_available()
    }

    /// Store a 32-byte key wrapping secret in the OS keychain under `target`.
    pub fn store_secret(&self, target: &str, secret: &[u8; 32]) -> FsResult<()> {
        self.ensure_available()?;
        platform_keychain::store_secret(target, secret)
    }

    /// Fetch a 32-byte key wrapping secret from the OS keychain for `target`.
    pub fn load_secret(&self, target: &str) -> FsResult<Zeroizing<[u8; 32]>> {
        self.ensure_available()?;
        platform_keychain::load_secret(target)
    }

    /// Delete a stored secret from the OS keychain for `target`.
    pub fn delete_secret(&self, target: &str) -> FsResult<()> {
        self.ensure_available()?;
        platform_keychain::delete_secret(target)
    }
}

impl KeyProvider for OsKeychainProvider {
    fn kind(&self) -> KeySlotKind {
        KeySlotKind::OsKeychain
    }

    fn provider_name(&self) -> &str {
        "os-keychain"
    }

    fn is_available(&self) -> bool {
        self.ensure_available().is_ok()
    }

    fn unwrap_slot(&self, slot: &KeySlotMeta) -> FsResult<[u8; 32]> {
        self.ensure_available()?;
        if slot.kind != KeySlotKind::OsKeychain {
            return Err(FsError::InvalidArgument(format!(
                "OsKeychainProvider cannot unwrap {:?} slot",
                slot.kind
            )));
        }
        if slot.revoked {
            return Err(FsError::PermissionDenied(format!(
                "key slot {} is revoked",
                slot.slot_id
            )));
        }
        let target = slot
            .key_id
            .clone()
            .unwrap_or_else(|| self.target_name(&slot.label));
        let kek = self.load_secret(&target)?;
        let master = unwrap_with_key(&kek, slot)?;
        Ok(*master.as_bytes())
    }

    fn wrap_master_key(
        &self,
        slot_id: KeySlotId,
        label: &str,
        key_epoch: u64,
        master_key: &[u8; 32],
        now_ns: u64,
    ) -> FsResult<KeySlotMeta> {
        self.ensure_available()?;
        let target = self.target_name(label);
        let mut kek = Zeroizing::new([0u8; 32]);
        OsRng.fill_bytes(&mut *kek);
        self.store_secret(&target, &kek)?;

        let mut salt = [0u8; 32];
        OsRng.fill_bytes(&mut salt);
        let mk = MasterKey::from_bytes(*master_key);
        wrap_with_key(
            &kek,
            slot_id,
            KeySlotKind::OsKeychain,
            label,
            key_epoch,
            salt,
            KdfParams::default(),
            Some(target),
            &mk,
            now_ns,
        )
    }
}

#[cfg(target_os = "windows")]
mod platform_keychain {
    use super::*;
    use core::ffi::c_void;
    use windows_sys::Win32::Foundation::GetLastError;
    use windows_sys::Win32::Security::Credentials::{
        CredDeleteW, CredFree, CredReadW, CredWriteW, CREDENTIALW, CRED_PERSIST_LOCAL_MACHINE,
        CRED_TYPE_GENERIC,
    };

    const ERROR_NOT_FOUND: u32 = 1168;
    const ERROR_NO_SUCH_LOGON_SESSION: u32 = 1312;
    const ERROR_NO_TOKEN: u32 = 1008;
    const RPC_S_SERVER_UNAVAILABLE: u32 = 1722;

    fn to_wide_nul(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    struct CredGuard(*mut CREDENTIALW);
    impl Drop for CredGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    CredFree(self.0 as *const c_void);
                }
            }
        }
    }

    fn map_win32_error(op: &str, code: u32) -> FsError {
        match code {
            ERROR_NOT_FOUND => FsError::KeyLocked(format!("{op}: credential not found")),
            ERROR_NO_SUCH_LOGON_SESSION | ERROR_NO_TOKEN | RPC_S_SERVER_UNAVAILABLE => {
                FsError::CapabilityUnsupported(format!(
                    "Windows Credential Manager unavailable in current session (win32 error {code})"
                ))
            }
            _ => FsError::Io(format!("Windows Credential Manager {op} failed (win32 error {code})")),
        }
    }

    pub fn probe_available() -> FsResult<()> {
        let probe_target = to_wide_nul("HoopaFS:__capability_probe__");
        let mut cred_ptr: *mut CREDENTIALW = std::ptr::null_mut();
        let ok = unsafe { CredReadW(probe_target.as_ptr(), CRED_TYPE_GENERIC, 0, &mut cred_ptr) };
        if ok != 0 {
            let _guard = CredGuard(cred_ptr);
            return Ok(());
        }
        let err = unsafe { GetLastError() };
        if err == ERROR_NOT_FOUND {
            Ok(())
        } else {
            Err(map_win32_error("probe", err))
        }
    }

    pub fn store_secret(target: &str, secret: &[u8; 32]) -> FsResult<()> {
        let mut target_w = to_wide_nul(target);
        let mut user_w = to_wide_nul("hoopafs");
        let cred = CREDENTIALW {
            Flags: 0,
            Type: CRED_TYPE_GENERIC,
            TargetName: target_w.as_mut_ptr(),
            Comment: std::ptr::null_mut(),
            LastWritten: unsafe { std::mem::zeroed() },
            CredentialBlobSize: secret.len() as u32,
            CredentialBlob: secret.as_ptr() as *mut u8,
            Persist: CRED_PERSIST_LOCAL_MACHINE,
            AttributeCount: 0,
            Attributes: std::ptr::null_mut(),
            TargetAlias: std::ptr::null_mut(),
            UserName: user_w.as_mut_ptr(),
        };
        let ok = unsafe { CredWriteW(&cred as *const CREDENTIALW, 0) };
        if ok == 0 {
            let err = unsafe { GetLastError() };
            return Err(map_win32_error("CredWriteW", err));
        }
        Ok(())
    }

    pub fn load_secret(target: &str) -> FsResult<Zeroizing<[u8; 32]>> {
        let target_w = to_wide_nul(target);
        let mut cred_ptr: *mut CREDENTIALW = std::ptr::null_mut();
        let ok = unsafe { CredReadW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0, &mut cred_ptr) };
        if ok == 0 {
            let err = unsafe { GetLastError() };
            return Err(map_win32_error("CredReadW", err));
        }
        let _guard = CredGuard(cred_ptr);
        let cred = unsafe { &*cred_ptr };
        if cred.CredentialBlob.is_null() || cred.CredentialBlobSize as usize != 32 {
            return Err(FsError::CorruptionDetected(format!(
                "keychain credential '{}' has invalid length {} (expected 32)",
                target, cred.CredentialBlobSize
            )));
        }
        let slice = unsafe {
            std::slice::from_raw_parts(cred.CredentialBlob, cred.CredentialBlobSize as usize)
        };
        let mut out = Zeroizing::new([0u8; 32]);
        out.copy_from_slice(slice);
        Ok(out)
    }

    pub fn delete_secret(target: &str) -> FsResult<()> {
        let target_w = to_wide_nul(target);
        let ok = unsafe { CredDeleteW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0) };
        if ok == 0 {
            let err = unsafe { GetLastError() };
            return Err(map_win32_error("CredDeleteW", err));
        }
        Ok(())
    }
}

#[cfg(target_os = "macos")]
mod platform_keychain {
    use super::*;
    use std::process::Command;

    pub fn probe_available() -> FsResult<()> {
        let out = Command::new("security").arg("list-keychains").output();
        match out {
            Ok(o) if o.status.success() => Ok(()),
            _ => Err(FsError::CapabilityUnsupported(
                "macOS Keychain `security` CLI unavailable".into(),
            )),
        }
    }

    pub fn store_secret(target: &str, secret: &[u8; 32]) -> FsResult<()> {
        let hex = Zeroizing::new(hex_encode(secret));
        let out = Command::new("security")
            .args([
                "add-generic-password",
                "-U",
                "-a",
                "hoopafs",
                "-s",
                target,
                "-w",
                hex.as_str(),
            ])
            .output()
            .map_err(|e| FsError::CapabilityUnsupported(format!("security CLI failed: {e}")))?;
        if !out.status.success() {
            return Err(FsError::Io(format!(
                "macOS Keychain add-generic-password failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(())
    }

    pub fn load_secret(target: &str) -> FsResult<Zeroizing<[u8; 32]>> {
        let out = Command::new("security")
            .args(["find-generic-password", "-a", "hoopafs", "-s", target, "-w"])
            .output()
            .map_err(|e| FsError::CapabilityUnsupported(format!("security CLI failed: {e}")))?;
        if !out.status.success() {
            return Err(FsError::KeyLocked(format!(
                "macOS Keychain entry '{}' unavailable: {}",
                target,
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        let raw = Zeroizing::new(String::from_utf8_lossy(&out.stdout).trim().to_string());
        hex_decode_32(raw.as_str())
    }

    pub fn delete_secret(target: &str) -> FsResult<()> {
        let out = Command::new("security")
            .args(["delete-generic-password", "-a", "hoopafs", "-s", target])
            .output()
            .map_err(|e| FsError::CapabilityUnsupported(format!("security CLI failed: {e}")))?;
        if !out.status.success() {
            return Err(FsError::KeyLocked(format!(
                "macOS Keychain delete-generic-password failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
mod platform_keychain {
    use super::*;
    use std::process::{Command, Stdio};

    pub fn probe_available() -> FsResult<()> {
        if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_none() {
            return Err(FsError::CapabilityUnsupported(
                "Linux Secret Service unavailable: DBUS_SESSION_BUS_ADDRESS is not set".into(),
            ));
        }
        match Command::new("secret-tool")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
        {
            Ok(status) if status.success() => Ok(()),
            _ => Err(FsError::CapabilityUnsupported(
                "Linux Secret Service unavailable: `secret-tool` not found or inoperable".into(),
            )),
        }
    }

    pub fn store_secret(target: &str, secret: &[u8; 32]) -> FsResult<()> {
        let hex = Zeroizing::new(hex_encode(secret));
        let mut child = Command::new("secret-tool")
            .args([
                "store",
                "--label",
                target,
                "service",
                "hoopafs",
                "target",
                target,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| FsError::CapabilityUnsupported(format!("secret-tool spawn failed: {e}")))?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(hex.as_bytes())
                .map_err(|e| FsError::Io(format!("secret-tool stdin write failed: {e}")))?;
        }
        let out = child
            .wait_with_output()
            .map_err(|e| FsError::Io(format!("secret-tool wait failed: {e}")))?;
        if !out.status.success() {
            return Err(FsError::Io(format!(
                "secret-tool store failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(())
    }

    pub fn load_secret(target: &str) -> FsResult<Zeroizing<[u8; 32]>> {
        let out = Command::new("secret-tool")
            .args(["lookup", "service", "hoopafs", "target", target])
            .output()
            .map_err(|e| FsError::CapabilityUnsupported(format!("secret-tool lookup failed: {e}")))?;
        if !out.status.success() {
            return Err(FsError::KeyLocked(format!(
                "secret-tool lookup failed for '{}': {}",
                target,
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        let raw = Zeroizing::new(String::from_utf8_lossy(&out.stdout).trim().to_string());
        hex_decode_32(raw.as_str())
    }

    pub fn delete_secret(target: &str) -> FsResult<()> {
        let out = Command::new("secret-tool")
            .args(["clear", "service", "hoopafs", "target", target])
            .output()
            .map_err(|e| FsError::CapabilityUnsupported(format!("secret-tool clear failed: {e}")))?;
        if !out.status.success() {
            return Err(FsError::Io(format!(
                "secret-tool clear failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(())
    }
}

#[cfg(not(any(target_os = "windows", target_os = "macos", target_os = "linux")))]
mod platform_keychain {
    use super::*;

    pub fn probe_available() -> FsResult<()> {
        Err(FsError::CapabilityUnsupported(
            "OS keychain integration is unsupported on this platform".into(),
        ))
    }

    pub fn store_secret(_target: &str, _secret: &[u8; 32]) -> FsResult<()> {
        probe_available()
    }

    pub fn load_secret(_target: &str) -> FsResult<Zeroizing<[u8; 32]>> {
        probe_available()?;
        unreachable!()
    }

    pub fn delete_secret(_target: &str) -> FsResult<()> {
        probe_available()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KeyringFile {
    version: u32,
    keys: BTreeMap<String, String>,
}

/// Local JSON/hex keyring `KmsProvider` performing envelope wrapping/unwrapping
/// with `XChaCha20-Poly1305` bound to `key_id` as AEAD associated data.
pub struct FileEnvelopeKmsProvider {
    name: String,
    path: Option<PathBuf>,
    keys: RwLock<BTreeMap<String, Zeroizing<[u8; 32]>>>,
}

impl fmt::Debug for FileEnvelopeKmsProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileEnvelopeKmsProvider")
            .field("name", &self.name)
            .field("path", &self.path)
            .field("key_count", &self.keys.read().len())
            .finish()
    }
}

impl FileEnvelopeKmsProvider {
    /// Create an ephemeral in-memory envelope KMS provider for deterministic tests.
    pub fn in_memory() -> Self {
        Self {
            name: "file-envelope-kms".to_string(),
            path: None,
            keys: RwLock::new(BTreeMap::new()),
        }
    }

    /// Open or initialize a persistent JSON/hex keyring file on disk.
    pub fn open(path: impl AsRef<Path>) -> FsResult<Self> {
        let path = path.as_ref().to_path_buf();
        let mut loaded = BTreeMap::new();
        if path.exists() {
            let content = fs::read_to_string(&path)
                .map_err(|e| FsError::Io(format!("failed to read KMS keyring {}: {e}", path.display())))?;
            if !content.trim().is_empty() {
                let parsed: KeyringFile = serde_json::from_str(&content).map_err(|e| {
                    FsError::CorruptionDetected(format!("corrupted KMS keyring JSON: {e}"))
                })?;
                if parsed.version != 1 {
                    return Err(FsError::IncompatibleFormat(format!(
                        "unsupported KMS keyring version {}",
                        parsed.version
                    )));
                }
                for (id, hex_val) in parsed.keys {
                    let key = hex_decode_32(&hex_val)?;
                    loaded.insert(id, key);
                }
            }
        }
        Ok(Self {
            name: "file-envelope-kms".to_string(),
            path: Some(path),
            keys: RwLock::new(loaded),
        })
    }

    /// Generate and persist a new random 256-bit KEK under `key_id`.
    pub fn create_key(&self, key_id: impl Into<String>) -> FsResult<()> {
        let key_id = key_id.into();
        let mut kek = Zeroizing::new([0u8; 32]);
        OsRng.fill_bytes(&mut *kek);
        let mut guard = self.keys.write();
        if guard.contains_key(&key_id) {
            return Err(FsError::AlreadyExists);
        }
        guard.insert(key_id, kek);
        self.persist_locked(&guard)
    }

    /// Ensure `key_id` exists in the keyring, creating a random KEK if absent.
    pub fn get_or_create_key(&self, key_id: impl Into<String>) -> FsResult<()> {
        let key_id = key_id.into();
        let mut guard = self.keys.write();
        if guard.contains_key(&key_id) {
            return Ok(());
        }
        let mut kek = Zeroizing::new([0u8; 32]);
        OsRng.fill_bytes(&mut *kek);
        guard.insert(key_id, kek);
        self.persist_locked(&guard)
    }

    /// Insert or replace an explicit 256-bit KEK under `key_id`.
    pub fn insert_key(&self, key_id: impl Into<String>, kek: [u8; 32]) -> FsResult<()> {
        let mut guard = self.keys.write();
        guard.insert(key_id.into(), Zeroizing::new(kek));
        self.persist_locked(&guard)
    }

    /// Remove `key_id` from the keyring so future unwraps fail closed.
    pub fn revoke_key(&self, key_id: &str) -> FsResult<()> {
        let mut guard = self.keys.write();
        if guard.remove(key_id).is_none() {
            return Err(FsError::NotFound);
        }
        self.persist_locked(&guard)
    }

    pub fn has_key(&self, key_id: &str) -> bool {
        self.keys.read().contains_key(key_id)
    }

    fn persist_locked(&self, map: &BTreeMap<String, Zeroizing<[u8; 32]>>) -> FsResult<()> {
        let Some(ref path) = self.path else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)
                    .map_err(|e| FsError::Io(format!("create_dir_all failed: {e}")))?;
            }
        }
        let mut encoded = BTreeMap::new();
        for (id, kek) in map {
            encoded.insert(id.clone(), hex_encode(&**kek));
        }
        let file_obj = KeyringFile {
            version: 1,
            keys: encoded,
        };
        let json = Zeroizing::new(
            serde_json::to_string_pretty(&file_obj)
                .map_err(|e| FsError::Io(format!("serialize KMS keyring failed: {e}")))?,
        );
        let tmp_path = path.with_extension("json.tmp");
        {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)
                .map_err(|e| FsError::Io(format!("open temp KMS keyring failed: {e}")))?;
            f.write_all(json.as_bytes())
                .map_err(|e| FsError::Io(format!("write KMS keyring failed: {e}")))?;
            f.sync_all()
                .map_err(|e| FsError::Io(format!("sync KMS keyring failed: {e}")))?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
        }
        fs::rename(&tmp_path, path)
            .map_err(|e| FsError::Io(format!("rename KMS keyring failed: {e}")))?;
        Ok(())
    }

    fn envelope_aad(key_id: &str) -> Vec<u8> {
        let mut aad = Vec::with_capacity(AAD_KMS_ENVELOPE.len() + 1 + key_id.len());
        aad.extend_from_slice(AAD_KMS_ENVELOPE);
        aad.push(b':');
        aad.extend_from_slice(key_id.as_bytes());
        aad
    }
}

impl KmsProvider for FileEnvelopeKmsProvider {
    fn kms_name(&self) -> &str {
        &self.name
    }

    fn wrap_dek(&self, key_id: &str, plaintext_dek: &[u8; 32]) -> FsResult<Vec<u8>> {
        let guard = self.keys.read();
        let kek = guard.get(key_id).ok_or_else(|| {
            FsError::KeyLocked(format!("KMS key '{}' not found or revoked", key_id))
        })?;
        let mut nonce = [0u8; XCHACHA20_NONCE_LEN];
        OsRng.fill_bytes(&mut nonce);
        let aad = Self::envelope_aad(key_id);
        let cipher = AeadCipher::new(CipherSuite::XChaCha20Poly1305);
        let ct = cipher.seal_raw(kek, &nonce, &aad, plaintext_dek)?;

        let mut out = Vec::with_capacity(ENVELOPE_LEN);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ct);
        Ok(out)
    }

    fn unwrap_dek(&self, key_id: &str, wrapped_dek: &[u8]) -> FsResult<[u8; 32]> {
        let guard = self.keys.read();
        let kek = guard.get(key_id).ok_or_else(|| {
            FsError::KeyLocked(format!("KMS key '{}' not found or revoked", key_id))
        })?;
        if wrapped_dek.len() != ENVELOPE_LEN {
            return Err(FsError::CorruptionDetected(format!(
                "KMS wrapped DEK has invalid length {} (expected {})",
                wrapped_dek.len(),
                ENVELOPE_LEN
            )));
        }
        let (nonce, ct) = wrapped_dek.split_at(XCHACHA20_NONCE_LEN);
        let aad = Self::envelope_aad(key_id);
        let cipher = AeadCipher::new(CipherSuite::XChaCha20Poly1305);
        let mut pt = Zeroizing::new(cipher.open_raw(kek, nonce, &aad, ct)?);
        let arr: [u8; 32] = pt.as_slice().try_into().map_err(|_| {
            FsError::CorruptionDetected("unwrapped DEK length mismatch".into())
        })?;
        pt.zeroize();
        Ok(arr)
    }
}

/// Adapts any `fs_core::SharedKmsProvider` into a `fs_core::KeyProvider` (`KeySlotKind::KmsEnvelope`).
#[derive(Clone)]
pub struct KmsKeyProvider {
    kms: SharedKmsProvider,
    key_id: String,
}

impl fmt::Debug for KmsKeyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KmsKeyProvider")
            .field("kms_name", &self.kms.kms_name())
            .field("key_id", &self.key_id)
            .finish()
    }
}

impl KmsKeyProvider {
    pub fn new(kms: SharedKmsProvider, key_id: impl Into<String>) -> Self {
        Self {
            kms,
            key_id: key_id.into(),
        }
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }
}

impl KeyProvider for KmsKeyProvider {
    fn kind(&self) -> KeySlotKind {
        KeySlotKind::KmsEnvelope
    }

    fn provider_name(&self) -> &str {
        self.kms.kms_name()
    }

    fn is_available(&self) -> bool {
        true
    }

    fn unwrap_slot(&self, slot: &KeySlotMeta) -> FsResult<[u8; 32]> {
        if slot.kind != KeySlotKind::KmsEnvelope {
            return Err(FsError::InvalidArgument(format!(
                "KmsKeyProvider cannot unwrap {:?} slot",
                slot.kind
            )));
        }
        if slot.revoked {
            return Err(FsError::PermissionDenied(format!(
                "key slot {} is revoked",
                slot.slot_id
            )));
        }
        let target_key_id = slot.key_id.as_deref().unwrap_or(&self.key_id);
        if target_key_id != self.key_id {
            return Err(FsError::KeyLocked(format!(
                "slot {} expects KMS key_id '{}', provider holds '{}'",
                slot.slot_id, target_key_id, self.key_id
            )));
        }
        self.kms.unwrap_dek(target_key_id, &slot.wrapped_key)
    }

    fn wrap_master_key(
        &self,
        slot_id: KeySlotId,
        label: &str,
        key_epoch: u64,
        master_key: &[u8; 32],
        now_ns: u64,
    ) -> FsResult<KeySlotMeta> {
        let wrapped_key = self.kms.wrap_dek(&self.key_id, master_key)?;
        Ok(KeySlotMeta {
            slot_id,
            kind: KeySlotKind::KmsEnvelope,
            label: label.to_string(),
            key_epoch,
            salt: [0u8; 32],
            kdf: KdfParams::default(),
            wrapped_key,
            wrap_nonce: Vec::new(),
            key_id: Some(self.key_id.clone()),
            revoked: false,
            created_ns: now_ns,
        })
    }
}

pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn hex_decode_32(hex: &str) -> FsResult<Zeroizing<[u8; 32]>> {
    let trimmed = hex.trim();
    if trimmed.len() != 64 {
        return Err(FsError::CorruptionDetected(format!(
            "expected 64 hex chars for 32-byte key, got {}",
            trimmed.len()
        )));
    }
    let mut out = Zeroizing::new([0u8; 32]);
    let bytes = trimmed.as_bytes();
    for i in 0..32 {
        let hi = decode_nibble(bytes[i * 2])?;
        let lo = decode_nibble(bytes[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

fn decode_nibble(b: u8) -> FsResult<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(FsError::CorruptionDetected(format!(
            "invalid hex byte 0x{b:02x}"
        ))),
    }
}
