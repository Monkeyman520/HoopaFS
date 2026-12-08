use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, EncryptionPolicy, EncryptionScope, FsError, FsResult,
    KeySlotId, PoolId, SharedAuditSink, SharedKeyProvider,
};
use fs_crypto::{KeySlotTable, MasterKey, NonceAuditRecorder};

pub mod dual_region;
pub mod redb_single;

pub use dual_region::DualRegionContainer;
pub use redb_single::RedbSingleFileStore;

pub(crate) const FEATURE_LIVE_FULL_ENCRYPTION: u64 = 1 << 0;

/// Cryptographic configuration for encrypted Live Image engines (`SEC-013`, `INV-017`).
#[derive(Clone, Default)]
pub struct LiveImageCryptoConfig {
    pub policy: EncryptionPolicy,
    pub key_providers: Vec<SharedKeyProvider>,
    pub audit: Option<SharedAuditSink>,
    pub nonce_recorder: Option<Arc<dyn NonceAuditRecorder>>,
}

impl std::fmt::Debug for LiveImageCryptoConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveImageCryptoConfig")
            .field("policy", &self.policy)
            .field("key_provider_count", &self.key_providers.len())
            .field("has_audit", &self.audit.is_some())
            .field("has_nonce_recorder", &self.nonce_recorder.is_some())
            .finish()
    }
}

pub(crate) fn now_unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

pub(crate) fn emit_audit(
    audit: Option<&SharedAuditSink>,
    action: AuditAction,
    outcome: AuditOutcome,
    pool_id: Option<PoolId>,
    detail: impl Into<String>,
) {
    if let Some(sink) = audit {
        let mut ev = AuditEvent::new(action, outcome, "fs-storage", detail, now_unix_ns());
        ev.pool_id = pool_id;
        let _ = sink.record(ev);
    }
}

pub(crate) fn validate_live_crypto_policy(cfg: &LiveImageCryptoConfig) -> FsResult<()> {
    match cfg.policy.scope {
        EncryptionScope::None | EncryptionScope::FullEncryption => Ok(()),
        EncryptionScope::DataOnly => Err(FsError::CapabilityUnsupported(
            "LiveImage engines support None or FullEncryption, not DataOnly".into(),
        )),
    }
}

pub(crate) fn create_initial_key_material(
    cfg: &LiveImageCryptoConfig,
    pool_id: PoolId,
    initial_epoch: u64,
) -> FsResult<(MasterKey, KeySlotTable)> {
    if cfg.key_providers.is_empty() {
        emit_audit(
            cfg.audit.as_ref(),
            AuditAction::KeyUnlock,
            AuditOutcome::Denied,
            Some(pool_id),
            "cannot create encrypted live image without key providers",
        );
        return Err(FsError::KeyLocked(
            "encrypted live image requires at least one KeyProvider".into(),
        ));
    }

    let master_key = MasterKey::random();
    let mut table = KeySlotTable::new();
    let now = now_unix_ns();
    for (idx, provider) in cfg.key_providers.iter().enumerate() {
        if !provider.is_available() {
            let err = FsError::CapabilityUnsupported(format!(
                "key provider '{}' is unavailable in the current environment",
                provider.provider_name()
            ));
            emit_audit(
                cfg.audit.as_ref(),
                AuditAction::KeyUnlock,
                AuditOutcome::Denied,
                Some(pool_id),
                err.to_string(),
            );
            return Err(err);
        }
        let label = format!("slot-{}", idx + 1);
        if let Err(err) = table.add_slot(provider.as_ref(), label, initial_epoch, &master_key, now)
        {
            emit_audit(
                cfg.audit.as_ref(),
                AuditAction::KeyUnlock,
                AuditOutcome::Failed,
                Some(pool_id),
                format!("failed to wrap initial key slot: {err}"),
            );
            return Err(err);
        }
    }
    Ok((master_key, table))
}

pub(crate) fn unlock_key_material(
    cfg: &LiveImageCryptoConfig,
    pool_id: Option<PoolId>,
    table: &KeySlotTable,
) -> FsResult<(KeySlotId, MasterKey)> {
    match table.unlock_any(&cfg.key_providers) {
        Ok((slot_id, mk)) => {
            emit_audit(
                cfg.audit.as_ref(),
                AuditAction::KeyUnlock,
                AuditOutcome::Success,
                pool_id,
                format!("unlocked key slot {slot_id}"),
            );
            Ok((slot_id, mk))
        }
        Err(err) => {
            let outcome = match &err {
                FsError::PermissionDenied(_)
                | FsError::DecryptionFailed(_)
                | FsError::KeyLocked(_)
                | FsError::CapabilityUnsupported(_) => AuditOutcome::Denied,
                _ => AuditOutcome::Failed,
            };
            emit_audit(
                cfg.audit.as_ref(),
                AuditAction::KeyUnlock,
                outcome,
                pool_id,
                format!("key unlock failed: {err}"),
            );
            Err(err)
        }
    }
}
