use std::collections::HashSet;
use std::fs;
use std::sync::Arc;

use parking_lot::Mutex;
use tempfile::TempDir;

use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, AuditSink, CipherSuite, FsError, KdfParams,
    KeyProvider, KeySlotKind, KmsProvider, SharedAuditSink, SharedKeyProvider, SharedKmsProvider,
};
use fs_crypto::{
    build_aad, derive_epoch_subkey, AeadCipher, CompositeAuditSink, EpochNonceAllocator,
    FileEnvelopeKmsProvider, InMemoryNonceAuditRecorder, JsonlAuditSink, KeySlotTable,
    KmsKeyProvider, MasterKey, MemoryAuditSink, NonceAuditRecorder, OsKeychainProvider,
    PassphraseKeyProvider, AAD_PFS_BLOCK, AES256_GCM_NONCE_LEN, XCHACHA20_NONCE_LEN,
};

static ENV_MUTEX: Mutex<()> = Mutex::new(());

struct EnvVarRestore {
    key: &'static str,
    prev: Option<String>,
}

impl Drop for EnvVarRestore {
    fn drop(&mut self) {
        match &self.prev {
            Some(v) => std::env::set_var(self.key, v),
            None => std::env::remove_var(self.key),
        }
    }
}

#[test]
fn aead_roundtrip_and_tamper_rejection_both_suites() {
    let key = MasterKey::random();
    let wrong_key = MasterKey::random();
    let aad = build_aad(AAD_PFS_BLOCK, b"block-42");
    let wrong_aad = build_aad(AAD_PFS_BLOCK, b"block-43");
    let plaintext = b"hoopafs stage 5a encrypted payload block";

    for suite in [CipherSuite::XChaCha20Poly1305, CipherSuite::Aes256Gcm] {
        let cipher = AeadCipher::new(suite);
        let mut alloc = EpochNonceAllocator::new(suite, 1).unwrap();
        let nonce = alloc.next_nonce(AAD_PFS_BLOCK, 42).unwrap();
        assert_eq!(nonce.len(), cipher.nonce_len());

        let ct = cipher.seal(&key, &nonce, &aad, plaintext).unwrap();
        assert_ne!(ct, plaintext);
        assert_eq!(ct.len(), plaintext.len() + cipher.tag_len());

        let pt = cipher.open(&key, &nonce, &aad, &ct).unwrap();
        assert_eq!(pt, plaintext);

        // Empty plaintext roundtrip
        let empty_nonce = alloc.next_nonce(AAD_PFS_BLOCK, 43).unwrap();
        let empty_ct = cipher.seal(&key, &empty_nonce, &aad, b"").unwrap();
        assert_eq!(cipher.open(&key, &empty_nonce, &aad, &empty_ct).unwrap(), b"");

        // 1-byte ciphertext/tag tamper must fail closed with DecryptionFailed
        let mut tampered_ct = ct.clone();
        tampered_ct[0] ^= 0x01;
        assert!(matches!(
            cipher.open(&key, &nonce, &aad, &tampered_ct),
            Err(FsError::DecryptionFailed(_))
        ));

        let mut tampered_tag = ct.clone();
        let last = tampered_tag.len() - 1;
        tampered_tag[last] ^= 0x80;
        assert!(matches!(
            cipher.open(&key, &nonce, &aad, &tampered_tag),
            Err(FsError::DecryptionFailed(_))
        ));

        // Wrong AAD, wrong key, truncated ciphertext, bad nonce length
        assert!(matches!(
            cipher.open(&key, &nonce, &wrong_aad, &ct),
            Err(FsError::DecryptionFailed(_))
        ));
        assert!(matches!(
            cipher.open(&wrong_key, &nonce, &aad, &ct),
            Err(FsError::DecryptionFailed(_))
        ));
        assert!(matches!(
            cipher.open(&key, &nonce, &aad, &ct[..8]),
            Err(FsError::DecryptionFailed(_))
        ));
        let bad_nonce = vec![0u8; cipher.nonce_len() - 1];
        assert!(matches!(
            cipher.seal(&key, &bad_nonce, &aad, plaintext),
            Err(FsError::InvalidArgument(_))
        ));
    }
}

#[test]
fn master_key_helpers_and_epoch_subkey_separation() {
    let raw = [0x5Au8; 32];
    let mk = MasterKey::from_bytes(raw);
    assert_eq!(mk.as_bytes(), &raw);
    assert_eq!(MasterKey::from_slice(&raw).unwrap(), mk);
    assert!(matches!(
        MasterKey::from_slice(&[0u8; 31]),
        Err(FsError::InvalidArgument(_))
    ));
    assert!(format!("{mk:?}").contains("REDACTED"));

    let sub_a_0 = derive_epoch_subkey(&mk, b"live-page", 0);
    let sub_a_1 = derive_epoch_subkey(&mk, b"live-page", 1);
    let sub_b_0 = derive_epoch_subkey(&mk, b"live-record", 0);
    assert_ne!(sub_a_0, mk);
    assert_ne!(sub_a_0, sub_a_1);
    assert_ne!(sub_a_0, sub_b_0);
}

#[test]
fn epoch_nonce_allocator_zero_duplicates_and_exhaustion() {
    for (suite, expected_len) in [
        (CipherSuite::XChaCha20Poly1305, XCHACHA20_NONCE_LEN),
        (CipherSuite::Aes256Gcm, AES256_GCM_NONCE_LEN),
    ] {
        let recorder = Arc::new(InMemoryNonceAuditRecorder::new());
        let mut alloc = EpochNonceAllocator::new(suite, 0)
            .unwrap()
            .with_max_seq(2)
            .unwrap()
            .with_recorder(recorder.clone());

        let mut seen = HashSet::new();
        for epoch in 0..4 {
            assert_eq!(alloc.key_epoch(), epoch);
            for obj_id in 10..13 {
                let nonce = alloc.next_nonce(b"data", obj_id).unwrap();
                assert_eq!(nonce.len(), expected_len);
                assert!(seen.insert(nonce), "duplicate nonce generated at epoch {epoch}");
            }
            assert!(alloc.is_exhausted());
            assert!(matches!(
                alloc.next_nonce(b"data", 99),
                Err(FsError::KeyLocked(_))
            ));
            alloc.bump_epoch().unwrap();
        }
        assert_eq!(recorder.recorded_count(), 12);

        // Page-level deterministic nonces must also stay distinct across (page_id, write_seq)
        let p1 = EpochNonceAllocator::derive_page_nonce(suite, b"redb", 1, 5, 1).unwrap();
        let p2 = EpochNonceAllocator::derive_page_nonce(suite, b"redb", 1, 5, 2).unwrap();
        let p3 = EpochNonceAllocator::derive_page_nonce(suite, b"redb", 1, 6, 1).unwrap();
        assert_ne!(p1, p2);
        assert_ne!(p1, p3);
        assert_ne!(p2, p3);
    }
}

#[test]
fn key_slot_table_multi_slot_rotation_revocation_and_corruption() {
    let master = MasterKey::random();
    let kdf = KdfParams::fast_for_tests();

    let pass1: SharedKeyProvider = Arc::new(PassphraseKeyProvider::with_kdf("alpha-pass", kdf));
    let pass_wrong: SharedKeyProvider = Arc::new(PassphraseKeyProvider::with_kdf("wrong-pass", kdf));
    let kms = Arc::new(FileEnvelopeKmsProvider::in_memory());
    kms.create_key("kms-root-1").unwrap();
    let kms_prov: SharedKeyProvider = Arc::new(KmsKeyProvider::new(kms.clone(), "kms-root-1"));

    let mut table = KeySlotTable::new();
    assert!(matches!(table.verify_not_empty(), Err(FsError::KeyLocked(_))));

    let s1 = table
        .add_slot(pass1.as_ref(), "primary-pass", 1, &master, 1_000)
        .unwrap();
    let s2 = table
        .add_slot(kms_prov.as_ref(), "backup-kms", 1, &master, 1_001)
        .unwrap();
    table.verify_not_empty().unwrap();
    assert_eq!(table.active_slots().len(), 2);

    // Unlock via passphrase slot
    let (unlocked_id, mk1) = table.unlock_any(&[pass1.clone()]).unwrap();
    assert_eq!(unlocked_id, s1.slot_id);
    assert_eq!(mk1, master);

    // Unlock via KMS slot
    let (unlocked_id2, mk2) = table.unlock_any(&[kms_prov.clone()]).unwrap();
    assert_eq!(unlocked_id2, s2.slot_id);
    assert_eq!(mk2, master);

    // Wrong passphrase must fail closed
    assert!(matches!(
        table.unlock_any(&[pass_wrong.clone()]),
        Err(FsError::DecryptionFailed(_))
    ));

    // Rotate passphrase slot: old slot is revoked, new slot unlocks same MasterKey
    let pass2: SharedKeyProvider = Arc::new(PassphraseKeyProvider::with_kdf("beta-pass", kdf));
    let s3 = table
        .rotate_slot(s1.slot_id, pass2.as_ref(), "rotated-pass", 2, &master, 2_000)
        .unwrap();
    assert!(table.get(s1.slot_id).unwrap().revoked);
    assert!(!table.get(s3.slot_id).unwrap().revoked);

    // Old passphrase no longer unlocks
    assert!(matches!(
        table.unlock_any(&[pass1.clone()]),
        Err(FsError::DecryptionFailed(_))
    ));

    // New passphrase unlocks identical MasterKey
    let (unlocked_id3, mk3) = table.unlock_any(&[pass2.clone()]).unwrap();
    assert_eq!(unlocked_id3, s3.slot_id);
    assert_eq!(mk3, master);

    // Corrupted slot wrapped_key (1-bit flip) fails closed
    let mut corrupt_slots = table.slots().to_vec();
    let target_slot = corrupt_slots
        .iter_mut()
        .find(|s| s.slot_id == s3.slot_id)
        .unwrap();
    target_slot.wrapped_key[0] ^= 0x01;
    let corrupt_table = KeySlotTable::from_slots(corrupt_slots).unwrap();
    assert!(matches!(
        corrupt_table.unlock_any(&[pass2.clone()]),
        Err(FsError::DecryptionFailed(_))
    ));

    // Truncated slot payload fails closed with CorruptionDetected
    let mut truncated_slots = table.slots().to_vec();
    truncated_slots
        .iter_mut()
        .find(|s| s.slot_id == s3.slot_id)
        .unwrap()
        .wrapped_key
        .truncate(8);
    let truncated_table = KeySlotTable::from_slots(truncated_slots).unwrap();
    assert!(matches!(
        truncated_table.unlock_any(&[pass2.clone()]),
        Err(FsError::CorruptionDetected(_))
    ));

    // Tampering with slot_id/key_epoch bound in AAD fails closed
    let mut epoch_tampered = table.slots().to_vec();
    epoch_tampered
        .iter_mut()
        .find(|s| s.slot_id == s3.slot_id)
        .unwrap()
        .key_epoch += 99;
    let epoch_tampered_table = KeySlotTable::from_slots(epoch_tampered).unwrap();
    assert!(matches!(
        epoch_tampered_table.unlock_any(&[pass2.clone()]),
        Err(FsError::DecryptionFailed(_))
    ));

    // Revoking remaining slots locks the table
    table.revoke_slot(s2.slot_id).unwrap();
    table.revoke_slot(s3.slot_id).unwrap();
    assert!(matches!(table.verify_not_empty(), Err(FsError::KeyLocked(_))));
    assert!(matches!(
        table.unlock_any(&[pass2, kms_prov]),
        Err(FsError::KeyLocked(_))
    ));
}

#[test]
fn os_keychain_reports_capability_unsupported_when_headless() {
    let master = MasterKey::random();
    let headless = OsKeychainProvider::headless();
    assert_eq!(headless.kind(), KeySlotKind::OsKeychain);
    assert!(!headless.is_available());
    assert!(matches!(
        headless.wrap_master_key(1, "test", 1, master.as_bytes(), 100),
        Err(FsError::CapabilityUnsupported(_))
    ));
    assert!(matches!(
        headless.store_secret("HoopaFS:test", master.as_bytes()),
        Err(FsError::CapabilityUnsupported(_))
    ));
    assert!(matches!(
        headless.load_secret("HoopaFS:test"),
        Err(FsError::CapabilityUnsupported(_))
    ));

    // Verify HOOPAFS_KEYCHAIN_HEADLESS=1 env var honors INV-025
    {
        let _lock = ENV_MUTEX.lock();
        let _restore = EnvVarRestore {
            key: "HOOPAFS_KEYCHAIN_HEADLESS",
            prev: std::env::var("HOOPAFS_KEYCHAIN_HEADLESS").ok(),
        };
        std::env::set_var("HOOPAFS_KEYCHAIN_HEADLESS", "1");

        let env_kc = OsKeychainProvider::new();
        assert!(!env_kc.is_available());
        assert!(matches!(
            env_kc.wrap_master_key(1, "env-test", 1, master.as_bytes(), 100),
            Err(FsError::CapabilityUnsupported(_))
        ));
    }

    // If OS keychain is genuinely available on this host, verify live roundtrip & cleanup
    let live = OsKeychainProvider::with_prefix("HoopaFS-Test");
    if live.is_available() {
        let label = format!("unit-{}", std::process::id());
        let slot = live
            .wrap_master_key(7, &label, 1, master.as_bytes(), 500)
            .unwrap();
        let unwrapped = live.unwrap_slot(&slot).unwrap();
        assert_eq!(&unwrapped, master.as_bytes());
        let target = live.target_name(&label);
        live.delete_secret(&target).unwrap();
    }
}

#[test]
fn file_envelope_kms_persists_wraps_and_rejects_tamper_or_revoke() {
    let dir = TempDir::new().unwrap();
    let keyring_path = dir.path().join("kms-keyring.json");

    let kms = FileEnvelopeKmsProvider::open(&keyring_path).unwrap();
    kms.create_key("kek-prod").unwrap();
    kms.create_key("kek-other").unwrap();
    assert!(kms.has_key("kek-prod"));

    let dek = [0x42u8; 32];
    let wrapped = kms.wrap_dek("kek-prod", &dek).unwrap();
    drop(kms);

    // Reopen from disk and unwrap
    let kms_reopened = Arc::new(FileEnvelopeKmsProvider::open(&keyring_path).unwrap());
    let unwrapped = kms_reopened.unwrap_dek("kek-prod", &wrapped).unwrap();
    assert_eq!(unwrapped, dek);

    // Unwrapping with wrong key_id fails closed (AAD mismatch -> DecryptionFailed)
    assert!(matches!(
        kms_reopened.unwrap_dek("kek-other", &wrapped),
        Err(FsError::DecryptionFailed(_))
    ));

    // 1-byte tamper in envelope fails closed
    let mut bad_env = wrapped.clone();
    bad_env[30] ^= 0x01;
    assert!(matches!(
        kms_reopened.unwrap_dek("kek-prod", &bad_env),
        Err(FsError::DecryptionFailed(_))
    ));

    // Integration via KmsKeyProvider + KeySlotTable
    let shared_kms: SharedKmsProvider = kms_reopened.clone();
    let key_prov: SharedKeyProvider = Arc::new(KmsKeyProvider::new(shared_kms, "kek-prod"));
    let mut table = KeySlotTable::new();
    let master = MasterKey::from_bytes(dek);
    table
        .add_slot(key_prov.as_ref(), "kms-slot", 1, &master, 999)
        .unwrap();
    let (_, unlocked) = table.unlock_any(&[key_prov.clone()]).unwrap();
    assert_eq!(unlocked, master);

    // Revoking key in KMS fails future unwrap
    kms_reopened.revoke_key("kek-prod").unwrap();
    assert!(matches!(
        table.unlock_any(&[key_prov]),
        Err(FsError::KeyLocked(_))
    ));
}

#[test]
fn jsonl_audit_sink_chain_verification_and_tamper_detection() {
    let dir = TempDir::new().unwrap();
    let log_path = dir.path().join("audit.jsonl");

    let mem: SharedAuditSink = Arc::new(MemoryAuditSink::new(2));
    let jsonl = Arc::new(JsonlAuditSink::open(&log_path, 2).unwrap());
    let composite = CompositeAuditSink::new(vec![jsonl.clone(), mem.clone()]);

    let seq1 = composite
        .record(AuditEvent::new(
            AuditAction::KeyUnlock,
            AuditOutcome::Success,
            "alice",
            "unlocked slot 1",
            100,
        ))
        .unwrap();
    let seq2 = composite
        .record(AuditEvent::new(
            AuditAction::KeyRotate,
            AuditOutcome::Success,
            "alice",
            "rotated slot 1 -> 2",
            200,
        ))
        .unwrap();
    let seq3 = composite
        .record(AuditEvent::new(
            AuditAction::MountStart,
            AuditOutcome::Denied,
            "bob",
            "headless keychain unsupported",
            300,
        ))
        .unwrap();
    assert_eq!((seq1, seq2, seq3), (1, 2, 3));

    composite.verify_chain().unwrap();
    let recent = jsonl.recent(10).unwrap();
    assert_eq!(recent.len(), 2);
    assert_eq!(recent[0].seq, 2);
    assert_eq!(recent[1].seq, 3);
    assert_eq!(mem.recent(1).unwrap()[0].seq, 3);

    // Reopen from disk and verify intact chain
    let reopened = JsonlAuditSink::open(&log_path, 16).unwrap();
    reopened.verify_chain().unwrap();
    assert_eq!(reopened.recent(10).unwrap().len(), 3);
    drop(reopened);
    drop(jsonl);
    drop(composite);

    // Test 1: Single-byte tamper on middle line
    let original = fs::read_to_string(&log_path).unwrap();
    let mut lines: Vec<String> = original.lines().map(ToString::to_string).collect();
    assert_eq!(lines.len(), 3);

    let mut tampered_lines = lines.clone();
    tampered_lines[1] = tampered_lines[1].replacen("rotated slot 1 -> 2", "rotated slot 1 -> 9", 1);
    fs::write(&log_path, format!("{}\n", tampered_lines.join("\n"))).unwrap();

    let tampered_sink = JsonlAuditSink::open(&log_path, 16).unwrap();
    assert!(matches!(
        tampered_sink.verify_chain(),
        Err(FsError::CorruptionDetected(_))
    ));
    // Appending onto a tampered chain must also fail closed
    assert!(matches!(
        tampered_sink.record(AuditEvent::new(
            AuditAction::SyncPublish,
            AuditOutcome::Success,
            "alice",
            "should fail",
            400
        )),
        Err(FsError::CorruptionDetected(_))
    ));

    // Test 2: Deleted middle entry
    lines.remove(1);
    fs::write(&log_path, format!("{}\n", lines.join("\n"))).unwrap();
    assert!(matches!(
        JsonlAuditSink::verify_file(&log_path),
        Err(FsError::CorruptionDetected(_))
    ));
}

#[test]
fn rotate_master_key_rollback_and_nonce_overflow_guards() {
    let kdf = KdfParams::fast_for_tests();
    let p1 = PassphraseKeyProvider::with_kdf("old-pass", kdf);
    let p2 = PassphraseKeyProvider::with_kdf("new-pass", kdf);
    let headless = OsKeychainProvider::headless();

    let initial_mk = MasterKey::random();
    let mut table = KeySlotTable::new();
    let s1 = table.add_slot(&p1, "init", 1, &initial_mk, 10).unwrap();

    // Failing provider during rotate_master_key must leave original slots intact
    assert!(matches!(
        table.rotate_master_key(&[(&p2, "new".into()), (&headless, "kc".into())], 2, 20),
        Err(FsError::CapabilityUnsupported(_))
    ));
    assert!(!table.get(s1.slot_id).unwrap().revoked);
    assert_eq!(table.slots().len(), 1);

    // Valid rotate_master_key generates a new MasterKey and revokes prior slots
    let new_mk = table
        .rotate_master_key(&[(&p2, "new".into())], 2, 30)
        .unwrap();
    assert_ne!(new_mk, initial_mk);
    assert!(table.get(s1.slot_id).unwrap().revoked);

    let p2_arc: SharedKeyProvider = Arc::new(p2);
    let (_, unlocked) = table.unlock_any(&[p2_arc]).unwrap();
    assert_eq!(unlocked, new_mk);

    // Duplicate slot_id in from_slots is rejected
    assert!(matches!(
        KeySlotTable::from_slots(vec![s1.clone(), s1]),
        Err(FsError::CorruptionDetected(_))
    ));

    // InMemoryNonceAuditRecorder catches duplicate nonces; AES-GCM rejects >48-bit epoch
    let rec = InMemoryNonceAuditRecorder::new();
    rec.record_nonce(CipherSuite::Aes256Gcm, b"d", 1, 1, 0, &[1u8; 12])
        .unwrap();
    assert!(matches!(
        rec.record_nonce(CipherSuite::Aes256Gcm, b"d", 1, 1, 0, &[1u8; 12]),
        Err(FsError::CorruptionDetected(_))
    ));
    assert!(matches!(
        EpochNonceAllocator::new(CipherSuite::Aes256Gcm, 1u64 << 48),
        Err(FsError::KeyLocked(_))
    ));
}

#[test]
fn audit_sink_detects_malformed_json_and_truncated_first_line() {
    let dir = TempDir::new().unwrap();
    let log_path = dir.path().join("audit2.jsonl");

    let mem = MemoryAuditSink::new(8);
    let jsonl = JsonlAuditSink::open(&log_path, 8).unwrap();
    jsonl
        .record(AuditEvent::new(
            AuditAction::SyncNegotiate,
            AuditOutcome::Success,
            "sync",
            "entry 1",
            10,
        ))
        .unwrap();
    jsonl
        .record(AuditEvent::new(
            AuditAction::SyncPublish,
            AuditOutcome::Success,
            "sync",
            "entry 2",
            20,
        ))
        .unwrap();
    mem.record(AuditEvent::new(
        AuditAction::SyncPublish,
        AuditOutcome::Success,
        "sync",
        "mem entry",
        20,
    ))
    .unwrap();
    mem.verify_chain().unwrap();
    drop(jsonl);

    // Deleting first line breaks seq=1 & genesis prev_hash expectation
    let lines: Vec<String> = fs::read_to_string(&log_path)
        .unwrap()
        .lines()
        .map(ToString::to_string)
        .collect();
    fs::write(&log_path, format!("{}\n", lines[1])).unwrap();
    assert!(matches!(
        JsonlAuditSink::verify_file(&log_path),
        Err(FsError::CorruptionDetected(_))
    ));

    // Malformed JSON line fails closed
    fs::write(&log_path, "{not-valid-json\n").unwrap();
    assert!(matches!(
        JsonlAuditSink::verify_file(&log_path),
        Err(FsError::CorruptionDetected(_))
    ));
}
