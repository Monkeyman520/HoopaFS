# T0003: Portable Image (`.pfs`) Full Encryption and Ciphertext Merkle Verification

**Status:** Done
**Track:** Stage 5A (Encryption & Security)
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0006](../../adr/0006-portable-image-blake3-merkle-and-lazy-mount.md), [ADR-0014](../../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)

## Outcome

`crates/fs-image` supports `FullEncryption` (`SEC-012`, `IMG-012`) for `.pfs` export, verification, atomic restore, and `Lazy Mount` using `FEATURE_P1_ENCRYPTED` and `KeySlot` headers, protecting manifest, metadata, `64 KiB` data blocks, and temporary staging files while preserving $O(\log N)$ BLAKE3 Merkle tamper detection (`INV-031`) and backward compatibility with unencrypted Stage 3/4 `.pfs` images.

## Scope & Files

- `crates/fs-image/Cargo.toml` & `crates/fs-image/src/format.rs` — add `fs-crypto` dependency; activate `FEATURE_P1_ENCRYPTED` in `KNOWN_INCOMPAT_FEATURES`; define `crypto_bootstrap_flags` and serialized `PfsCryptoHeader` (`CipherSuite`, `KeySlotTable`, salt/header AAD).
- `crates/fs-image/src/export.rs` — add encrypted `.pfs` export path (`EncryptionPolicy` + `KeyProvider` + `AuditSink`): AEAD-encrypt manifest, metadata, `64 KiB` aligned data chunks, and any temporary staging files created during export; build the BLAKE3 Merkle tree over ciphertext blocks so Lazy Mount verifies integrity before decryption.
- `crates/fs-image/src/lazy_mount.rs` & `crates/fs-image/src/restore.rs` — unlock Master Key via `KeyProvider` on open/mount, enforce $O(\log N)$ Merkle proof check prior to AEAD decryption on random-offset block reads (`INV-026`, `INV-031`), support encrypted `PortableImage` + writable overlay (`IMG-005`), and keep temporary restore staging buffers encrypted or zeroized in memory.
- `crates/fs-image/src/backup.rs` — ensure `NativeBackup` respects encrypted `.pfs`/Live Image descriptors without leaking plaintext backup staging artifacts.

## Approach

- Compute Merkle tree leaves over the **ciphertext** `64 KiB` blocks (`Encrypt-then-Merkle`) so `Lazy Mount` and future remote Range Reads detect storage tampering in $O(\log N)$ without holding decryption keys or reading unrelated blocks, followed by AEAD tag verification upon decryption.
- Bind AAD in every encrypted `.pfs` section (`manifest`, `metadata`, `block_index`) to `(MAGIC_PFS, format_version, section_tag, block_index)` to prevent block-swapping or splicing attacks across sections.
- Keep `FEATURE_P1_ENCRYPTED` unset for unencrypted exports so existing Stage 3/4 `.pfs` fixtures continue to pass unchanged.

## Dependencies and Coordination

- **Blocked by:** `T0002`.
- **Blocks:** `T0008`.
- **Coordination risks:** Runs in parallel with `T0004` (`fs-storage`) and `T0006` (`fs-sync`); touches only `crates/fs-image`.

## Acceptance

- [ ] `cargo test -p fs-image` passes full export -> verify -> `Lazy Mount` -> atomic restore roundtrips for encrypted `.pfs` images (with multi-Git repos, hardlinks, xattrs, symlinks) using both `XChaCha20-Poly1305` and `AES-256-GCM`.
- [ ] `Lazy Mount` random-offset read detects a 1-byte ciphertext modification in $O(\log N)$ Merkle proof verification (`INV-031`) and rejects wrong passphrases / corrupted `KeySlot`s fail-closed.
- [ ] Disk scan of `.pfs` output and temporary staging files confirms zero plaintext filename or payload strings when `FullEncryption` is enabled.
- [ ] Existing Stage 3/4 unencrypted `.pfs` v1 test suite passes with zero regressions.

## Out of Scope

- Live Image encryption (`T0004`), `.pfs` segment compression (`IMG-011`), and remote S3 range-read transport (`IMG-014` Phase 5).
