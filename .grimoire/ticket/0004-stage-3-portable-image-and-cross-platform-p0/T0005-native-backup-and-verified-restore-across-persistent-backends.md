# `NativeBackup` and Verified Restore Across Persistent Backends

**Ticket ID:** T0005
**Source:** [0004-stage-3-portable-image-and-cross-platform-p0.md](../../spec/0004-stage-3-portable-image-and-cross-platform-p0.md)
**Status:** Done

## Goal

Implement consistent `NativeBackup` (`IMG-009`) and verified atomic restore (`INV-014`) across all persistent `fs-storage` backend layouts (`Route D + Pack/LocalDir`, `Route C + Pack/LocalDir`, `DualRegionContainer`, and `RedbSingleFileStore`).

## Affected Surfaces

- `crates/fs-image/src/backup.rs` — `create_native_backup`, `verify_native_backup`, `restore_native_backup`, `BackupManifest` (`backup-manifest.json`), layout detection, and staged atomic restore.
- `crates/fs-storage` (minimal inspection/quiesce helpers if needed in `lock.rs`, `metadata/`, `blob/`, `live_image/`) — consistent barrier sync + `PoolLock` coordination so physical files are captured at a crash-consistent `durable_revision`.
- `crates/fs-image/src/lib.rs` — export `NativeBackup` APIs.

## Approach

- Acquire `PoolLock` (or coordinate with the active `HoopaCore` instance via `TxgCoordinator` / `sync_durable` + `sync_staged`) before reading physical files so WAL/checkpoint (`Route D`), `redb` (`Route C`), `PackSegmentStore` / `LocalDirBlobStore` segments/blobs, `DualRegionContainer` (`work.img`), or `RedbSingleFileStore` (`work.img`) represent a consistent durable barrier (`INV-010`, `INV-014`).
- Copy physical files to a staging directory with `sync_all()`, compute per-file byte lengths and BLAKE3 digests, write `backup-manifest.json` (recording format version, `PoolId`, backend layout descriptor, `durable_revision`, and artifact list), and atomically promote the backup bundle.
- On `verify_native_backup` / `restore_native_backup`: verify `backup-manifest.json` structure and every physical artifact's length and BLAKE3 hash upfront; reject missing, extra, or 1-byte-corrupted artifacts before touching the restore target; stage restored files and swap atomically so failures leave zero partial state (`INV-014`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (needs `crates/fs-image` crate and workspace dependencies).
- **Blocks:** `T0006` (`fs-cli` `backup` commands).
- **Coordination risks:** Coordinate any small helper additions in `crates/fs-storage` with `T0001` and `lib.rs` exports with `T0003`/`T0004`.

## Acceptance

- [x] `create_native_backup` produces valid `backup-manifest.json` + consistent physical snapshots for all four persistent layouts (`Route D + Pack/Dir`, `Route C + Pack/Dir`, `DualRegionContainer`, `RedbSingleFileStore`).
- [x] `verify_native_backup` detects any missing artifact, size mismatch, or 1-byte bit flip in metadata, WAL, pack segment, or `work.img` (`INV-014`).
- [x] `restore_native_backup` atomically restores all four layouts and passes `HoopaCore` reopening, `verify_integrity`, file reads, and snapshot/branch queries identically to pre-backup state (`INV-014`).
- [x] Failed or corrupted backup restores leave target pool state untouched.

## Out of Scope

- Live streaming incremental physical backups (`IMG-013`, P1) and encrypted backup envelopes (`IMG-012`, P1).
