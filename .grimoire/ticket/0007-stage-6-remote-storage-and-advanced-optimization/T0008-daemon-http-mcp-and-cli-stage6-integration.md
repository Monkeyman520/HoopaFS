# Builder, Daemon (`fs-server`), and CLI (`fs-cli`) Stage 6 Integration

**Ticket ID:** T0008
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 9), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Wire all Stage 6 backends, optimizations, and capabilities into `crates/fs-storage/src/builder.rs`, `crates/fs-server` (HTTP/MCP/FUSE manager), and `crates/fs-cli` while preserving unified `CapabilityRegistry`/`DualTrackQuota`/`INV-013` visibility and zero Stage 0–5 regressions.

## Affected Surfaces

- `crates/fs-storage/src/builder.rs` & `lib.rs`: Add `StorageBackendKind` variants / pool options for `OpenDalRemote`, `Tiered`, `NfsV3`, `ExternalMount`, `CompressionPolicy`, `DedupPolicy` (`SecurityDomainId`), and `ArchiveFrozenLower` (`ZipFrozenLower`/`TarFrozenLower`) wiring with upfront `FilesystemProfile` + `EncryptionPolicy` + `BackendCapabilities` validation (`INV-025`).
- `crates/fs-server/src/`: Expose HTTP and MCP endpoints/tools for remote/tiered pool opening, compression/dedup/tiering metrics & manual demote/promote maintenance triggers, remote `.pfs` / ZIP / TAR / NFS / SMB `FrozenLower` mounting, `FusePassthroughConfig` mount options, and `IO-003` registered-buffer fast-path stats.
- `crates/fs-cli/src/`: Add CLI subcommands/flags for `OpenDAL`/S3 remote pools, tiered pools, `--compress lz4|zstd`, `--dedup-domain <id>` (plus explicit encrypted-dedup opt-in flag), `mount-archive` (`.zip`/`.tar*`), `mount-remote-pfs` (HTTP/S3 URL), `mount-external` (NFS/SMB), and Linux `--fuse-passthrough disabled|opportunistic|required`.

## Approach

- Route all new backend options through `FilesystemProfile::validate_encryption` and Stage 6 capability checks so invalid combinations (e.g., `DurableStorage` on a non-durable external mount, or `FullEncryption` + silent dedup) fail closed cleanly (`INV-025`).
- Keep `fs-server` async handlers using `tokio::task::spawn_blocking` or bounded executors when invoking synchronous `HoopaCore`/`BlobStore` operations (`CONSTITUTION.md` Article 1.5).

## Dependencies and Coordination

- **Blocked by:** `T0003`, `T0004`, `T0005`, `T0006` (integrates all storage, image, archive/network, FUSE passthrough, and `IO-003` components).
- **Blocks:** `T0009` (Stage 6 Exit Gate E2E verification across daemon and CLI).
- **Coordination risks:** Reconcile `fs-storage/src/lib.rs` and `fs-platform/src/lib.rs` exports across Wave 1–2 outputs.

## Acceptance

- [ ] `fs-storage::builder` constructs `OpenDalRemote`, `Tiered`, `NfsV3`, and `ExternalMount` pools and enforces Stage 6 `BackendCapabilities` + `FullEncryption`/dedup rules (`INV-025`).
- [ ] `fs-server` HTTP/MCP and `fs-cli` integration tests exercise remote `.pfs` lazy mount, ZIP/TAR overlay, compression/dedup/tiering inspection, and `FUSE_PASSTHROUGH` flags end-to-end.
- [ ] Existing Stage 0–5 `fs-server` and `fs-cli` integration test suites continue passing without regression.

## Out of Scope

- Distributed multi-node daemon clustering or remote metadata consensus (`Phase 6`).
