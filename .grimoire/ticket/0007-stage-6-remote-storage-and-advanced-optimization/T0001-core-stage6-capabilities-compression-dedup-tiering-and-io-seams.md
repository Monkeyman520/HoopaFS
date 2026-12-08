# Core Stage 6 Capabilities, Policies, Tiering, and I/O Ring Seams

**Ticket ID:** T0001
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 1), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Establish pure, dependency-free Stage 6 contracts in `crates/fs-core` covering unified `BackendCapabilities`, compression/deduplication/tiering policies, `IO-003` registered buffer pool & bounded submission ring seams, and `FUSE_PASSTHROUGH` configuration without adding `OpenDAL`, `Tokio`, compression, or OS mount dependencies to `fs-core`.

## Affected Surfaces

- `crates/fs-core/src/profile.rs`: Extend `BackendCapabilities` (`supports_compression`, `supports_dedup`, `supports_tiering`, `supports_remote_blob`, `supports_registered_io`, `supports_fuse_passthrough`) and `FilesystemProfile` validation (`RemoteWorkspace`, `HighThroughputData`).
- `crates/fs-core/src/security.rs` & `crates/fs-core/src/traits.rs`: Define `SecurityDomainId`, `CompressionAlgorithm` (`None`, `Lz4`, `Zstd`), `CompressionPolicy`, `DedupPolicy`, `StorageTier` (`Hot`, `Cold`), `TieringPolicy`, and optional `BlobStore` / `MetadataStore` Stage 6 helper seams (preserving `BlobId` decoupling from content hash and `LocationGeneration` / `ReaderPin` invariants).
- `crates/fs-core/src/io/`: Define `RegisteredBufferPool`, `RegisteredBuffer`, `IoSubmissionRing`, and `IoOp` (`Read`, `Write`, `ReadVectored`, `Flush`) integrating with `HandleFastPath` while preserving `DualTrackQuota`, `BranchEpoch`, dirty buffer visibility (`INV-021`), and `INV-029` revocation.
- `crates/fs-core/src/types.rs` / `crates/fs-core/src/platform.rs`: Define `FusePassthroughMode` (`Disabled`, `Opportunistic`, `Required`) and `AuditAction` extensions for dedup-under-encryption opt-in warnings and tier migrations.

## Approach

- Keep all `#[serde(default)]` backward-compatible defaults on `BackendCapabilities` and existing persisted metadata structs so Stage 1–5 pools and `.pfs` images deserialize without breakage.
- Enforce upfront policy validation helpers in `fs-core`: reject unsupported capabilities with `FsError::CapabilityUnsupported` (`INV-025`), disallow cross-domain dedup configuration, and mark `DedupPolicy` disabled by default whenever `EncryptionPolicy::scope == EncryptionScope::FullEncryption`.
- Verify `fs-core/Cargo.toml` gains zero external async, codec, or remote dependencies (`ADR-0001`).

## Dependencies and Coordination

- **Blocked by:** None.
- **Blocks:** `T0002`, `T0003`, `T0004`, `T0005`, `T0006`, `T0007` (all Stage 6 implementations depend on frozen `fs-core` types and `BackendCapabilities`).
- **Coordination risks:** Shared `fs-core` public exports; stabilize trait signatures here before launching Wave 1 parallel tickets.

## Acceptance

- [ ] `cargo check -p fs-core` and `cargo test -p fs-core` pass with zero new runtime/codec/remote dependencies in `crates/fs-core/Cargo.toml`.
- [ ] `FilesystemProfile::validate` and Stage 6 policy validators reject missing capabilities (`INV-025`) and default `DedupPolicy` to disabled under `FullEncryption`.
- [ ] Serde round-trip tests confirm backward compatibility with Stage 1–5 `BackendCapabilities` and `InodeMeta`/`ObjectRecord` payloads.

## Out of Scope

- Concrete `OpenDAL`, `LZ4`/`Zstd`, archive, NFS/SMB, `io_uring`, or Linux FUSE implementations.
