# ADR-0017: Stage 6 Remote Object Storage, Compression, Tiering, and Advanced I/O Contracts

**Status:** Completed
**Date:** 2026-12-08

## Context

Stages 1–5 delivered the embedded kernel (`fs-core`, `fs-storage`), Linux FUSE and sandbox integration (`fs-platform`), `StandaloneDaemon` (`fs-server`), `.pfs` v1 portable images (`fs-image`), `PassthroughProvider`, `Hardlink` (`INV-007`), `IoThrottle` (`SEC-008`), full encryption (`fs-crypto`), unidirectional sync, 3-way merge (`fs-sync`), and desktop mounts.

Stage 6 (`Phase 5 · 演进过渡`) corresponds to distributed evolution **Stage B (`Standalone + Remote Blob + Cache`)** while keeping single-authoritative local metadata and strictly forbidding premature Raft consensus, distributed locks, sharding, or multi-node live coherence (`CONSTITUTION.md` Article 5.2). Five architectural choices required settlement before specifying and slicing Stage 6:

1. **Remote & External Storage Integration (`ST-009`, `ST-010`, `ST-012`):** How to integrate `Apache OpenDAL` for S3/S3-compatible object storage and how to implement and offline-verify NFS/SMB external storage without violating `fs-core` dependency isolation ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)) or honest capability reporting (`INV-025`).
2. **Remote Image Range Read & Archive Sources (`IMG-014`, `IMG-017`, `ST-008`):** How `PortableImage` (`fs-image`) abstracts random-access range reads over HTTP/S3/OpenDAL while maintaining $O(\log N)$ BLAKE3 Merkle verification ([ADR-0006](./0006-portable-image-blake3-merkle-and-lazy-mount.md)) and how ZIP/TAR archives integrate cleanly with `FrozenLowerOverlay`.
3. **Compression, Same-Domain Deduplication, and Encryption Composition (`IMG-011`):** How `LZ4`/`Zstd` compression and optional BLAKE3 content deduplication compose with `FullEncryption` ([ADR-0016](./0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)), GC safety ([ADR-0004](./0004-rollback-epoch-revocation-and-gc-safety.md)), and cross-tenant side-channel boundaries.
4. **Hot/Cold Tiering & Linux `FUSE_PASSTHROUGH` ([ADR-0009](./0009-freeze-pack-live-image-and-layout-thresholds.md), [ADR-0011](./0011-freeze-linux-fuse-adapter-and-coherence.md)):** How physical tiering preserves `ReaderPin`/`LocationGeneration` (`INV-022`, `INV-023`) and how read-only `FUSE_PASSTHROUGH` enforces `INV-021`/`INV-025`/`INV-029`.
5. **High-Order I/O (`IO-003`) & Custom Metadata Engine Evaluation (`ST-013`):** Scope of registered buffers / submission rings (`CONSTITUTION.md` Article 4.2) and whether `ST-013` replaces production metadata stores (`RouteD`/`RouteC`) in Stage 6 or remains an evidence-gated prototype evaluation ([ADR-0008](./0008-freeze-tiered-metadata-engine.md)).

## Decision

1. **Unified `BackendCapabilities` Contract & `OpenDAL` Remote Blob Adapter (`ST-009`, `ST-010`, Stage B):**
   - Extend `BackendCapabilities` in `fs-core` with explicit Stage 6 capability flags (`supports_compression`, `supports_dedup`, `supports_tiering`, `supports_remote_blob`, `supports_registered_io`, `supports_fuse_passthrough`) while keeping `fs-core` free of `OpenDAL`, `Tokio`, compression, or FUSE dependencies ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)).
   - Implement `OpenDalBlobStore` in `crates/fs-storage` using the real `opendal` crate (`s3`, `fs`, `memory`, `http` services) behind a bounded internal async runtime bridge, preserving `Data-First, Metadata-Second` ([ADR-0003](./0003-three-state-model-txg-and-data-first-durability.md)), bounded local verified read caching, and `OperationId` idempotent recovery on `Unknown` outcomes ([ADR-0010](./0010-freeze-portable-image-recovery-and-remote-contracts.md), `INV-024`).
   - Verify offline via an in-process S3-compatible mock HTTP server and a `FaultInjectionRemoteWrapper` (10–100 ms latency, transient failures, `Unknown` commit-outcome simulation), plus optional environment-gated live S3/MinIO E2E tests.

2. **External NFS/SMB (`ST-012`) & Archive Read-Only Sources (`ST-008`):**
   - Implement a pure-Rust `NfsV3Client` (reusing `crates/fs-platform/src/nfs` XDR/RPC definitions and verified end-to-end against our loopback `NfsV3Server`) usable as both `BlobStore` and `FrozenLower`, alongside an OS-mounted NFS/SMB bridge (`ExternalMountBackend` for Windows UNC `\\server\share` and Linux/macOS `mount -t nfs|cifs`) that performs upfront capability probing, declares conservative durability/remote semantics, and fails closed with `FsError::CapabilityUnsupported` when unsupported (`INV-025`).
   - Implement `ZipFrozenLower` (`Stored`/`Deflate`) and `TarFrozenLower` (`.tar`, `.tar.gz`, `.tar.zst`) in `crates/fs-storage/src/lower/` behind the existing `FrozenLower` trait so archives compose directly with `FrozenLowerOverlay`.

3. **Remote `.pfs` Range Read (`IMG-014`, `IMG-017`) & Compressed `.pfs` (`IMG-011`):**
   - Refactor `PortableImageLower` in `crates/fs-image` onto a `PfsByteSource` trait (`LocalFileSource`, `HttpRangeSource`, `OpenDalRangeSource`) supporting on-demand `64 KiB` Range Reads with $O(\log N)$ BLAKE3 Merkle verification ([ADR-0006](./0006-portable-image-blake3-merkle-and-lazy-mount.md), `INV-026`, `INV-031`), bounded memory LRU, optional local verified-block disk cache, and `FrozenLowerOverlay` layering.
   - Activate `FEATURE_P1_COMPRESSED = 1 << 1` in `fs-image` ([ADR-0014](./0014-stage-3-portable-image-backup-and-cross-platform-contracts.md)) for per-`64 KiB`-block `LZ4`/`Zstd` compression, preserving `Compress-then-Encrypt` and backward compatibility with uncompressed Stage 3–5 `.pfs` images.

4. **Independent Segment Compression, Same-Security-Domain Dedup, and Hot/Cold Tiering:**
   - Support per-blob/per-segment `LZ4` and `Zstd` compression in `PackSegmentStore`, `RemoteBlobStore`, and tiered segments with an automatic incompressible-data skip heuristic and **Compress-then-Encrypt** ordering when combined with `EncryptionPolicy`.
   - Support optional BLAKE3 content deduplication strictly scoped to `(PoolId, SecurityDomainId)` within a single `StoragePool`: keep `BlobId` decoupled from content hash ([ADR-0009](./0009-freeze-pack-live-image-and-layout-thresholds.md)), forbid cross-tenant dedup, enforce `Retired -> Reclaimable` exclusion (`INV-022`), and **disable dedup by default under `FullEncryption`** (requiring explicit opt-in and emitting a structured `AuditEvent` warning).
   - Implement `TieredBlobStore` wrapping local hot `PackSegmentStore` and cold `OpenDalBlobStore`, performing watermark/access-driven demotion and bounded read-through promotion while updating `LocationGeneration` only after new-copy verification and waiting for active `ReaderPin`s before reclaiming old locations (`INV-022`, `INV-023`).

5. **Linux `FUSE_PASSTHROUGH` & Cross-Platform `IO-003`:**
   - Activate `FusePassthroughConfig` in `crates/fs-platform/src/fuse/` ([ADR-0011](./0011-freeze-linux-fuse-adapter-and-coherence.md)) strictly for read-only, contiguous, unencrypted, uncompressed immutable backing file descriptors on Linux 6.9+ (`fuser`), with upfront kernel capability probing, explicit `Opportunistic` (graceful fallback) vs `Required` (`CapabilityUnsupported` per `INV-025`) modes, open-time `INV-021` checks, and `BranchEpoch` rollback invalidation (`INV-029`).
   - Implement cross-platform `RegisteredBufferPool` + bounded batched `IoSubmissionRing` (`IO-003`) on `HandleFastPath`, preserving authorization, `DualTrackQuota`, `BranchEpoch`, dirty state (`INV-021`), and `ReaderPin`; keep Linux `io_uring` strictly as an optional profiling-gated evaluation seam (`CONSTITUTION.md` Article 4.2).

6. **Custom Metadata Engine Evaluation (`ST-013`) & Quantifiable Exit Gate:**
   - Build an experimental `MetadataStore` prototype (`ST-013`) and benchmark it under identical durability modes (`Volatile`, `Writeback`, `Durable`) against frozen `RouteD` and `RouteC` ([ADR-0008](./0008-freeze-tiered-metadata-engine.md)) across 100K–1M files, cold-volume pressure, and high-concurrency workloads, outputting a formal **Build vs Defer** decision report rather than replacing production metadata stores in Stage 6.
   - Require `docs/STAGE-6-REPORT.md` and `docs/benchmarks/stage-6/` demonstrating unified `BackendCapabilities` conformance and quantifiable compression ratio, dedup savings, tiering/Range Read latency/traffic gains, and `IO-003` throughput/copy improvements.

## Consequences

- Completes all Phase 5 (`P1`/`P2`) advanced storage deliverables (`ST-008`–`010`, `ST-012`–`013`, `IMG-011`, `IMG-014`, `IMG-017`, `IO-003`, `FUSE_PASSTHROUGH`, hot/cold tiering, same-domain dedup) while preserving Stage B single-authoritative local metadata boundaries.
- Keeps distributed metadata consensus, leases, fencing, sharding, and multi-node HA strictly deferred to Phase 6 / Stage C–D (`CONSTITUTION.md` Article 5.2).
- Protects `FullEncryption` tenants from cross-tenant or accidental dedup side-channels while documenting explicit opt-in behavior via `AuditSink`.
- Prevents premature replacement of `RouteD`/`RouteC` or mandatory `io_uring` coupling without reproducible profiling evidence.
