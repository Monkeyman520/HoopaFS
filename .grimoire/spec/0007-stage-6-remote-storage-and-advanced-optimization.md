# Stage 6: Remote Object Storage and Advanced Storage Optimization (Phase 5 · Stage B)

**Spec ID:** 0007
**Status:** Implemented
**Date:** 2026-12-08
**Sources:** `CONSTITUTION.md` Articles 1–5; Architecture Baseline v0.3 (§4.2–4.9, §6, §9, §12, §16 `INV-003`/`009`/`013`/`014`/`017`/`018`/`020`–`026`/`028`–`031`, §17 Phase 5, §18 Stage B, §19); `BENCHMARK` (§1–§2); [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md); [ADR-0003](../adr/0003-three-state-model-txg-and-data-first-durability.md); [ADR-0004](../adr/0004-rollback-epoch-revocation-and-gc-safety.md); [ADR-0006](../adr/0006-portable-image-blake3-merkle-and-lazy-mount.md); [ADR-0008](../adr/0008-freeze-tiered-metadata-engine.md); [ADR-0009](../adr/0009-freeze-pack-live-image-and-layout-thresholds.md); [ADR-0010](../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md); [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md); [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md); [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md); [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md); [ADR-0016](../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md); [ADR-0017](../adr/0017-stage-6-remote-storage-and-advanced-optimization.md).

---

## Requirements

1. **Unified Stage 6 `BackendCapabilities` Contract & `fs-core` Seams (`ST-016`, `CFG-001`, `FMT-001`, `INV-025`):**
   - Keep `fs-core` free of `OpenDAL`, `Tokio`, compression codecs (`LZ4`/`Zstd`), archive parsers, NFS/SMB, and Linux FUSE/`io_uring` dependencies (`CONSTITUTION.md` Article 1.2, [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md)).
   - Extend `BackendCapabilities` with explicit Stage 6 declarations (`supports_compression`, `supports_dedup`, `supports_tiering`, `supports_remote_blob`, `supports_registered_io`, `supports_fuse_passthrough`) and enforce profile/capability validation in `FilesystemProfile::RemoteWorkspace` and `FilesystemProfile::HighThroughputData` without silent durability or security downgrade (`INV-025`).
   - Expose pure-Rust `fs-core` contracts for compression/deduplication configuration (`CompressionPolicy`, `DedupPolicy`, `SecurityDomainId`), tiering metadata/location transitions (`StorageTier`, `TieringPolicy`), registered buffer pools & bounded submission rings (`IO-003`), and `FUSE_PASSTHROUGH` eligibility metadata while preserving Stage B single-authoritative local metadata (`CONSTITUTION.md` Article 5.2).

2. **S3 / S3-Compatible & `Apache OpenDAL` Remote Blob Backend (`ST-009`, `ST-010`, Stage B):**
   - Implement `OpenDalBlobStore` in `crates/fs-storage` backed by the `opendal` crate (`s3`, `fs`, `memory`, `http` services) behind a bounded internal async runtime bridge so `fs-core` callers remain synchronous/runtime-agnostic.
   - Maintain `Data-First, Metadata-Second` commit ordering (`INV-003`, `INV-020`), bounded local verified read caching, and `OperationId`-keyed idempotent status resolution when remote commit/upload acknowledgments return `Unknown` (`INV-024`, [ADR-0010](../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md)).
   - Verify offline via an in-process S3-compatible mock HTTP server and `FaultInjectionRemoteWrapper` (10–100 ms latency, transient HTTP/connection failures, `Unknown` commit outcomes), plus optional environment-gated live S3/MinIO E2E tests.

3. **Remote `.pfs` On-Demand Range Read (`IMG-014`, `IMG-017`) & Compressed `.pfs` (`IMG-011`):**
   - Abstract `PortableImageLower` in `crates/fs-image` over `PfsByteSource` (`LocalFileSource`, `HttpRangeSource`, `OpenDalRangeSource`) so remote `.pfs` mounts fetch only header/manifest/metadata/Merkle index at mount time (`data_bytes_read == 0`) and lazily Range-Read `64 KiB` blocks with $O(\log N)$ BLAKE3 Merkle verification (`INV-026`, `INV-031`), bounded memory LRU, optional local verified-block disk cache, and writable `FrozenLowerOverlay` support.
   - Activate `FEATURE_P1_COMPRESSED = 1 << 1` in `fs-image` (`IMG-011`) supporting per-`64 KiB`-block `LZ4`/`Zstd` compression (skipping incompressible blocks automatically), preserving `Compress-then-Encrypt` when combined with `FEATURE_P1_ENCRYPTED` and full backward compatibility with uncompressed Stage 3–5 `.pfs` images.

4. **ZIP/TAR Read-Only Sources (`ST-008`) & External NFS/SMB Access (`ST-012`):**
   - Implement `ZipFrozenLower` (`Stored`/`Deflate`) and `TarFrozenLower` (`.tar`, `.tar.gz`, `.tar.zst`) in `crates/fs-storage/src/lower/` behind `FrozenLower`, enforcing path containment (`INV-012`) and composability with `FrozenLowerOverlay` CoW writes.
   - Implement external network storage (`ST-012`) via both:
     - Pure-Rust `NfsV3Client` (reusing `crates/fs-platform/src/nfs` XDR/RPC definitions and verified E2E against `NfsV3Server`) usable as `BlobStore` and `FrozenLower`.
     - OS-mounted NFS/SMB bridge (`ExternalMountBackend` for Windows UNC `\\server\share` and Linux/macOS `mount -t nfs|cifs`) performing upfront capability probing, declaring conservative durability/remote semantics, and failing closed with `FsError::CapabilityUnsupported` when unavailable (`INV-025`).

5. **Independent Segment Compression & Same-Security-Domain Optional Deduplication:**
   - Support per-blob/per-segment `LZ4` and `Zstd` compression in `PackSegmentStore`, `OpenDalBlobStore`, and tiered segments with an automatic incompressible-data skip heuristic (`Compress-then-Encrypt` when combined with `EncryptionPolicy`).
   - Support optional BLAKE3 content-hash deduplication strictly scoped to `(PoolId, SecurityDomainId)` within a single `StoragePool`, keeping `BlobId` decoupled from content hash (`ADR-018`), forbidding cross-tenant dedup, enforcing GC `Retired -> Reclaimable` exclusion (`INV-022`), and defaulting to **disabled under `FullEncryption`** unless explicitly opted in with a structured `AuditEvent` side-channel warning.

6. **Hot/Cold Tiering (`TieredBlobStore`):**
   - Implement `TieredBlobStore` composing a local hot `PackSegmentStore` and a cold `OpenDalBlobStore` (or `ExternalNetworkBackend`), supporting watermark/access-driven cold demotion and bounded read-through local caching/promotion.
   - Perform physical relocation safely by writing and verifying the target copy before atomically advancing `LocationGeneration` and waiting for all active `ReaderPin`s to drain before reclaiming old physical locations (`INV-022`, `INV-023`).

7. **Linux `FUSE_PASSTHROUGH` & Cross-Platform `IO-003`:**
   - Activate `FusePassthroughConfig` in `crates/fs-platform/src/fuse/` for read-only, contiguous, unencrypted, uncompressed immutable backing file descriptors on Linux 6.9+ (`fuser`), with upfront kernel capability probing, explicit `Opportunistic` (graceful fallback) vs `Required` (`CapabilityUnsupported` per `INV-025`) modes, open-time authorization/quota/Epoch checks (`INV-021`), and `BranchEpoch` rollback invalidation (`INV-029`).
   - Implement cross-platform `RegisteredBufferPool` and bounded batched `IoSubmissionRing` (`IO-003`) on `HandleFastPath`, preserving authorization, `DualTrackQuota`, `BranchEpoch`, dirty state (`INV-021`), and `ReaderPin`; keep Linux `io_uring` strictly as an optional profiling-gated evaluation seam (`CONSTITUTION.md` Article 4.2).

8. **Custom Metadata Engine Evaluation (`ST-013`) & Quantifiable Stage 6 Exit Gate:**
   - Implement an experimental `MetadataStore` prototype (`ST-013`, e.g., in `prototypes/` or a dedicated evaluation crate/module) and benchmark it under identical durability modes (`Volatile`, `Writeback`, `Durable`) against `RouteD` and `RouteC` on 100K–1M files, cold-volume pressure, and high-concurrency workloads, outputting a formal **Build vs Defer** decision report without replacing production metadata engines in Stage 6.
   - Produce `docs/STAGE-6-REPORT.md` and `docs/benchmarks/stage-6/` proving unified `BackendCapabilities` conformance and quantifiable compression ratio, same-domain dedup savings, tiering/Range Read latency & byte-transfer gains, and `IO-003` throughput/copy improvements.

9. **Builder, Daemon (`fs-server`), and CLI (`fs-cli`) Integration:**
   - Wire `OpenDalBlobStore`, `TieredBlobStore`, compression/dedup options, `ZipFrozenLower`/`TarFrozenLower`, `NfsV3Client`/`ExternalMountBackend`, remote `.pfs` mounts, `FusePassthroughConfig`, and `IO-003` metrics into `fs-storage::builder`, `fs-server` (HTTP/MCP), and `fs-cli` with zero Stage 0–5 regressions.

---

## Solution

- Extend `fs-core` strictly with pure contracts (`BackendCapabilities`, `CompressionPolicy`, `DedupPolicy`, `SecurityDomainId`, `TieringPolicy`, `RegisteredBufferPool`/`IoSubmissionRing` traits/types, `FusePassthroughMode`) so `fs-core` remains runtime- and backend-agnostic.
- Implement `OpenDalBlobStore`, `CompressionCodec` (`lz4_flex`/`zstd`), `SecurityDomainDedup`, `TieredBlobStore`, `ZipFrozenLower`, `TarFrozenLower`, and `ExternalMountBackend` inside `crates/fs-storage` (and pure-Rust `NfsV3Client` sharing XDR/RPC types with `crates/fs-platform/src/nfs`).
- Implement `PfsByteSource` (`LocalFileSource`, `HttpRangeSource`, `OpenDalRangeSource`) and `FEATURE_P1_COMPRESSED` block codecs inside `crates/fs-image`, preserving `Compress-then-Encrypt` and $O(\log N)$ Merkle verification.
- Implement Linux 6.9+ `FUSE_PASSTHROUGH` probing/dispatch in `crates/fs-platform/src/fuse/` and `IO-003` registered buffers/rings in `fs-core`/`crates/fs-platform`.
- Evaluate `ST-013` in an isolated prototype harness benchmarked against `RouteD`/`RouteC` under identical durability semantics.

### Seams

| Seam | Connects | Expects | Provides |
| :--- | :--- | :--- | :--- |
| `BackendCapabilities` & Profile Validation | `fs-core` → `fs-storage` / `fs-platform` | `FilesystemProfile`, `EncryptionPolicy`, `CompressionPolicy`, `DedupPolicy`, backend caps | Explicit capability matrix and fail-closed `CapabilityUnsupported` (`INV-025`) |
| `OpenDalBlobStore` & `RemoteRuntimeBridge` | `FileLayoutEngine` / `TieredBlobStore` → `opendal::Operator` | `BlobId`, byte slice or `(offset, len)`, `ReserveClass`, `OperationId` | `Data-First` remote persistence, range reads, bounded read cache, `Unknown` status check (`INV-024`) |
| `CompressionCodec` & `SecurityDomainDedup` | `PackSegmentStore` / `OpenDalBlobStore` / `fs-image` → Codec & Dedup Index | `(PoolId, SecurityDomainId)`, `EncryptionPolicy`, plaintext payload, `AuditSink` | `LZ4`/`Zstd` compression with incompressible skip, `Compress-then-Encrypt`, GC-safe same-domain dedup (`INV-022`), audit warning on encrypted opt-in |
| `TieredBlobStore` | `FileLayoutEngine` / Maintenance → Hot `Pack` & Cold `RemoteBlobStore` | `BlobId`, `PhysicalLocation`, `LocationGeneration`, `ReaderPinRegistry`, watermark policy | Watermark/access demotion, read-through promotion, safe pin-drained relocation (`INV-023`) |
| `PfsByteSource` | `PortableImageLower` (`fs-image`) → Local / HTTP / OpenDAL | `(offset, len)` aligned to `64 KiB` blocks, `header.root_hash` | On-demand Range Read (`IMG-014`), $O(\log N)$ BLAKE3 Merkle verification (`INV-031`), optional `LZ4`/`Zstd` block decompression (`IMG-011`) |
| `ArchiveFrozenLower` & `ExternalNetworkBackend` | `FrozenLowerOverlay` / `StoragePool` → ZIP/TAR or `NfsV3Client` / OS mount | Archive path or NFSv3 endpoint / OS mount path | `FrozenLower` read/stat/readdir (`ST-008`, `ST-012`) and capability-probed `BlobStore` (`INV-025`) |
| `FusePassthrough` | `FuserMount` (`fs-platform`) → Linux 6.9+ kernel + `FilesystemProvider` | Read-only immutable backing fd, `FusePassthroughConfig`, `BranchEpoch`, `CapabilitySet` | Direct kernel read bypass when eligible (`Opportunistic`/`Required`), `INV-021` open checks, `ESTALE` rollback invalidation (`INV-029`) |
| `RegisteredBufferPool` & `IoSubmissionRing` | `HandleFastPath` (`fs-core`) → `BlobStore` / optional `io_uring` seam | Pre-registered aligned buffers, batched `(HandleView, offset, len)` requests | Reduced copy overhead and batched I/O preserving `DualTrackQuota`, `BranchEpoch`, dirty state (`INV-021`) |
| `MetadataEngineEvalHarness` (`ST-013`) | Experimental `MetadataStore` vs `RouteD` & `RouteC` → `BENCHMARK` suite | Identical durability mode (`Volatile`/`Writeback`/`Durable`) & 100K–1M workload | Reproducible latency/amplification/memory metrics and Build-vs-Defer decision report |

---

## End-to-End Tests

### 1. Remote S3 / OpenDAL Persistence, Local Cache, and `Unknown` Commit Recovery
- **Given:** A `StoragePool` configured with `FilesystemProfile::RemoteWorkspace` backed by `OpenDalBlobStore` against an in-process S3-compatible mock HTTP server wrapped in `FaultInjectionRemoteWrapper`.
- **When:** A client writes files, flushes a `TransactionGroup`, experiences injected latency and an `Unknown` commit outcome during a subsequent write, retries via `OperationId`, and re-reads after clearing or warming the local cache.
- **Then:** Committed data matches byte-for-byte, `Unknown` retry executes idempotently with zero duplicate objects (`INV-024`), unreferenced staged writes are cleanly collected (`INV-003`), and local cache hits eliminate redundant mock S3 `GET` requests.

### 2. Compressed & Encrypted Remote `.pfs` Range Read (`IMG-011`, `IMG-014`)
- **Given:** A multi-GiB or multi-file workspace exported to `.pfs` with `FEATURE_P1_COMPRESSED` (`Zstd`) + `FEATURE_P1_ENCRYPTED` (`Compress-then-Encrypt`) hosted behind `HttpRangeSource` and `OpenDalRangeSource`.
- **When:** A client lazy-mounts the remote `.pfs` via `PortableImageLower` + `FrozenLowerOverlay`, reads a single file, modifies another file in the writable upper layer, and subsequently mounts a copy with 1 byte tampered in the remote data segment.
- **Then:** Initial mount transfers zero bulk data blocks (`data_bytes_read == 0`), targeted file reads fetch only the required `64 KiB` Merkle blocks, overlay CoW edits succeed locally, and the tampered remote block is rejected at read time in $O(\log N)$ (`INV-026`, `INV-031`).

### 3. ZIP/TAR Read-Only Sources & Overlay Composition (`ST-008`)
- **Given:** Valid `.zip` (`Stored` and `Deflate`) and `.tar.zst` archives plus a malformed archive containing `../escape` path traversal entries.
- **When:** Mounted via `ZipFrozenLower` / `TarFrozenLower` under `FrozenLowerOverlay`, files are read and partially overwritten in the upper branch; the traversal archive is opened.
- **Then:** Valid archive contents read cleanly and CoW upper edits leave the archive unmodified; path-escaping entries are rejected (`INV-012`).

### 4. External NFSv3 Client & OS-Mounted NFS/SMB Fail-Closed Probing (`ST-012`)
- **Given:** A loopback `NfsV3Server` exposing a UVFS volume and a non-existent/unmounted OS SMB/NFS path.
- **When:** `NfsV3Client` mounts the loopback endpoint as `FrozenLower` / `BlobStore` and performs stat/readdir/read/write verification; `ExternalMountBackend` probes the unavailable OS path.
- **Then:** `NfsV3Client` passes end-to-end read/write verification over loopback TCP, while `ExternalMountBackend` fails closed with `FsError::CapabilityUnsupported` (`INV-025`).

### 5. Segment Compression & Same-Security-Domain Dedup Security Guard
- **Given:** Two `SecurityDomainId` tenants in one `StoragePool`, compressible repetitive blobs, incompressible random blobs, and a `FullEncryption` profile.
- **When:** Writing identical compressible payloads within `Domain A` vs `Domain B`, writing random payloads, and attempting dedup under `FullEncryption` (default vs explicit opt-in).
- **Then:** Repetitive blobs compress with measurable ratio while random blobs skip compression automatically; identical payloads dedup within `Domain A` without sharing physical blobs across `Domain B`; `FullEncryption` keeps dedup off by default and emits an `AuditEvent` warning when explicitly opted in; GC `Retired -> Reclaimable` never resurrects deleted refs (`INV-022`).

### 6. Hot/Cold Tiering with Concurrent `ReaderPin` Protection (`INV-022`, `INV-023`)
- **Given:** A `TieredBlobStore` pairing local `PackSegmentStore` (hot) and `OpenDalBlobStore` (cold) with a low hot watermark.
- **When:** A reader holds an active `ReaderPin` on a hot blob while background tiering demotes that blob to cold remote storage, updates `LocationGeneration`, and attempts old-segment compaction/reclaim; another cold blob is read back on miss.
- **Then:** The pinned reader completes without corruption, old hot segment reclamation waits until pin release (`INV-022`, `INV-023`), `LocationGeneration` advances atomically, and cold reads transparently repopulate the bounded hot cache.

### 7. Linux `FUSE_PASSTHROUGH` Probing, Eligibility Guard, and `ESTALE` Rollback
- **Given:** A Linux `FuserMount` configured with `FusePassthroughConfig` (`Opportunistic` and `Required` modes) serving unencrypted uncompressed contiguous immutable files alongside encrypted/compressed files.
- **When:** Probing on Linux (<6.9 vs >=6.9), reading eligible vs ineligible files, and executing `Branch` `Rollback` while a passthrough fd is open.
- **Then:** Unsupported kernels gracefully fall back under `Opportunistic` and fail closed under `Required` (`INV-025`); ineligible files stay on the safe user-space path; open-time `INV-021` checks hold; and `Rollback` bumps `BranchEpoch`, invalidates kernel state, and surfaces `ESTALE` on stale handles (`INV-029`).

### 8. `IO-003` Registered Buffer Pool & Bounded Submission Ring (`INV-021`)
- **Given:** A `RegisteredBufferPool` and bounded `IoSubmissionRing` attached to `HandleFastPath` with an active `DualTrackQuota` limit and `BranchEpoch`.
- **When:** Submitting batched reads/writes through registered buffers, exceeding `Exclusive Write Budget` mid-batch, and submitting against a rolled-back handle.
- **Then:** Valid batches execute with reduced buffer copies vs unbuffered paths, over-quota writes fail with `QuotaExceeded` without bypassing `DualTrackQuota`, and stale-epoch submissions fail with `StaleEpoch` (`INV-021`, `INV-029`).

### 9. Custom Metadata Engine Evaluation (`ST-013`) & Quantifiable Stage 6 Exit Gate
- **Given:** The Stage 6 benchmark suite running under identical `Writeback` and `Durable` modes.
- **When:** Executing `ST-013` evaluation (`RouteD` vs `RouteC` vs experimental custom engine) alongside compression, dedup, tiering, remote `.pfs` Range Read, and `IO-003` benchmarks.
- **Then:** `docs/STAGE-6-REPORT.md` and `docs/benchmarks/stage-6/` are emitted with reproducible hardware/software metadata, `BackendCapabilities` conformance matrix, quantifiable compression/dedup/latency/throughput deltas, and a clear `ST-013` **Build vs Defer** decision.

---

## Decisions

- **Choice (Settled):** Use the real `opendal` crate (`s3`, `fs`, `memory`, `http`) behind a bounded runtime bridge in `fs-storage`, verified offline via an in-process S3 mock HTTP server and `FaultInjectionRemoteWrapper`, plus env-gated live S3/MinIO tests; implement `ST-012` via both pure-Rust `NfsV3Client` (verified against loopback `NfsV3Server`) and capability-probed OS-mounted `ExternalMountBackend`.
  - **Reason/source:** Settled Stage 6 clarification decision; [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0010](../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md), [ADR-0017](../adr/0017-stage-6-remote-storage-and-advanced-optimization.md).
- **Choice (Settled):** Implement `IO-003` as cross-platform `RegisteredBufferPool` + bounded batched `IoSubmissionRing` preserving `INV-021` (keeping Linux `io_uring` strictly as a profiling-gated optional seam), and keep `ST-013` as a prototype benchmark evaluation outputting a **Build vs Defer** report against `RouteD` and `RouteC`.
  - **Reason/source:** Settled Stage 6 clarification decision; `CONSTITUTION.md` Article 4.2; [ADR-0008](../adr/0008-freeze-tiered-metadata-engine.md), [ADR-0017](../adr/0017-stage-6-remote-storage-and-advanced-optimization.md).
- **Choice (Settled):** Support `LZ4`/`Zstd` compression with automatic incompressible-data skip and `Compress-then-Encrypt` ordering; scope optional BLAKE3 dedup to `(PoolId, SecurityDomainId)` within one pool and disable it by default under `FullEncryption` (requiring explicit opt-in + `AuditEvent` warning).
  - **Reason/source:** Settled Stage 6 clarification decision; [ADR-0016](../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0017](../adr/0017-stage-6-remote-storage-and-advanced-optimization.md).
- **Choice (Explicit Low-Risk Assumptions):**
  - Implement `ZipFrozenLower` (`Stored`/`Deflate`) and `TarFrozenLower` (`.tar`, `.tar.gz`, `.tar.zst`) behind `FrozenLower` in `crates/fs-storage/src/lower/` (`ST-008`).
  - Abstract `PortableImageLower` over `PfsByteSource` (`LocalFileSource`, `HttpRangeSource`, `OpenDalRangeSource`) with optional persistent verified-block disk caching (`IMG-014`, `IMG-017`).
  - Compose `TieredBlobStore` from local hot `PackSegmentStore` + cold `OpenDalBlobStore` using watermark/access policies and `ReaderPin`/`LocationGeneration` safety (`INV-022`, `INV-023`).
  - Support `Opportunistic` vs `Required` modes on Linux `FUSE_PASSTHROUGH` for contiguous unencrypted uncompressed read-only backing fds.
  - Record quantifiable Stage 6 metrics in `docs/STAGE-6-REPORT.md` and `docs/benchmarks/stage-6/` aligned strictly by durability mode (`BENCHMARK` §1).

---

## Test Plan

- **Remote & Image Verification:** Offline mock S3 HTTP server + `FaultInjectionRemoteWrapper` tests (`INV-003`, `INV-024`), optional env-gated live S3/MinIO E2E tests, compressed + encrypted `.pfs` Range Read and 1-byte tamper tests (`INV-026`, `INV-031`), and Stage 3–5 `.pfs` backward-compatibility tests.
- **Archive & Network Storage Verification:** `ZipFrozenLower` / `TarFrozenLower` + `FrozenLowerOverlay` and traversal rejection tests (`INV-012`), loopback `NfsV3Client` <-> `NfsV3Server` E2E tests, and `ExternalMountBackend` capability-probe fail-closed tests (`INV-025`).
- **Storage Optimization, Passthrough & IO-003 Verification:** Compression ratio & incompressible-skip tests, same-domain vs cross-domain dedup & `FullEncryption` opt-in audit tests, concurrent `ReaderPin` tiering/compaction tests (`INV-022`, `INV-023`), `RegisteredBufferPool`/`IoSubmissionRing` `INV-021`/`INV-029` tests, and WSL2 `archlinux` Linux `FUSE_PASSTHROUGH` capability/eligibility/rollback tests.
- **Stage 6 Exit Gate Benchmarks:** Same-durability comparative benchmarks for `ST-013`, compression, dedup, tiering, remote `.pfs` Range Read, and `IO-003` archived under `docs/benchmarks/stage-6/` and summarized in `docs/STAGE-6-REPORT.md`.

---

## Out of Scope

- Distributed metadata consensus (Raft), distributed lock services, fencing, metadata sharding, and multi-node live cache coherence (Phase 6 / Stage C–D, `CONSTITUTION.md` Article 5.2).
- Cross-tenant or cross-pool global deduplication (`PROJECT` §21 non-goals).
- Replacing production `RouteD`/`RouteC` metadata engines with `ST-013` in Stage 6 without positive Build-gate evidence.
- Mandatory production `io_uring` data path on Linux (`CONSTITUTION.md` Article 4.2) or pure-Rust SMB2/3 wire client implementation (covered via OS-mounted SMB bridge).

---

## Future Evolution

- Advancing from Stage B to Stage C–D (Phase 6) by replacing local `MetadataStore` implementations with remote consensus-backed metadata, distributed leases, and fencing over the preserved `MutationPlan`/`OperationId`/`LocationGeneration` seams.
- Promoting `ST-013` or Linux `io_uring` only if Stage 6 profiling and benchmark artifacts demonstrate clear net gains without regressing tail latency or invariants.
