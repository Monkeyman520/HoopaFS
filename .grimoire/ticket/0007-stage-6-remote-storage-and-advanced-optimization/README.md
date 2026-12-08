# Stage 6: Remote Object Storage and Advanced Storage Optimization (Phase 5 · Stage B)

**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Ticket folder:** `.grimoire/ticket/0007-stage-6-remote-storage-and-advanced-optimization/`

## Overview

Decomposes Stage 6 (`Phase 5 · 演进过渡`, distributed evolution **Stage B: Standalone + Remote Blob + Cache**) into independently verifiable vertical and enabling slices:
- Unified `BackendCapabilities` and pure Stage 6 contracts in `fs-core` without introducing runtime, OpenDAL, codec, or OS mount dependencies (`ADR-0001`).
- Real `Apache OpenDAL` remote blob backend (`ST-009`, `ST-010`) with bounded local cache, offline S3 mock HTTP server, `FaultInjectionRemoteWrapper` (`INV-024`), and env-gated live S3/MinIO verification.
- Remote `.pfs` Range Read (`IMG-014`, `IMG-017`) with $O(\log N)$ BLAKE3 Merkle verification (`INV-026`, `INV-031`) and `LZ4`/`Zstd` `.pfs` compression (`IMG-011`, `FEATURE_P1_COMPRESSED`).
- ZIP/TAR read-only `FrozenLower` sources (`ST-008`) and external NFS/SMB access (`ST-012`: pure-Rust `NfsV3Client` + OS-mounted `ExternalMountBackend`).
- Independent segment compression (`LZ4`/`Zstd`, `Compress-then-Encrypt`), same-security-domain optional deduplication (`(PoolId, SecurityDomainId)`, disabled by default under `FullEncryption` with opt-in `AuditEvent` warning), and `TieredBlobStore` hot/cold tiering (`INV-022`, `INV-023`).
- Linux 6.9+ read-only `FUSE_PASSTHROUGH` (`INV-021`, `INV-025`, `INV-029`) and cross-platform `IO-003` (`RegisteredBufferPool` + bounded `IoSubmissionRing` + profiling-gated `io_uring` seam).
- Isolated `ST-013` custom metadata engine prototype evaluation (`RouteD`/`RouteC` comparative Build-vs-Defer report) and quantifiable Stage 6 Exit Gate (`docs/STAGE-6-REPORT.md` & `docs/benchmarks/stage-6/`).

Single-authoritative local metadata remains enforced throughout Stage B; distributed metadata consensus, leases, fencing, and sharding stay out of scope (`CONSTITUTION.md` Article 5.2).

## Delivery Surfaces

- **Core Contracts (`crates/fs-core`):** `BackendCapabilities`, `FilesystemProfile` Stage 6 validation, `CompressionPolicy`, `DedupPolicy`, `SecurityDomainId`, `TieringPolicy`, `RegisteredBufferPool`/`IoSubmissionRing`, and `FusePassthroughMode`.
- **Storage Engine (`crates/fs-storage`):** `OpenDalBlobStore`, `RemoteRuntimeBridge`, S3 mock & `FaultInjectionRemoteWrapper`, `CompressionCodec`, `SecurityDomainDedup`, `TieredBlobStore`, `ZipFrozenLower`, `TarFrozenLower`, `ExternalMountBackend`, `NfsV3Client` adapter, and `builder` wiring.
- **Portable Images (`crates/fs-image`):** `PfsByteSource` (`LocalFileSource`, `HttpRangeSource`, `OpenDalRangeSource`), optional persistent verified-block disk cache, and `FEATURE_P1_COMPRESSED` (`LZ4`/`Zstd`) codec.
- **Platform & Network (`crates/fs-platform`):** Reusable `nfs` XDR/RPC client transport (`NfsV3Client`) and Linux 6.9+ `FUSE_PASSTHROUGH` kernel probe, eligibility checks, and rollback invalidation.
- **Daemon & CLI (`crates/fs-server`, `crates/fs-cli`):** HTTP/MCP & CLI exposure for remote/tiered/compressed/deduped pools, remote `.pfs`, ZIP/TAR/NFS/SMB mounts, `FUSE_PASSTHROUGH`, and `IO-003` telemetry.
- **Evaluation & Gate (`prototypes/`, `tests/`, `docs/`):** `ST-013` prototype & comparative benchmark, Stage 6 Exit Gate suite, `docs/STAGE-6-REPORT.md`, and `docs/benchmarks/stage-6/`.

## Dependencies

| Producer | Consumer | Why consumer cannot proceed first |
| :--- | :--- | :--- |
| T0001 | T0002 | `OpenDalBlobStore` and fault harness implement `fs-core` Stage 6 `BackendCapabilities`, `OperationId`, and `BlobStore` capability contracts |
| T0001 | T0004 | `PfsByteSource` and `FEATURE_P1_COMPRESSED` depend on `fs-core` `CompressionPolicy`, `BackendCapabilities`, and `FormatHeader` contracts |
| T0001 | T0005 | `ZipFrozenLower`, `TarFrozenLower`, `NfsV3Client`, and `ExternalMountBackend` depend on Stage 6 `BackendCapabilities` and `FrozenLower`/`BlobStore` contracts |
| T0001 | T0006 | `FUSE_PASSTHROUGH` and `IO-003` implement `fs-core` `RegisteredBufferPool`, `IoSubmissionRing`, and `FusePassthroughConfig` seams |
| T0001 | T0007 | `ST-013` evaluation harness benchmarks against frozen `MetadataStore` and `BackendCapabilities` contracts |
| T0002 | T0003 | `TieredBlobStore` wraps `OpenDalBlobStore` (cold tier) alongside `PackSegmentStore` (hot tier) and shares remote fault/capability semantics |
| T0002 | T0004 | `OpenDalRangeSource` depends on `OpenDalBlobStore` / `RemoteRuntimeBridge` and offline mock S3 / OpenDAL test fixtures |
| T0003, T0004, T0005, T0006 | T0008 | `fs-server` and `fs-cli` expose unified Stage 6 configuration, endpoints, and commands over all delivered storage/image/archive/IO backends |
| T0007, T0008 | T0009 | Stage 6 Exit Gate aggregates `ST-013` Build-vs-Defer outputs plus end-to-end backend, capability, and benchmark evidence into `docs/STAGE-6-REPORT.md` |

## Coordination

| Tickets | Risk | Strategy |
| :--- | :--- | :--- |
| T0002, T0003, T0004, T0005 | Concurrent edits to workspace `Cargo.toml` and `crates/fs-storage/Cargo.toml` / `src/lib.rs` | `T0001` settles core module exports first; declare new workspace dependencies cleanly in `T0002`/`T0003`/`T0004`/`T0005` within disjoint submodules (`blob/`, `lower/`, `builder.rs`) and reconcile `lib.rs` exports in `T0008` |
| T0005, T0006 | Both touch `crates/fs-platform` (`nfs/` vs `fuse/`) | `T0005` owns `crates/fs-platform/src/nfs/` client transport exports; `T0006` owns `crates/fs-platform/src/fuse/` passthrough & `IO-003` hooks |
| T0003, T0004 | Shared `LZ4`/`Zstd` codec conventions and `Compress-then-Encrypt` invariants | Align codec header/framing tags in `T0001` (`fs-core` `CompressionAlgorithm` enum) before `T0003` and `T0004` execute in parallel |

## Recommended Order

1. **Wave 0 (`T0001`):** Land shared `fs-core` Stage 6 contracts (`BackendCapabilities`, `CompressionPolicy`, `DedupPolicy`, `SecurityDomainId`, `TieringPolicy`, `RegisteredBufferPool`, `IoSubmissionRing`, `FusePassthroughMode`) with zero external runtime/codec dependencies.
2. **Parallel Wave 1 (`T0002` || `T0005` || `T0006` || `T0007`):**
   - `T0002`: `OpenDalBlobStore`, bounded read cache, offline S3 mock HTTP server, and `FaultInjectionRemoteWrapper`.
   - `T0005`: `ZipFrozenLower`, `TarFrozenLower`, pure-Rust `NfsV3Client`, and capability-probed `ExternalMountBackend`.
   - `T0006`: Linux 6.9+ `FUSE_PASSTHROUGH` and cross-platform `IO-003` `RegisteredBufferPool` + `IoSubmissionRing` (+ optional profiling-gated `io_uring` seam).
   - `T0007`: `ST-013` experimental `MetadataStore` prototype & comparative benchmark (`RouteD` vs `RouteC` vs `ST-013`).
3. **Parallel Wave 2 (`T0003` || `T0004`):**
   - `T0003`: Per-segment `LZ4`/`Zstd` compression (`Compress-then-Encrypt`), same-security-domain dedup (`AuditEvent` warning on encrypted opt-in), and `TieredBlobStore`.
   - `T0004`: `FEATURE_P1_COMPRESSED` `.pfs` codec and `PfsByteSource` (`LocalFileSource`, `HttpRangeSource`, `OpenDalRangeSource`) with $O(\log N)$ Merkle Range Read.
4. **Wave 3 (`T0008`):** Integrate `fs-storage::builder`, `fs-server` (HTTP/MCP), and `fs-cli`.
5. **Wave 4 (`T0009`):** Execute Stage 6 Exit Gate capability conformance, invariant suite, and publish `docs/STAGE-6-REPORT.md` + `docs/benchmarks/stage-6/`.

## Ticket Index

| Ticket | Status | Track | File | Outcome |
| :--- | :--- | :--- | :--- | :--- |
| T0001 | Done | Shared | [T0001-core-stage6-capabilities-compression-dedup-tiering-and-io-seams.md](./T0001-core-stage6-capabilities-compression-dedup-tiering-and-io-seams.md) | `fs-core` Stage 6 `BackendCapabilities`, compression/dedup/tiering policies, `IO-003` buffer/ring contracts, and `FUSE_PASSTHROUGH` config |
| T0002 | Done | 6A Remote | [T0002-opendal-s3-remote-blob-store-cache-and-fault-harness.md](./T0002-opendal-s3-remote-blob-store-cache-and-fault-harness.md) | `OpenDalBlobStore` (`s3`/`fs`/`memory`/`http`), bounded read cache, offline mock S3 server, and `FaultInjectionRemoteWrapper` (`INV-024`) |
| T0003 | Done | 6B Storage Opt | [T0003-segment-compression-same-domain-dedup-and-hot-cold-tiering.md](./T0003-segment-compression-same-domain-dedup-and-hot-cold-tiering.md) | `LZ4`/`Zstd` segment compression (`Compress-then-Encrypt`), same-domain dedup (`INV-022`), and `TieredBlobStore` (`INV-023`) |
| T0004 | Done | 6A Image | [T0004-compressed-pfs-and-remote-merkle-range-read.md](./T0004-compressed-pfs-and-remote-merkle-range-read.md) | `FEATURE_P1_COMPRESSED` `.pfs` codec (`IMG-011`) and `PfsByteSource` Range Read + $O(\log N)$ Merkle verification (`IMG-014`, `IMG-017`) |
| T0005 | Done | 6A Archive/Net | [T0005-zip-tar-archive-lowers-and-nfs-smb-external-backends.md](./T0005-zip-tar-archive-lowers-and-nfs-smb-external-backends.md) | `ZipFrozenLower`/`TarFrozenLower` (`ST-008`), pure-Rust `NfsV3Client`, and capability-probed `ExternalMountBackend` (`ST-012`) |
| T0006 | Done | 6B IO/FUSE | [T0006-linux-fuse-passthrough-and-registered-buffer-io-ring.md](./T0006-linux-fuse-passthrough-and-registered-buffer-io-ring.md) | Linux 6.9+ `FUSE_PASSTHROUGH` (`INV-025`, `INV-029`) and cross-platform `RegisteredBufferPool` + `IoSubmissionRing` (`IO-003`, `INV-021`) |
| T0007 | Done | 6B Eval | [T0007-custom-metadata-engine-evaluation-prototype-st013.md](./T0007-custom-metadata-engine-evaluation-prototype-st013.md) | Isolated `ST-013` `MetadataStore` evaluation prototype and same-durability comparative Build-vs-Defer benchmark |
| T0008 | Done | Converge | [T0008-daemon-http-mcp-and-cli-stage6-integration.md](./T0008-daemon-http-mcp-and-cli-stage6-integration.md) | `fs-storage::builder`, `fs-server` (HTTP/MCP), and `fs-cli` Stage 6 integration with Stage 0–5 non-regression |
| T0009 | Done | Exit Gate | [T0009-stage-6-exit-gate-capability-conformance-and-benchmark-report.md](./T0009-stage-6-exit-gate-capability-conformance-and-benchmark-report.md) | Stage 6 Exit Gate suite, `BackendCapabilities` conformance matrix, `docs/STAGE-6-REPORT.md`, and `docs/benchmarks/stage-6/` |
