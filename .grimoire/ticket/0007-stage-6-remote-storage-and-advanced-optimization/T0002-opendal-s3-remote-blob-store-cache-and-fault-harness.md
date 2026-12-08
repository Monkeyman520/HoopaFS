# OpenDAL / S3 Remote Blob Store, Bounded Cache, and Fault Harness

**Ticket ID:** T0002
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 2), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Deliver `OpenDalBlobStore` (`ST-009`, `ST-010`, Stage B) in `crates/fs-storage` using the real `opendal` crate (`s3`, `fs`, `memory`, `http`) behind a bounded internal async runtime bridge, complete with bounded local read caching, `Data-First` + `OperationId` idempotency (`INV-003`, `INV-024`), an offline in-process S3 mock HTTP server, and `FaultInjectionRemoteWrapper`.

## Affected Surfaces

- `Cargo.toml` & `crates/fs-storage/Cargo.toml`: Add `opendal` (enabling `services-s3`, `services-fs`, `services-memory`, `services-http`) and bounded runtime dependencies scoped strictly to `fs-storage`.
- `crates/fs-storage/src/blob/opendal.rs` (and `blob/mod.rs`): Implement `OpenDalBlobStore` implementing `BlobStore`, `RemoteRuntimeBridge` (bounded Tokio handle/executor for sync `BlobStore` callers per `CONSTITUTION.md` Article 1.5), range reads (`read_blob_range`), `sync_staged`, and bounded local verified read cache.
- `crates/fs-storage/src/fault.rs` & `crates/fs-storage/tests/`: Add `FaultInjectionRemoteWrapper` (configurable 10–100 ms latency, transient HTTP/network failures, and `Unknown` commit outcomes per `INV-024`) and an in-process S3-compatible mock HTTP server for deterministic offline CI tests, plus optional env-gated live S3/MinIO E2E tests.

## Approach

- Map each `BlobId` / object key deterministically under a configured pool prefix; write and verify object data remotely during `write_blob` / `sync_staged` before metadata commits (`INV-003`), supporting `OperationId` status lookup when an upload/commit returns `Unknown` (`INV-024`).
- Declare accurate `BackendCapabilities` (`supports_remote_blob: true`, `supports_range_read: true`, `shared_transaction_domain: false`, honest durability mode) so `FilesystemProfile::RemoteWorkspace` validates cleanly (`INV-025`).
- Keep live S3/MinIO integration tests cleanly gated by environment variables (e.g., `HOOPA_TEST_S3_ENDPOINT`) while running full mock S3 + `FaultInjectionRemoteWrapper` suites unconditionally offline.

## Dependencies and Coordination

- **Blocked by:** `T0001` (requires `BackendCapabilities` remote flags and `OperationId` contracts).
- **Blocks:** `T0003` (`TieredBlobStore` cold tier), `T0004` (`OpenDalRangeSource` for remote `.pfs`).
- **Coordination risks:** Shared `crates/fs-storage/Cargo.toml` and `src/lib.rs` with `T0003`/`T0005`; isolate implementation under `crates/fs-storage/src/blob/opendal.rs`.

## Acceptance

- [ ] `OpenDalBlobStore` passes `BlobStore` conformance tests over `memory`, `fs`, and mock `s3` HTTP endpoints offline.
- [ ] `FaultInjectionRemoteWrapper` verifies 10–100 ms latency tolerance, transient retry recovery, zero orphan metadata references (`INV-003`), and idempotent `Unknown` commit resolution via `OperationId` (`INV-024`).
- [ ] Local bounded cache hits measurably reduce mock S3 `GET` requests on repeated reads; optional env-gated live S3 test compiles cleanly and skips honestly when unconfigured.

## Out of Scope

- Compression, deduplication, and hot/cold tiering logic (owned by `T0003`) and remote `.pfs` mounting (owned by `T0004`).
