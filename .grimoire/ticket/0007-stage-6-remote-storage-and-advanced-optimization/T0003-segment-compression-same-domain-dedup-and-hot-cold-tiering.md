# Segment Compression, Same-Domain Deduplication, and Hot/Cold Tiering

**Ticket ID:** T0003
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 5, Req 6), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Implement independent per-blob/per-segment `LZ4`/`Zstd` compression (`Compress-then-Encrypt` with incompressible skip), `(PoolId, SecurityDomainId)`-scoped BLAKE3 content deduplication (disabled by default under `FullEncryption` with explicit opt-in `AuditEvent` warning), and `TieredBlobStore` hot/cold storage tiering preserving `LocationGeneration` and `ReaderPin` invariants (`INV-022`, `INV-023`).

## Affected Surfaces

- `Cargo.toml` & `crates/fs-storage/Cargo.toml`: Add `lz4_flex` and `zstd` workspace dependencies scoped outside `fs-core`.
- `crates/fs-storage/src/blob/codec.rs`: Implement `CompressionCodec` (`LZ4`/`Zstd` framing, automatic incompressible-data skip heuristic, and `Compress-then-Encrypt` composition when combined with `EncryptionPolicy`).
- `crates/fs-storage/src/blob/dedup.rs`: Implement `SecurityDomainDedup` index keyed by `(PoolId, SecurityDomainId, blake3_hash)` keeping `BlobId` decoupled (`ADR-018`), forbidding cross-domain sharing, guarding against `Retired -> Reclaimable` resurrection (`INV-022`), and emitting an `AuditEvent` warning when explicitly opted in under `FullEncryption`.
- `crates/fs-storage/src/blob/tiering.rs`: Implement `TieredBlobStore` wrapping hot `PackSegmentStore` + cold `OpenDalBlobStore` (or `ExternalNetworkBackend`), supporting watermark/access demotion, bounded read-through caching/promotion, and atomic `LocationGeneration` relocation after `ReaderPin` drain (`INV-023`).

## Approach

- Store a self-describing codec envelope in pack/remote blob payloads so compressed, uncompressed-skipped, and legacy Stage 1–5 payloads coexist seamlessly on read.
- Coordinate dedup reference acquisition and GC retirement under the same state-transition exclusion (`INV-022`) so retiring or deleting a blob in one domain never corrupts or resurrects reclaimed objects.
- During hot-to-cold demotion in `TieredBlobStore`, write and verify the cold copy first, atomically update `ObjectRecord` (`LocationGeneration` + tier), and reclaim the hot segment slot only once active `ReaderPin`s targeting the old `LocationGeneration` drain (`INV-023`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (policies & `BackendCapabilities`), `T0002` (`OpenDalBlobStore` cold tier).
- **Blocks:** `T0008` (builder, daemon, CLI integration).
- **Coordination risks:** Align `CompressionAlgorithm` enum/framing conventions with `T0004` so `.pfs` and blob compression share consistent `LZ4`/`Zstd` behavior.

## Acceptance

- [ ] Repetitive payloads achieve measurable compression ratio under `LZ4` and `Zstd`, while random incompressible payloads skip compression without negative expansion; `Compress-then-Encrypt` round-trips cleanly.
- [ ] Identical payloads deduplicate within the same `(PoolId, SecurityDomainId)` and never deduplicate across distinct `SecurityDomainId`s; `FullEncryption` disables dedup by default and emits an `AuditEvent` warning when explicitly opted in.
- [ ] Concurrent `ReaderPin` + tier demotion + compaction tests pass zero-corruption and zero-premature-reclamation checks (`INV-022`, `INV-023`).

## Out of Scope

- Cross-tenant or cross-pool global deduplication (`PROJECT` §21).
