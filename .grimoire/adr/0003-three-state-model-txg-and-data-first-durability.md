# Three-State Model, TXG Barriers, Capability Honesty, and Data-First Durability

**Status:** Accepted
**Date:** 2026-12-07

## Context

Conflating runtime working state with durable recovery roots and published DAG commits causes either severe write amplification (creating DAG commits on every `write`) or crash-consistency bugs (exposing unpersisted blob references in durable metadata). Likewise, silent durability downgrades or blind retries on ambiguous commit results (`Unknown`) break data integrity (`INV-003`, `INV-010`, `INV-020`, `INV-024`, `INV-025`; v0.3 ADR-023, ADR-024, ADR-042, ADR-043, ADR-045, ADR-052, ADR-053, ADR-059, ADR-060; CONSTITUTION Articles 2 & 3).

## Decision

1. **Three-State & Identity Separation:** Separate `ActiveState` (`Runtime Revision`, per-Branch mutable view) from `DurableState` (`Durable Revision`, crash-recoverable prefix) and `PublishedState` (`Commit ID`, immutable Commit DAG node). Keep `Inode ID / Generation`, `Content Revision`, `LocationGeneration`, and cross-device `Logical Lineage ID` distinct.
2. **POSIX Writeback + Explicit `fsync` with TXG:** Adopt `POSIX Writeback + Explicit Fsync`. Physical persistence advances monotonically through Transaction Groups (`Open` -> `Quiescing` -> `Syncing` -> `Committed`/`Failed` -> `Retired`). `fsync` captures all prior accepted writes and dependencies on the branch and waits for a recoverable prefix; `Snapshot` is durable by default (except volatile memory pools).
3. **Data-First, Metadata-Second vs Shared Transaction Domain:** External stores (`Pack` / `Directory` / remote) MUST follow `Data First, Metadata Commit Last`: allocate a non-reusable `Blob ID` under `Staged` protection, flush data and required directory metadata, then commit metadata references atomically (`INV-003`). Single-file DB backends MAY use a `Shared Transaction Domain` to commit data and metadata in one physical transaction. Orphan blobs are allowed and GC-reclaimed; dangling durable pointers are forbidden.
4. **Capability Honesty & `Unknown` Idempotency:** Backends declare explicit `Capability` contracts; configuring durability on a volatile memory backend MUST be rejected (`INV-025`). Transaction outcomes distinguish `Committed`, `Aborted`, `Conflict`, and `Unknown`; on `Unknown`, callers MUST query authority status by `Operation ID` rather than blindly retrying non-idempotent mutations (`INV-024`).

## Consequences

- Protects crash consistency without forcing `fsync` or DAG commit creation on every `write` syscall.
- Aligns local and future remote transaction semantics around bounded `MutationPlan` + `Operation ID` verification.
- Requires Stage 0 Prototypes B, F, and H to validate TXG barriers, power-loss drop/reorder survival, and `Unknown` idempotency.
