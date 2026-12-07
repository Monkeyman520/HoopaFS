# Prototype H: Remote Simulation, Transaction Caps, and `Unknown` Idempotency

**Ticket ID:** T0009
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Validate distributed-readiness transaction boundaries using a Remote-like Simulated Backend modeling network latency, transaction size/time caps, lease expiration/fencing, and lost-response `Unknown` outcomes resolved idempotently by `OperationId`.

## Affected Surfaces

- `prototypes/Cargo.toml` (register `proto-remote-sim`)
- `prototypes/proto-remote-sim/` (`sim_backend`, `lease_fence`, `idempotency_log`, `tests`)

## Approach

- Implement `RemoteSimBackend` wrapping `TxgCoordinator` (`T0003`) / `MutationPlan` (`T0001`) with configurable RTT/jitter, hard transaction byte and duration caps, partial upload failures, dropped commit responses returning `Unknown`, and time-bounded writer leases with server-side fencing tokens.
- Enforce bounded `MutationPlan` validation rejecting oversized/unbounded transactions and verifying operations do not issue per-path-component round-trips.
- Implement server-side bounded `OperationId` outcome table (`Committed`/`Aborted`/`Conflict` with request digest verification) so client retry after `Unknown` resolves authoritative outcome without re-executing non-idempotent appends or counter increments (`INV-024`).
- Verify stale-lease writers are fenced cleanly, uncommitted/aborted mutations never alter published state, and configuring unsupported durability/capability combinations returns explicit errors (`INV-025`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (`RemoteSimBackend` seam, `MutationPlan`, `OperationId`), `T0003` (Prototype B transaction/conflict model).
- **Blocks:** `T0010` (Freeze Gate).
- **Coordination risks:** Keep `OperationId` status schema clean and bounded in retention size so it informs Phase 1 local/remote boundary design without adding Raft or real networking.

## Acceptance

- [ ] Dropped commit responses returning `Unknown` resolve cleanly via `OperationId` lookup with zero duplicate appends/mutations (`INV-024`), and mismatched request payloads reusing an `OperationId` are rejected.
- [ ] Stale-lease writers are rejected by fencing token validation without corrupting published state, and oversized or expired transactions abort cleanly.
- [ ] Unsupported backend capability requests fail explicitly at configuration/open time (`INV-025`).
- [ ] Latency/overhead telemetry under simulated RTT profiles is recorded in structured JSON + Markdown for `T0010`.

## Out of Scope

- Raft consensus, real RPC servers, distributed lock managers, multi-shard 2PC, or S3/OpenDAL network clients.
