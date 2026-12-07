# Core Architecture, Domain Boundaries, and Hybrid Runtime

**Status:** Accepted
**Date:** 2026-12-07

## Context

HoopaFS (baseline codename UVFS) targets embedded Rust library usage (`Filesystem SDK`) and standalone multi-protocol serving (`Filesystem Server` for CLI, MCP, Linux FUSE, and HTTP), while preserving clean boundaries for future distributed evolution (v0.3 ADR-001–006, ADR-008, ADR-012, ADR-033, ADR-034; CONSTITUTION Article 1).

If core filesystem logic couples directly to specific storage crates (`redb`, `SQLite`, `OpenDAL`), network/protocol frameworks (`Axum`, `rmcp`, `fuser`), or per-workspace thread pools, embedded usage becomes impossible and multi-protocol cache coherence breaks. Merging `Volume`, `Branch`, and `Workspace` into one entity also blurs filesystem semantics, CoW write isolation, and access policy boundaries.

## Decision

1. **Library-first + Modular Monolith + Cargo Workspace:** `fs-core` MUST remain embeddable without Daemon, HTTP, MCP, or FUSE, and local operations MUST NOT require RPC.
2. **Strict Dependency Direction:** `fs-core` defines stable trait contracts (Metadata Store, Blob Store, Provider, Crypto/Key Provider, Mount Adapter) and MUST NOT depend on `redb`, `SQLite`, `OpenDAL`, `Axum`, `rmcp`, or `fuser`. Concrete backends and adapters live in separate crates and are statically wired by `fs-cli` / `fs-server`. No cyclic crate dependencies or dynamic Rust ABI plugin systems are permitted.
3. **Single Authoritative Pool Writer:** Each persistent `StoragePool` in standalone mode is written and cache-coordinated by one authoritative Core instance shared across all controlled access protocols. Multiple processes MUST NOT open and write the underlying metadata database concurrently.
4. **Domain Model Separation:** `Volume` (filesystem semantics), `Branch` (writable CoW version view), and `Workspace` (namespace, capabilities, dual-track quota, lifecycle) remain distinct objects; sharing a `Volume` without an independent `Branch` does not provide CoW write isolation.
5. **Hybrid Runtime Discipline:** Sync fast paths (memory/cache hits) MUST NOT force a `Tokio` dependency; async protocol layers MUST offload blocking DB/local IO to a bounded blocking pool; per-workspace/session thread pools are forbidden; all queues, caches, and maintenance tasks MUST enforce explicit bounds.

## Consequences

- Enables embedded SDK and multi-protocol Daemon to share one cache and invariant enforcement layer (`INV-013`).
- Prevents premature distributed consensus/locking complexity while keeping traits replaceable for Stage B/C/D evolution.
- Constrains single-node standalone write scaling to one Core writer per `StoragePool`, making Stage 0 concurrency validation (Prototype B) mandatory.
