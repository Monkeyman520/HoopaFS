# T0005: Branch/Snapshot Diff, Persisted 3-Way Staged Merge, and Pluggable Merge Drivers

**Status:** Done
**Track:** Stage 5B (Sync, Merge & Desktop Platform)
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)

## Outcome

`crates/fs-sync` and `fs-storage` metadata persistence deliver structured `Branch`/`Snapshot` Diff (`VER-008`), DAG LCA calculation, persisted interactive `StagedMergeSession` (`VER-010`), and pluggable `MergeDriver` (`VER-011`) execution with strict `INV-016` isolation so unfinished or aborted merges never mutate target `HEAD`.

## Scope & Files

- `Cargo.toml` & `crates/fs-sync/Cargo.toml` — add `crates/fs-sync` workspace member depending on `fs-core`, `fs-storage`, `fs-crypto`, `bytes`, `blake3`, `serde`.
- `crates/fs-storage/src/metadata/{common,memory,route_c,route_d}.rs` & `live_image/` — implement `MetadataStore` multi-parent `publish_merge_commit` and persisted `StagedMergeSession` storage (`put_merge_session`, `get_merge_session`, `list_merge_sessions`, `delete_merge_session`) across active metadata stores.
- `crates/fs-sync/src/diff.rs` — implement `compute_commit_diff` / `compute_branch_diff` (`VER-008`) comparing paths, file kinds, modes, xattrs, symlinks, hardlink targets, and content revisions.
- `crates/fs-sync/src/merge.rs` — implement:
  - Commit DAG Lowest Common Ancestor (LCA) finder;
  - `MergeDriver` trait (`VER-011`) + built-in drivers (`ThreeWayTextMergeDriver`, `OursMergeDriver`, `TheirsMergeDriver`, `BinaryConflictDriver`, and path/extension driver registry);
  - `MergeEngine`: `begin_merge(target_branch, source_commit)` creating a persisted `StagedMergeSession` (auto-merging clean paths and recording `StagedMergeConflict` entries for content/delete-modify/add-add/type-mismatch/dentry collisions without touching target `HEAD`), `resolve_conflict` (manual bytes or driver invocation), `abort_merge`, and `commit_merge` (verifying target `(HEAD, BranchEpoch)` unchanged before publishing an atomic two-parent `CommitNode` + `AuditEvent`).

## Approach

- Stage resolved content in `BlobStore` (`BlobState::Staged` -> `Published` on `commit_merge`) and persist `StagedMergeSession` in `MetadataStore` so sessions survive process restarts cleanly while keeping target `Branch` `HEAD` untouched (`INV-016`) and allowing GC cleanup upon `abort_merge`.
- Validate target `(head_commit, epoch)` optimistically during `commit_merge`; if the target branch advanced or rolled back while a merge was staged, fail cleanly with `FsError::Conflict` / `FsError::StaleEpoch` without corrupting target state.

## Dependencies and Coordination

- **Blocked by:** `T0001`.
- **Blocks:** `T0006`.
- **Coordination risks:** Shares `crates/fs-storage` edits with `T0004`; `T0005` touches only `metadata/` and `MetadataStore` trait impls, avoiding `live_image/` crypto internals.

## Acceptance

- [ ] `cargo test -p fs-sync` verifies `compute_branch_diff` accuracy across created, modified, deleted, renamed, symlink, xattr, and hardlink entries (`VER-008`).
- [ ] Tests verify 3-way merge auto-merges disjoint changes and non-overlapping text hunks, and surfaces conflicts for overlapping text, binary edits, delete/modify, and add/add collisions (`VER-010`).
- [ ] Tests verify pluggable custom `MergeDriver` dispatch by path/extension (`VER-011`).
- [ ] Persistence & `INV-016` tests verify closing/reopening a `StoragePool` mid-conflict preserves `StagedMergeSession`, `abort_merge` discards staged work cleanly, and target `Branch` `HEAD` / files remain unchanged until `commit_merge` succeeds.

## Out of Scope

- Unidirectional sync & delta transfer (`T0006`), bidirectional auto-sync/merge (`SYN-009`/`SYN-010`, P2).
