# Stage 3 & P0 Closure Exit Gate: Three-Platform, Multi-Git, and Adversarial Suite

**Ticket ID:** T0007
**Source:** [0004-stage-3-portable-image-and-cross-platform-p0.md](../../spec/0004-stage-3-portable-image-and-cross-platform-p0.md)
**Status:** Done

## Goal

Deliver the Stage 3 & P0 closure automated exit-gate suite verifying `INV-014`, `INV-018`, `INV-026`, `INV-031`, lossless multi-Git workspace carry/restore, adversarial `.pfs` input rejection, `NativeBackup` integrity, and full P0 behavioral consistency across **Windows** (native host), **Linux** (WSL2 `archlinux` including real `Linux FUSE`), and **macOS** (deterministic portability/normalization simulation matrix).

## Affected Surfaces

- `tests/Cargo.toml`, `tests/stage3_exit_gate/main.rs` (plus additions to `tests/conformance/` or `tests/recovery/` if aligned with Stage 1–2 layout) — end-to-end Stage 3 & P0 closure tests.
- `crates/fs-image/tests/` — focused integration tests if helpful for crate-level verification.

## Approach

- Implement end-to-end test scenarios matching `spec/0004` (`End-to-End Tests`):
  1. Multi-granularity `.pfs` export (`Snapshot`, `Branch`, `Volume`, `Pool`, `Workspace`, `Directory`) + cross-backend atomic restore (`Pack`, `LocalDir`, `DualRegion`, `RedbSingleFile`, `Memory`) + mid-restore failure atomicity (`INV-014`).
  2. Cold `Lazy Mount` (`0` unread data bytes read) + random `64 KiB` Merkle $O(\log N)$ verification + adversarial rejection (1-byte block tamper, unknown `incompat_features`, `../` traversal, length bomb, truncated file, bad CRC32C/footer) (`INV-026`, `INV-031`).
  3. `PortableImage + Writable Overlay` via `fs-server` (`MCP`, `HTTP`, and WSL2 `archlinux` `Linux FUSE`) verifying `Extent Copy-up`, read-only `.pfs` write rejection, cross-protocol `INV-013` visibility, and `BranchEpoch` `ESTALE` rollback (`INV-029`).
  4. `NativeBackup` create/verify/restore/corrupt-reject across all 4 persistent backend layouts (`IMG-009`, `INV-014`).
  5. Real multi-Git workspace carry/restore (`git init`, commits, dirty edits, untracked files, symlinks, `0o755` executable scripts verified via real `git status` / `git log` / `git diff`) plus external Git dependency fixtures (`worktree`, `alternates`, LFS, external submodules) under default and `strict_git` modes.
  6. Three-platform `PortabilityProfile` (`Native` vs `Portable`) and Core/Memory/Pack/LiveImage/PortableImage behavioral parity matrix covering Windows, Linux (WSL2), and simulated macOS APFS NFD/case-insensitive targets (`INV-018`, `INV-025`).
- Run `cargo test --workspace` on Windows AND inside WSL2 `archlinux` (including ignored/kernel FUSE & sandbox exit-gate tests) to confirm Stage 1, Stage 2, and Stage 3 P0 suites are 100% green.

## Dependencies and Coordination

- **Blocked by:** `T0006` (requires full `fs-image`, `fs-cli`, and `fs-server` integration).
- **Blocks:** none (closes Stage 3 and P0).
- **Coordination risks:** None; test-only ticket running after all production crates compile and integrate.

## Acceptance

- [x] Stage 3 exit gate passes `INV-014`, `INV-018`, `INV-026`, and `INV-031` cleanly, rejecting every tampered/malformed `.pfs` and corrupted `NativeBackup` input fail-closed.
- [x] Real multi-Git repositories round-trip via `.pfs` across `StoragePool` and host directories with identical `git status`, `git log`, `git diff`, symlinks, and executable permissions; external Git dependency diagnostics (`worktree`, `alternates`, LFS, external submodules) pass default & `strict_git` assertions.
- [x] Native **Windows** `cargo test --workspace` and **WSL2 `archlinux` Linux** `cargo test --workspace` (including real kernel FUSE over `.pfs` `Lazy Mount` & `.pfs + Writable Overlay`) pass without regressions across Stage 1–3 suites.
- [x] Cross-platform `PortabilityProfile` simulation matrix verifies Linux, macOS (NFD/case-insensitive), and Windows (reserved names/chars/trailing dot-space/symlinks) with zero silent data loss (`INV-018`).

## Out of Scope

- Native macOS CI runner execution (`macFUSE`) and Windows `WinFsp` kernel mount tests (P1).
