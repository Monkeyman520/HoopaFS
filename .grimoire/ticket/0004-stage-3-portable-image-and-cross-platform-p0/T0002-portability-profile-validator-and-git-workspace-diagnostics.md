# `PortabilityProfile` Validator and `GitWorkspaceDiagnostics`

**Ticket ID:** T0002
**Source:** [0004-stage-3-portable-image-and-cross-platform-p0.md](../../spec/0004-stage-3-portable-image-and-cross-platform-p0.md)
**Status:** Done

## Goal

Implement strict fail-closed cross-platform `PortabilityProfile` validation (`INV-018`) and `GitWorkspaceDiagnostics` in `crates/fs-image` so `.pfs` export, inspection, and host-directory restoration never silently lose or mangle filenames, symlinks, executable bits, or external Git dependencies across Linux, macOS, and Windows.

## Affected Surfaces

- `crates/fs-image/src/portability.rs` — cross-platform entry/tree validation for `PortabilityProfile::Portable` and `PortabilityProfile::Native`, including Unicode NFC/NFD normalization collision detection, case-insensitive sibling collisions, Windows reserved device names, forbidden characters, trailing dot/space, control characters, and target host capability checks (e.g., symlink support).
- `crates/fs-image/src/git_diag.rs` — Git repository verifier and external-dependency diagnostic scanner (`GitWorkspaceDiagnostics`) with default report mode and opt-in `strict_git` fail-closed mode.
- `crates/fs-image/src/lib.rs` — export `portability` and `git_diag` types cleanly.

## Approach

- Implement deterministic Unicode NFC/NFD comparison (so macOS APFS NFD vs Linux/Windows NFC sibling collisions like `café.txt` are detected identically on all host OSes) alongside the Windows reserved-name, forbidden-character, trailing-dot/space, and case-collision rules already established in `crates/fs-core/src/isolation/namespace.rs`.
- Distinguish internal HoopaFS/`.pfs` preservation from host-OS directory projection:
  - `Portable` mode rejects any cross-platform violation upfront during export, verification, or restore.
  - `Native` mode permits OS-native entries inside HoopaFS/`.pfs`, but validates target host rules before writing to a host directory and fails closed with structured `PortabilityDiagnostic` records if any entry would collide or lose fidelity (e.g., case collision on Windows/macOS, Windows reserved name, or missing symlink capability on Windows).
- Scan logical `.git` / `.gitmodules` / `.gitattributes` entries to inventory self-contained Git repositories and flag external dependencies: Git `worktree` `.git` files (`gitdir:`) or `commondir`, `.git/objects/info/alternates`, Git LFS pointers (`version https://git-lfs.github.com/spec/v1`) or `.gitattributes` `filter=lfs`, and external-path `.gitmodules` URLs/paths.

## Dependencies and Coordination

- **Blocked by:** `T0001` (needs `crates/fs-image` crate and manifest/entry types).
- **Blocks:** `T0003` (export and restore invoke portability & Git diagnostics before writing targets).
- **Coordination risks:** Minimal; isolated to `portability.rs` and `git_diag.rs` inside `crates/fs-image`.

## Acceptance

- [x] `PortabilityProfile::Portable` rejects case-insensitive collisions, NFC/NFD collisions, Windows reserved names, forbidden chars, trailing dot/space, and control chars with structured `PortabilityDiagnostic`s (`INV-018`).
- [x] `PortabilityProfile::Native` preserves OS-native entries inside `.pfs` manifests while failing closed with zero silent overwrites or skipped entries when targeting an incompatible host directory (`INV-018`).
- [x] `GitWorkspaceDiagnostics` accurately identifies self-contained multi-Git repositories and flags `worktree`, `alternates`, LFS pointers/filters, and external submodules, failing cleanly when `strict_git` is enabled.
- [x] Unit tests cover simulated Linux, macOS (APFS case-insensitive + NFD), and Windows host target profiles deterministically on any host OS.

## Out of Scope

- `PortabilityProfile::Mapped` lossy filename remapping (P1).
