# ZIP/TAR Archive Lowers (`ST-008`) and NFS/SMB External Backends (`ST-012`)

**Ticket ID:** T0005
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 4), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Deliver read-only ZIP/TAR archive sources (`ZipFrozenLower` and `TarFrozenLower`, `ST-008`) composable with `FrozenLowerOverlay`, plus external NFS/SMB access (`ST-012`) via both a pure-Rust `NfsV3Client` (reusing `crates/fs-platform/src/nfs` XDR/RPC definitions against loopback `NfsV3Server`) and a capability-probed OS-mounted NFS/SMB bridge (`ExternalMountBackend`).

## Affected Surfaces

- `Cargo.toml`, `crates/fs-storage/Cargo.toml`, `crates/fs-platform/Cargo.toml`: Add archive parsing crates (`zip`, `tar`, `flate2`/`zstd`) scoped outside `fs-core`.
- `crates/fs-storage/src/lower/zip.rs` & `tar.rs` (and `lower/mod.rs`): Implement `ZipFrozenLower` (`Stored`/`Deflate`) and `TarFrozenLower` (`.tar`, `.tar.gz`, `.tar.zst`) implementing `FrozenLower`, building an in-memory normalized directory/inode index at mount time and rejecting path traversal (`..` / absolute escape) entries (`INV-012`).
- `crates/fs-platform/src/nfs/`: Expose reusable client-side XDR/RPC framing and implement `NfsV3Client` (`NULL`, `GETATTR`, `LOOKUP`, `READDIRPLUS`/`READDIR`, `READ`, `WRITE`, `CREATE`, `REMOVE`, `MKDIR`, `COMMIT`) adapting onto `FrozenLower` and `BlobStore`.
- `crates/fs-storage/src/blob/external_mount.rs` & `lower/`: Implement `ExternalMountBackend` for OS-mounted NFS/SMB shares (Windows UNC `\\server\share`, Linux/macOS `mount -t nfs|cifs`) with upfront OS mount/filesystem probing, conservative durability declaration, and fail-closed `FsError::CapabilityUnsupported` (`INV-025`).

## Approach

- Normalize archive paths into deterministic `InodeId`s (`ROOT_INODE_ID = 1`) with read-only permissions, symlink target fidelity, and `FrozenLower::read_range` offset slicing (or bounded cached decompression for compressed streams).
- Verify `NfsV3Client` end-to-end across TCP loopback against `fs-platform`'s existing `NfsV3Server` (`crates/fs-platform/src/nfs/server.rs`) without requiring kernel NFS mounts or root privileges.
- Probe OS mount points honestly in `ExternalMountBackend`: report `CapabilityUnsupported` when unmounted or lacking declared capabilities rather than silently falling back to plain local semantics (`INV-025`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (Stage 6 `BackendCapabilities` contracts).
- **Blocks:** `T0008` (daemon/CLI mount & backend wiring).
- **Coordination risks:** Coordinate `crates/fs-platform/src/nfs/` edits cleanly away from `T0006` (`fuse/`).

## Acceptance

- [ ] `ZipFrozenLower` (`Stored`/`Deflate`) and `TarFrozenLower` (`.tar`, `.tar.gz`, `.tar.zst`) mount read-only, compose with `FrozenLowerOverlay` CoW writes, and reject `../` path-traversal archive entries (`INV-012`).
- [ ] `NfsV3Client` passes end-to-end `FrozenLower` and `BlobStore` operations over loopback TCP against `NfsV3Server`.
- [ ] `ExternalMountBackend` validates real local/mounted directories honestly and fails closed with `FsError::CapabilityUnsupported` on unavailable/unmounted NFS/SMB paths (`INV-025`).

## Out of Scope

- Pure-Rust SMB2/3 wire protocol implementation (covered via OS-mounted SMB UNC/`cifs` bridge).
