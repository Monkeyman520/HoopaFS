# Context

## Concepts

### HoopaFS
- **Definition:** A cross-platform, high-performance, isolated, recoverable, versioned, and portable universal filesystem engine implemented in Rust; `UVFS` serves as the temporary baseline codename while `HoopaFS` is the repository and engineering name.
- **Synonyms:** UVFS

### StoragePool
- **Definition:** The unit managing the authoritative metadata database or WAL, physical data backend, physical capacity reserves (`Metadata Reserve`, `Maintenance Reserve`, `Emergency Reserve`), transaction scheduling, and trusted data-sharing domain; standalone mode allows one authoritative Core writer per persistent pool.
- **Synonyms:** Pool
- **Relationships:**
  - contains Volume
  - contains Blob
  - contains TransactionGroup

### Volume
- **Definition:** An independent logical filesystem and the primary boundary of filesystem semantics within a `StoragePool`.
- **Relationships:**
  - belongs to StoragePool
  - contains Branch
  - contains Snapshot
  - contains Commit

### Branch
- **Definition:** An independent writable version view and CoW write-isolation boundary maintaining its own `HEAD`, `Base`, and `BranchEpoch`.
- **Relationships:**
  - belongs to Volume
  - contains BranchEpoch
  - contains ActiveState
  - contains DurableState
  - references Commit

### BranchEpoch
- **Definition:** A monotonically increasing generation on a `Branch` incremented on `Rollback`, forced switch, or destruction; invalidates stale open handles (`ESTALE`) and scopes `INV-008` (open-unlinked handle access) to within the same epoch.
- **Synonyms:** Epoch
- **Relationships:**
  - belongs to Branch

### Snapshot
- **Definition:** An immutable durable view pointing to a fixed `Commit` (except in volatile memory pools where power-loss durability is absent).
- **Relationships:**
  - belongs to Volume
  - references Commit

### EphemeralTurnCheckpoint
- **Definition:** A lightweight in-memory or unflushed-WAL checkpoint bypassing `fsync` for millisecond AI Agent rollback (`VER-013`), optionally promotable to a durable `Snapshot`, explicitly declared non-durable across power loss.
- **Synonyms:** Ephemeral Checkpoint, VER-013
- **Relationships:**
  - belongs to Branch
  - references ActiveState

### Commit
- **Definition:** An immutable published logical filesystem state recorded in a multi-parent Commit DAG for snapshots, branch bases, sync anchors, and future merges.
- **Relationships:**
  - belongs to Volume

### ActiveState
- **Definition:** Currently accepted, observable metadata and dirty extents per `Branch`, decoupled from `DurableState` and `Commit`.
- **Synonyms:** Runtime Revision
- **Relationships:**
  - belongs to Branch

### DurableState
- **Definition:** The crash-recoverable persisted prefix reached via `TransactionGroup` and `fsync` barriers; must never reference unpersisted data objects.
- **Synonyms:** Durable Revision
- **Relationships:**
  - belongs to Branch
  - depends on TransactionGroup

### Namespace
- **Definition:** A mounted filesystem view hierarchy enforcing logical root containment (`INV-012`) and symlink/path-traversal boundaries.
- **Relationships:**
  - belongs to Workspace

### Workspace
- **Definition:** An access environment combining `Namespace`, capability permissions, `DualTrackQuota`, and lifecycle (persistent or ephemeral); sharing a `Volume` does not provide CoW write isolation without an independent `Branch`.
- **Relationships:**
  - contains Namespace
  - contains DualTrackQuota
  - references Branch

### Session
- **Definition:** Caller identity, authorized open file handles (`Handle`), and per-session runtime resource bounds.
- **Relationships:**
  - belongs to Workspace

### Blob
- **Definition:** An immutable data object with a non-reusable `Blob ID` decoupled from optional BLAKE3 content hashing, managed through a 5-state lifecycle (`Staged` -> `Published` -> `Retired` -> `Reclaimable` -> `Deleted`) and protected by `LocationGeneration` and `ReaderPin`.
- **Relationships:**
  - belongs to StoragePool

### Extent
- **Definition:** A logical file byte-range mapping `(Inode ID, Offset) -> (Blob ID, Blob Offset, Length)` decoupling logical `Content Revision` from physical allocation (`Pack Segment`, inline data, or external storage).
- **Relationships:**
  - belongs to Volume
  - references Blob

### TransactionGroup
- **Definition:** A physical durability batch (`Open` -> `Quiescing` -> `Syncing` -> `Committed`/`Failed` -> `Retired`) enforcing data-first persistence ordering and `fsync` barriers per `StoragePool`.
- **Synonyms:** TXG
- **Relationships:**
  - belongs to StoragePool

### DualTrackQuota
- **Definition:** Two independent CoW quotas enforced per `Workspace`: `Workspace Logical Quota` (`O(1)` incremental visible logical bytes and inode count) and `Exclusive Write Budget` (newly allocated, un-reclaimed physical `Blob` bytes).
- **Synonyms:** CoW Dual-Track Quota
- **Relationships:**
  - belongs to Workspace
  - depends on StoragePool

### LiveImage
- **Definition:** A single-file read-write mountable filesystem container (`work.img`); frozen primary layout is `DualRegionContainer` (crash-safe double-buffered Region A superblock/metadata index + Region B sequential append-only blob log), with `redb` single-file (`ST-005`) retained only under a strict `1 KiB` default / `16 KiB` hard-ceiling inline threshold.
- **Synonyms:** work.img
- **Relationships:**
  - implements StoragePool

### PortableImage
- **Definition:** An engine-independent self-contained logical image (`work.pfs`) with Header, Manifest, Logical Metadata, Data Segments, frozen `64 KiB` BLAKE3 Merkle tree and Random Access Index, and Footer, supporting unified scope-tagged multi-granularity exports (`Snapshot`, `Branch`, `Volume`, `Pool`, `Workspace`, `Directory`) with full `Branch`/`Snapshot`/`Commit` DAG and `SyncAnchor` preservation for `Volume`/`Pool`, view-selector `Lazy Mount` with `O(log N)` on-demand integrity verification, writable overlay, and atomic cross-backend or host-directory restore.
- **Synonyms:** work.pfs
- **Relationships:**
  - references Snapshot
  - references Blob
  - references SyncAnchor
  - references PortabilityProfile

### FilesystemProvider
- **Definition:** A first-class filesystem provider contract (`Managed` and Frozen-Lower `Overlay` with Extent Copy-up in P0; `PassthroughProvider` promoted in P1 / Stage 4) with explicit `Capability` declaration and no silent semantic downgrade.
- **Synonyms:** Provider
- **Relationships:**
  - belongs to HoopaFS

### MutationPlan
- **Definition:** A bounded transaction payload carrying read set, predicates (non-existent dentry, empty-dir rmdir, rename cycle check), version/epoch checks, write set, and `Operation ID` for idempotent status lookup on `Unknown` commit outcomes.
- **Relationships:**
  - belongs to TransactionGroup

### FilesystemProfile
- **Definition:** A named configuration profile (`CFG-001`, covering `Ephemeral Agent`, `Portable Workspace`, `Durable Storage`, `High-throughput Data`, `Remote Workspace`, and `Secure Workspace`) validated upfront against backend `Capability` contracts with zero silent durability downgrade (`INV-025`).
- **Synonyms:** Profile, CFG-001
- **Relationships:**
  - references StoragePool
  - references FilesystemProvider

### ChangeFeed
- **Definition:** A bounded ordered per-`Branch` commit change journal (`EVT-001`) recorded on commit publication, supporting P0 pull queries (`watch_commits(branch, from_rev)`) and P1 bounded push subscriptions (in-process stream with path/event filters, `HTTP` SSE, and `MCP` notifications), emitting `ResyncRequired` upon cursor expiration, subscriber lag, or `BranchEpoch` rollback (`INV-027`).
- **Synonyms:** Ordered Branch Change Feed, EVT-001
- **Relationships:**
  - belongs to Branch
  - references Commit
  - communicates with StandaloneDaemon

### FrozenLowerOverlay
- **Definition:** A P0 `FilesystemProvider` layering a writable `Managed` upper `Branch` over an immutable `FrozenLower` (`Snapshot`/`Commit` lower or read-only host directory lower in Stage 2; `PortableImage` in Stage 3), supporting `Whiteout`, `Opaque Directory`, `Metadata Copy-up`, `ExtentCopyUp`, `Full Copy-up` fallback, and stable overlay inode identity (`ADR-054`).
- **Synonyms:** Frozen-Lower Overlay, OverlayProvider
- **Relationships:**
  - implements FilesystemProvider
  - references Branch
  - references Snapshot
  - references PortableImage

### ExtentCopyUp
- **Definition:** The core `FrozenLowerOverlay` copy-on-write mechanism in which partial overwrites of a frozen lower file write only modified byte ranges into upper extents while retaining read-only offset references to the lower source, eliminating full-file copy write amplification.
- **Synonyms:** Extent Copy-up
- **Relationships:**
  - belongs to FrozenLowerOverlay
  - references Extent

### LinuxSandbox
- **Definition:** Process-level OS defense-in-depth confinement (`SEC-011`) in `fs-platform` supporting composable unprivileged native kernel confinement (`Landlock LSM` + `PR_SET_NO_NEW_PRIVS` + optional `seccomp`/`rlimit`) and `Linux User/Mount Namespace` (`pivot_root`/`chroot`), with upfront kernel capability probing and `ENOTSUP` on non-Linux hosts; never substitutes for VFS security checks.
- **Synonyms:** SEC-011
- **Relationships:**
  - belongs to HoopaFS
  - depends on Workspace

### StandaloneDaemon
- **Definition:** The single-process multi-protocol server (`fs-server`) owning one authoritative `HoopaCore` writer and unified cache per persistent `StoragePool` and serving `MCP` (`stdio` and Streamable HTTP), `Linux FUSE` (`fuser`), and `HTTP` (`Axum`) under unified `INV-013` visibility.
- **Synonyms:** fs-server, Filesystem Server
- **Relationships:**
  - depends on StoragePool
  - communicates with Session
  - depends on LinuxSandbox

### CapabilityToken
- **Definition:** A revocable Bearer token managed by `StandaloneDaemon` binding an external `HTTP` or `MCP` caller to a `(Workspace, Session, CapabilitySet)` tuple with instant revocation via `CapabilityRegistry`.
- **Synonyms:** Capability Bearer Token
- **Relationships:**
  - belongs to StandaloneDaemon
  - references Workspace
  - references Session

### NativeBackup
- **Definition:** An engine-native consistent physical backup (`IMG-009`) captured across a `TransactionGroup` durable barrier with `PoolLock` coordination for all persistent `StoragePool` layouts (`Route D` WAL+Checkpoint with `Pack`/`LocalDir`, `Route C` `redb` with `Pack`/`LocalDir`, `DualRegionContainer` `work.img`, and `RedbSingleFile` `work.img`), accompanied by a BLAKE3 integrity manifest (`backup-manifest.json`) for verified atomic restore (`INV-014`).
- **Relationships:**
  - depends on StoragePool
  - depends on TransactionGroup
  - references Blob

### PortabilityProfile
- **Definition:** A cross-platform compatibility contract (`Native` vs `Portable` in P0; `Mapped` deferred to P1) governing filename validity, case-insensitive collisions, Windows reserved names, Unicode normalization collisions, symlink portability, and POSIX executable-bit fidelity across Linux, macOS, and Windows with fail-closed structured diagnostics (`INV-018`).
- **Relationships:**
  - belongs to HoopaFS
  - references Namespace
  - references PortableImage

### GitWorkspaceDiagnostics
- **Definition:** A structured inspection report emitted during `PortableImage` export, verification, and restore that verifies multi-Git repository preservation (`.git/`, uncommitted edits, untracked files, symlinks, executable bits) and diagnoses external Git dependencies (`worktree` `.git` pointer/`commondir`/`gitdir`, `.git/objects/info/alternates`, Git LFS pointers/filters, external-path submodules) with optional strict-fail enforcement.
- **Relationships:**
  - belongs to PortableImage
  - references PortabilityProfile

### PassthroughProvider
- **Definition:** A P1 / Stage 4 `FilesystemProvider` implemented in `fs-platform` that exposes a controlled host OS directory tree via root-handle-anchored syscalls (`openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS)` on Linux; verified root handles on Windows/macOS) with honest `ContainmentLevel` capability reporting (`INV-025`), unified `CapabilityRegistry` and `IoThrottle` enforcement (`INV-021`), and explicit `ENOTSUP` for unsupported versioning operations.
- **Synonyms:** Passthrough, HostPassthroughProvider
- **Relationships:**
  - implements FilesystemProvider
  - belongs to HoopaFS
  - depends on IoThrottle
  - depends on AdvisoryLockManager

### IoThrottle
- **Definition:** A lock-free atomic token-bucket IOPS and byte-bandwidth rate limiter (`SEC-008`) enforced per `Workspace` and `StoragePool` with read/write/total budgets, burst support, zero-lock fast bypass when unconfigured, synchronous non-blocking `Reject` (`RateLimited`) on `HandleFastPath`, and optional bounded async `Throttle(deadline)` in `fs-server`.
- **Synonyms:** SEC-008, RateLimiter
- **Relationships:**
  - belongs to Workspace
  - belongs to StoragePool
  - references DualTrackQuota

### AdvisoryLockManager
- **Definition:** A kernel/provider-coordinated manager for POSIX advisory file locks (`FS-014`), supporting whole-file (`flock`) and byte-range (`fcntl` `F_GETLK`/`F_SETLK`) locks keyed by `(BranchId, InodeId)` with automatic cleanup on handle close and `BranchEpoch` rollback (`INV-029`).
- **Synonyms:** FS-014, PosixLockManager
- **Relationships:**
  - belongs to HoopaFS
  - references BranchEpoch
  - references Session

### SyncAnchor
- **Definition:** A retained cross-device synchronization baseline (`SYN-002`) pinning a published `Commit` on a `Volume` so GC retains required objects for incremental delta computation and transfer until explicitly advanced or removed.
- **Relationships:**
  - belongs to Volume
  - references Commit

### EncryptionPolicy
- **Definition:** A storage encryption configuration (`SEC-012`, `SEC-013`) governing cipher suite (`XChaCha20-Poly1305` default or `AES-256-GCM`), `KeySlot`-wrapped Master Key protection, and `FullEncryption` coverage of file contents, sensitive metadata, and temporary staging buffers across `PortableImage` and both `LiveImage` engines (`DualRegionContainer` and `RedbSingleFile`) without breaking crash recovery (`INV-017`).
- **Synonyms:** SEC-012, SEC-013
- **Relationships:**
  - belongs to HoopaFS
  - references PortableImage
  - references LiveImage
  - references StoragePool

### KeySlot
- **Definition:** An encrypted Master Key wrapping slot bound to a `KeyProvider` credential (`Argon2id` passphrase slot, OS Keychain entry, or `KmsProvider` envelope) enabling non-destructive key rotation, multi-credential unlock, and slot revocation without re-encrypting bulk data.
- **Relationships:**
  - belongs to EncryptionPolicy
  - references KeyProvider

### KeyProvider
- **Definition:** A `fs-core` trait and `fs-crypto` provider hierarchy (`SEC-014`) supplying or unwrapping Master Keys via `Argon2id` passphrases, OS Keychain adapters (Windows Credential Manager/DPAPI, macOS Keychain, Linux Secret Service with `CapabilityUnsupported` fail-closed probing per `INV-025`), and pluggable `KmsProvider` envelope backends.
- **Synonyms:** SEC-014, KmsProvider
- **Relationships:**
  - belongs to HoopaFS
  - references KeySlot

### AuditEvent
- **Definition:** A structured security and lifecycle event record (`SEC-016`) emitted through the `AuditSink` trait across `fs-crypto`, `fs-sync`, `fs-platform`, and `StandaloneDaemon` covering key unlock/rotation, decryption/tamper failures, sync negotiation/publish, merge outcomes, mount/unmount, and sandbox confinement actions.
- **Synonyms:** AuditSink, SEC-016
- **Relationships:**
  - belongs to HoopaFS
  - references Workspace
  - references Session

### SyncTransport
- **Definition:** A transport-agnostic synchronization boundary (`SYN-003`, `SYN-004`) in `fs-sync` driving the unidirectional `Negotiate -> Plan -> Transfer -> Verify -> Stage -> Publish` pipeline over both in-process Pool-to-Pool links and `StandaloneDaemon` `HTTP` chunked resumable endpoints, enforcing target `(HEAD, BranchEpoch)` pre-publish checks (`INV-015`).
- **Synonyms:** SYN-003, SYN-004
- **Relationships:**
  - belongs to HoopaFS
  - references SyncAnchor
  - references Snapshot
  - communicates with StandaloneDaemon

### StagedMergeSession
- **Definition:** A persisted interactive three-way `Branch` merge session (`VER-010`) tracking LCA base, target/source `Commit`s, path-level conflict records, and pluggable `MergeDriver` (`VER-011`) resolutions before atomic multi-parent `Commit` publication, ensuring unfinished or aborted merges never mutate target `HEAD` (`INV-016`).
- **Synonyms:** VER-010, MergeDriver
- **Relationships:**
  - belongs to Volume
  - references Branch
  - references Commit

### DesktopMountAdapter
- **Definition:** A cross-platform native mount and OS sandbox integration layer (`SEC-015`) in `fs-platform` extending the unified `MountAdapter` contract to Windows (`winfsp-x64.dll` dynamic WinFsp binding + `Job Object`/`Restricted Token` sandbox) and macOS (pure-Rust loopback `NFSv3` server + `macFUSE` adapter + `sandbox-exec` Seatbelt confinement) with honest `CapabilityUnsupported` probing (`INV-025`).
- **Synonyms:** WinFsp, macFUSE, NFSv3, SEC-015
- **Relationships:**
  - belongs to HoopaFS
  - depends on Workspace
  - communicates with StandaloneDaemon
