# HoopaFS (UVFS) 项目宪章（CONSTITUTION）

> **文档状态**：核心治理基线 + Phase 0 冻结工程基线 · 对应 Architecture Baseline v0.3 & [Stage 0 Report](./docs/STAGE-0-REPORT.md)
> **适用范围**：HoopaFS 全体子系统（`fs-core`、`fs-storage`、`fs-image`、`fs-crypto`、`fs-sync`、`fs-platform`、`fs-server`、`fs-cli`）及所有原型与测试代码。
> **约束力**：本宪章定义项目不可违反的架构红线、一致性不变量、工程纪律及 Phase 0 冻结的技术基线。任何代码合入、Spec 拆分或性能优化均不得违反本宪章；如需变更，必须先提交正式 ADR 修订并通过评审。

---

## 第一条：核心架构与模块边界红线

1. **Library-First 与 Local-First**
   * `fs-core` 必须能够脱离 Daemon、HTTP、MCP 与 FUSE 独立嵌入任意 Rust 应用运行。
   * 单机操作严禁引入不必要的 RPC 或进程间通信开销。
2. **严格的依赖方向**
   * `fs-core` 仅声明稳定的核心 Trait 契约（Metadata Store、Blob Store、Provider、Crypto/Key Provider、Mount Adapter），**严禁反向依赖** `redb`、`SQLite`、`OpenDAL`、`Axum`、`rmcp` 或 `fuser`。
   * 具体后端与协议适配器在独立 crate 中实现，由应用入口（`fs-cli` / `fs-server`）完成静态组装。
   * 严禁出现循环 crate 依赖；不提前建设动态 Rust ABI 插件系统。
3. **单权威写入实例原则**
   * 每个持久化 Storage Pool 在单机阶段仅由**一个权威 Core 实例**负责写入与缓存协调。
   * 所有受控访问协议（SDK、CLI、MCP、Linux FUSE、HTTP）必须共享同一权威 Core 与缓存视图，禁止多进程各自直连底层数据库并发写入。
4. **领域对象解耦红线**
   * `Volume`（文件系统语义）、`Branch`（可写版本视图）与 `Workspace`（访问环境、权限与配额）必须保持独立，严禁合并为单一对象。
   * 只有独立 `Branch` 才提供 CoW 写入隔离；共享同一 `Branch` 的多个 `Workspace` 不自动获得文件内容隔离。
5. **Hybrid Runtime 执行纪律**
   * `fs-core` 同步快速路径（内存/缓存命中）不得强制依赖 `Tokio` 运行时。
   * 异步协议层调用阻塞型本地 IO 或数据库时，必须通过有界阻塞线程池执行，严禁阻塞异步调度线程。
   * 严禁为每个 `Workspace` 或 `Session` 创建独立线程池；所有队列、缓存与后台任务必须具备显式容量上限。

---

## 第二条：数据完整性与一致性铁律

以下铁律对应 `INV-001 ～ INV-031`，必须通过自动化属性测试、并发测试与故障注入持续验证：

1. **Data-First, Metadata-Second（先数据后元数据）**
   * 在外置 Blob / Pack / 远程存储模式下，必须先分配不可复用对象身份并建立 `Staged` 保护，待数据落盘与必要目录同步完成后，方可原子提交元数据引用。
   * 系统允许产生可被 GC 清理的孤儿数据对象，但**绝对禁止**持久化元数据指向未可靠保存的数据（`INV-003`）。
2. **三态分离与不可变快照**
   * 严格区分 `Active State`（当前可见运行态）、`Durable State`（已落盘恢复态）与 `Published State`（不可变 Commit/Snapshot）。
   * 任何已发布的 `Snapshot` 逻辑内容必须绝对不可变（`INV-005`、`INV-019`）；`Ephemeral Turn Checkpoint` 必须在接口与文档中明确声明不具备断电恢复保证。
3. **原子性与失败无残留**
   * 失败的事务、中断的镜像导出/恢复、未完成的 Merge 与冲突的 `apply_batch` 严禁留下部分可见的逻辑修改（`INV-004`、`INV-014`、`INV-016`、`INV-030`）。
   * 目录重命名严禁采用全路径主键重写后代节点，必须保持 Inode 身份稳定且杜绝目录环。
4. **Rollback Epoch 强制吊销契约**
   * Branch 执行 `Rollback` 必须原子切换 `HEAD`、递增 `Epoch`、丢弃未提交 Dirty Buffer 并触发受控协议缓存失效。
   * 所有持有旧 `Epoch` 的活跃文件句柄在后续读写或刷盘时一律返回 `ESTALE`（`INV-029`）。`INV-008`（Unlink 不破坏打开句柄）仅在同一 `Epoch` 内生效。
5. **GC 安全与物理位置代际保护**
   * 严禁因引用计数暂时为零而立即删除物理对象；`Retired → Reclaimable` 转换必须与新引用获取互斥，进入 `Reclaimable` 后严禁复活（`INV-009`、`INV-022`）。
   * Compaction 搬迁数据必须先写新副本并验证，再原子切换 `Location Generation`；在全部旧 `Reader Pin` 退出前，严禁复用或回收旧物理段（`INV-023`）。
6. **未知提交结果（`Unknown`）幂等红线**
   * 事务结果必须明确区分 `Committed`、`Aborted`、`Conflict` 与 `Unknown`。面对 `Unknown` 结果，严禁盲目重试非幂等操作，必须按 `Operation ID` 查询权威状态（`INV-024`）。

---

## 第三条：安全、隔离与能力诚实原则

1. **禁止静默降级与虚假承诺**
   * 任何后端或 Provider 必须通过 `Capability` 显式声明其持久化与语义能力。当配置要求断电持久化但挂载纯内存后端时，必须明确拒绝，**严禁静默降级**（`INV-025`）。
   * 对暂不支持的 POSIX 操作（如 P0 阶段的 `link()`、Advisory Lock、设备节点），必须返回明确错误码（如 `ENOTSUP`），**严禁返回成功后静默忽略**。
2. **统一安全边界（无特权旁路）**
   * 无论通过 L1（FUSE/SDK）、L2（MCP/HTTP `apply_batch`）还是 Handle-based Native Fast Path 访问，都必须经过统一的 Namespace 根约束、Capability 权限校验、Branch Epoch 检查与双轨配额控制（`INV-011`、`INV-012`、`INV-021`）。
   * OS Sandbox 仅作为进程级纵深防御联动，不得替代 VFS 自身的安全检查。
3. **双轨配额与物理空间预留**
   * CoW 环境下必须同时独立执行 `Workspace Logical Quota` 与 `Exclusive Write Budget`，防止目录树膨胀或物理介质被刷爆。
   * Storage Pool 必须保留 `Metadata Reserve`、`Maintenance Reserve` 与 `Emergency Reserve`，普通用户写入不得耗尽保留空间，确保接近 `ENOSPC` 时删除、GC 与恢复仍能推进（`INV-028`）。
4. **完整性校验与全量加密诚实性**
   * Portable Image 开启校验时，必须通过 BLAKE3 Merkle 树在随机读路径实现 $O(\log N)$ 即时防篡改检测，不得依赖挂载前全量扫描（`INV-026`、`INV-031`）。
   * 一旦声明 `Full Encryption`，必须同时加密文件内容、敏感元数据及临时 staging 缓存，且不得破坏已声明的崩溃恢复能力（`INV-017`）。
5. **跨平台无静默损毁**
   * 面对大小写冲突、Windows 保留文件名或不支持的属性，必须按 `Portability Profile` 返回明确诊断结果，严禁静默覆盖或丢弃数据（`INV-018`）。

---

## 第四条：证据驱动与反过度设计原则

1. **Benchmark 公平性铁律**
   * 严禁跨持久化语义宣称性能优势（例如用关闭 `fsync` 的 Volatile/Disposable 模式对比强持久化模式的原生文件系统）。
   * 一切对外或内部性能基线必须附带对应的持久化等级（`Volatile` / `Writeback` / `Durable`）、硬件平台与可复现命令，严禁脱离实测数据承诺绝对 OPS 或吞吐数字。
2. **拒绝无证据的底层炫技**
   * 不提前将 `io_uring`、Lock-free 数据结构、自定义内存分配器或零拷贝网络协议列为必选技术；一切底层优化必须由 Profiling 瓶颈证据驱动。
3. **避免过度抽象**
   * 仅为跨层边界建立稳定 Trait，不为单一内部函数、锁策略或未验证的未来算法引入多余的动态分发（`dyn Trait`）。
4. **范围与波次纪律**
   * P0 严格聚焦核心内核与高价值场景（Managed + Frozen Overlay + Pack Backend + Portable Image + AI Agent 原语），`Hardlink`、`Passthrough` 与 `IOPS 整形` 严格留待 P1/Phase 2.5。
   * 协议集成严格按 **Native API/CLI → MCP → Linux FUSE → HTTP** 分波次推进，核心内核未通过全部 `INV` 属性测试与故障注入前，不得进入外围协议大规模适配。

---

## 第五条：分布式演进边界纪律

1. **必须提前设计**：稳定对象身份（Inode/Generation、Blob ID、Logical Lineage ID）、有界 `Mutation Plan`、细粒度冲突检测、`Unknown` 幂等查询、逻辑与物理位置分离、Branch `Epoch`、可替换 Metadata Backend 接口。
2. **严禁提前实现**：单机阶段严禁引入 Raft 共识、分布式锁服务、跨分片事务协调器、自动数据重平衡或多节点实时缓存一致性协议。

---

## 第六条：Phase 0 冻结工程基线与阈值（依据 Stage 0 实测）

以下技术选型与工程参数已由 [Stage 0 Report](./docs/STAGE-0-REPORT.md) 与 `.grimoire/adr/0008–0011` 正式冻结（Windows x86_64 实测平台：i7-1165G7 4C/8T，31.7 GiB RAM，`rustc 1.96.1`；WSL2 `archlinux` Linux FUSE 实测平台：`Linux 6.18.58.1-microsoft-standard-WSL2`，`rustc 1.97.1`，`libfuse3 3.18.3`）：

1. **分级元数据引擎与 TXG 提交策略**（[ADR-0008](./.grimoire/adr/0008-freeze-tiered-metadata-engine.md)）：
   * **热工作区默认引擎（RAM 容量内）：** 路线 D（`Arc` 路径拷贝内存持久化 B-Tree + `CRC32C` 顺序追加 WAL + 周期性 Checkpoint + 单 Pool Writer TXG Group Commit 批量刷盘）。实测 `Durable` 模式下深度 1–64 读放大仅 `1.07x`（~`1.83M` OPS/s 内存查询、`264 B/inode`），64 并发 TXG Group Commit 吞吐达 `26,930.7 OPS/s`（相对单操作 `fsync` 提升 `33.3x`）。
   * **超内存 / 冷 Volume 后备引擎：** 路线 C（`Mutable Head + Snapshot Index` on `redb` 配合周期性快照压平），保留其持久深度 1 读取优势（实测 `452,990.9 OPS/s`），避免其无界快照链导致的深度 64 读放大（`134.77x`）。
   * 淘汰路线 B（`CoWTree-redb` 双层 CoW 导致 10K 文件写入达 `135.28 MB`，为路线 D WAL 的 `57.5x`）作为生产主路径，且不将未压平的路线 A（`51.35x–58.08x` 深度 64 读放大）作为主引擎。
2. **存储布局与单文件 Live Image 阈值**（[ADR-0009](./.grimoire/adr/0009-freeze-pack-live-image-and-layout-thresholds.md)）：
   * **P0 主力本地持久化后端：** `Log-Structured Pack / Segment`（`ST-011`），默认段大小 **`64 MiB`**（可调范围 `16–256 MiB`），实测十万小文件 `Durable` Group Commit 吞吐 `101,167.1 OPS/s`、仅占 `4` 个宿主 Inode、段整理耗时 `178.8 ms`（`33.4 MB` 临时空间峰值）。
   * **Live Image（`work.img`）：** 生产高性能单文件默认采用 **`DualRegionContainer`**（实测 `Durable` batch-50 达 `14,350.3 OPS/s`、空间放大 `1.59x`）；`redb` 单文件模式强制 **`1 KiB`** 默认内联阈值（硬上限 **`16 KiB`**，禁止升至 `64 KiB` 以避免 `9.55x` 空间放大与吞吐腰斩）。
   * **文件分块与 Overlay 策略：** 默认 `Chunk = 1 MiB`（候选区间 `256 KiB–1 MiB`，4K 随机覆写 `1.00x` 写放大）；Frozen-Lower Overlay 默认采用 **`Extent Copy-up`**（16 MiB 文件局部覆写写入量 `1.00x` vs `Full Copy-up` `512.88x`）。
3. **快路径 IO、Portable Image 与恢复/远程边界**（[ADR-0010](./.grimoire/adr/0010-freeze-portable-image-recovery-and-remote-contracts.md)）：
   * `HandleFastPath` 禁止在未分块/未缓存路径对大 Blob 全量读取，必须结合 **Pack 缓存句柄 Range Read**（实测 4K 未缓存读 `266,315.1 OPS/s`，P50 `3.2 us`）与 **`L1 ImmutableBlobCache`**（命中 `2,371,916.5 OPS/s`，P50 `0.4 us`）。
   * `PortableImage`（`work.pfs`）冻结 **`64 KiB` BLAKE3 Merkle 树**与按需 `O(log N)` 校验 `Lazy Mount`（64 MiB 镜像冷挂载 P50 `2.20 ms`、`bytes_read_ratio ≈ 0.00`）。
   * **Linux FUSE 适配与一致性策略**（[ADR-0011](./.grimoire/adr/0011-freeze-linux-fuse-adapter-and-coherence.md)）：冻结 **`fuser`**（同步多线程 trait + `Notifier` 内核失效机制，不绑死 Tokio 运行时；WSL2 `archlinux` 实测 `Strict Coherence` 4K 读 `22,634.4 OPS/s`、`stat` `11,349.4 OPS/s`、`ExclusiveMount` `498,261.7 OPS/s`，分别领先 `fuse3` `1.71x`、`1.69x` 与 `2.42x`）。默认挂载强制启用 **`Strict Coherence`**（`FOPEN_DIRECT_IO` + `ttl=0`）保障跨协议实时一致（`INV-013`）与 Rollback 后 `ESTALE` 吊销（`INV-029`），AI Agent 延迟敏感热路径应走 Core `HandleFastPath`（实测较 Strict FUSE 快 `26.1x–87.1x`）。
