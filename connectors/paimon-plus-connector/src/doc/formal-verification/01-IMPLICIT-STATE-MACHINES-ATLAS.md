# Tapdata Paimon-Plus Connector 隐式与显式状态机全景图谱（全量 54 源码文件审计）

> **目标**：把 `connectors/paimon-plus-connector` 中所有显式声明的、以及分散在多个 `boolean` / `volatile` / `AtomicReference` / `Map` / `Scope` / `FileLock` / `ExecutorService` / `static` 注册表中的**全部隐藏隐式状态机**完整还原，并与 Tapdata PDK 引擎真实调用契约对齐，为 TLA+ 形式化建模与后续逐项根治提供唯一权威蓝图。

---

## 一、Tapdata PDK 引擎真实调用契约（只读审计，证伪 4 项历史 Spec 假设）

通过只读审计本地 Tapdata 内核源码（`tapdata` / `tapdata-common-lib` / `connector-core`），确定了引擎向 `PaimonConnector` 下发外部指令的**真实并发规则**，直接证伪了历史 `SPEC-paimon-spill-sync-graceful-stop.md` 的 4 项核心前置假设：

| 引擎行为 | 内核精确位置 | 历史 Spec 误判 | 真实影响 |
|---|---|---|---|
| **不存在 `destroy()` 回调** | `TapNode.java:12`, `ConnectorBase.java:307-328` | 曾假定存在独立销毁钩子 | 生命周期止于 `stop()` → `onStop()` + `releaseAssociateId()` |
| **`onStop()` 与读写/DDL/心跳/全量收尾严格并发执行** | `HazelcastTargetPdkBaseNode.doClose:2493-2515`, `HazelcastSourcePdkBaseNode.doClose:2097-2102` | 假定引擎先停写再调 `onStop()` | 引擎仅对 `queueConsumerThreadPool` / `PartitionConcurrentProcessor` / `sourceRunner` 调用 `shutdownNow()`（**不调用 `awaitTermination()`**）后立即进入 `connectorStop()`；`afterInitialSync` 在 `ForkJoinPool.commonPool()` 上继续并发运行 |
| **引擎完全吞掉 `onStop()` 抛出的所有异常** | `HazelcastPdkBaseNode.doClose:515-527` | 假定 `onStop()` 失败能阻止任务进入 `stopped` | `catch (Throwable)` 仅记 `obsLogger.warn`，Jet 作业照常终止，TM 照常标记 `stopped` |
| **60 秒 `forceStoppingTask()` 无条件强切状态** | `TapdataTaskScheduler.forceStoppingTask:705-729, 1125` | 假定引擎等待 connector 180s `stopTimeoutSeconds` | `STATUS_STOPPING` 超过默认 60s `jobHeartTimeout` 即直接将 MongoDB 状态改写为 `stopped`，**不等待也不杀死旧线程**，允许任务在同 JVM 新 ClassLoader 或其他节点立即重启 |
| **同实例 `onStart`→`onStop`→`onStart` 重入与半初始化 `onStop`** | `ConnectionValidator.java:207,254,274`, `ConnectorBase.java:284-285` | 假定单实例单次启动、初始化失败不调 `onStop` | `testPdkConnection()` 在同一实例连续触发两次 `onStart`/`onStop`；`ConnectorBase.init()` 先把 `isAlive` 置 `true` 再调 `onStart()`，导致半初始化失败必进 `onStop()` |
| **同 JVM 多 `DependencyURLClassLoader` 共存** | `TapConnectorManager.java:143-158, 409-416` | 假定静态 `Map` 可实现 JVM 级单写者互斥 | 新旧 JAR 版本切换期间两个独立 ClassLoader 在同一 JVM 共存 30 分钟以上，per-CL `static` 字段彻底隔离失效 |
| **泄露 `ConnectorOnTaskThreadGroup` 被重启任务复用** | `HazelcastPdkBaseNode.getReuseOrNewThreadGroup:643-674` | 假定每次任务启动均为干净线程组 | 若旧任务有线程驻留在任务 `ThreadGroup` 中导致 `destroy()` 抛 `IllegalThreadStateException`，后续任务可能复用同一污染线程组 |

---

## 二、全部 18 个显式与隐藏隐式状态机总清单

### 总览表

| # | 状态机名称 | 性质 | 载体类与核心状态变量（精确行号） | 关联漏洞 |
|---|---|---|---|---|
| **FSM-01** | `PaimonConnector` 服务绑定状态机 | 隐式 | `PaimonConnector.java:62-63` (`paimonConfig`, `paimonService` 非 volatile) | H6 |
| **FSM-02** | `PaimonServiceLifecycle` 准入与静默状态机 | 显式+隐式 | `PaimonServiceLifecycle.java:21-25` (`state`, `firstFailure`, `terminalOutcome`, `activeIngress`, `activeConsumers`) | C2, H1 |
| **FSM-03** | `PaimonService` 双栅栏停机/毒化主状态机 | 隐式（跨 7 对象组合） | `PaimonService.java:143,145,174-177,195` (`lifecycle`, `stickyWriteFailure`, `stopController`, `closeOperation`, `unsafeResourceOwners`, `stopResources`, `PaimonStopResources.RETAINED`) | C1, C2, C5, H5, M2 |
| **FSM-04** | `PaimonStopController` 计时与终态发布状态机 | 隐式+显式 | `PaimonStopController.java:23-41,304-326` (`started`, `frozen`, `finished`, `finalAttempt`, `FinalAttempt.Decision`, `businessDrained`, `startLogged`, `terminal`) | H8, M4, M8 |
| **FSM-05** | `PaimonStopResources` 句柄槽位与 `Scope` 账本状态机 | 隐式 | `PaimonStopResources.java:9-11,32-35,73-75` (`RETAINED`, `allocated`, `Scope.completed`, `Slot.released`) | C6, F8 |
| **FSM-06** | `PaimonAsyncCommitScheduler` 延迟池与定时重排状态机 | 隐式 | `PaimonAsyncCommitScheduler.java:55-63` (`inFlightTables`, `executor`, `scheduledFuture`, `scheduledDeadlineMs`, `scheduleVersion`, `shutdown`, `failed`, `failureCause`) | C2, C5 |
| **FSM-07** | `PaimonMicroBatchCoordinator` 单表微批积累状态机 | 隐式 | `PaimonMicroBatchCoordinator.java:660-668` (`bufferedRecordCount`, `accumulatedRecordCount`, `commitIntervalBaseTimeMs`, `acceptedGeneration`, `committedGeneration`, `pendingCommitTarget`, `cdcEligible`) | C1, M1, M10 |
| **FSM-08** | `PaimonMicroBatchCoordinator` 分泳道心跳偏移屏障状态机 | 隐式 | `PaimonMicroBatchCoordinator.java:691-704` (`LaneOffsetState.{lastVersion, pending, inFlight}`, `InFlightHeartbeat.consumerStarted`) | H3 |
| **FSM-09** | 单表写上下文/DDL 排空/物理所有权状态机 | 隐式（跨 6 容器） | `PaimonService.java:102,124,126,143,145,147,164,204` (`tableWriteContexts`, `drainingTables`, `unsafeResourceOwners`, `ACTIVE_PHYSICAL_TABLE_OWNERS`, `physicalTableByLogicalTable`, `dynamicSourceIngressGuards`, `computeHashKey`, `primaryKeyMap`) | H2, H4, CL 脑裂 |
| **FSM-10** | `PaimonCommitStateStore` 外部 KVMap 提交纪元状态机 | 隐式 | `PaimonCommitStateStore.java:48-51,76-140` (`stateMap`, `commitUser`, `nextCommitIdentifier`, 文件系统 snapshot 对账) | M3 |
| **FSM-11** | `PaimonDynamicBucketPreflight` 污染预检标记状态机 | 隐式 | `PaimonDynamicBucketPreflight.java:25,46-153` (`stateMap[markerKey]`, `table.uuid()`, `snapshotBefore/After`, 匿名 `Scope`) | C6, F9 |
| **FSM-12** | `PaimonTableWriteContext` 事务信封与 `closeForStop` 状态机 | 显式+隐式 | `PaimonTableWriteContext.java:50-73,354-494` (`CloseState`, `StopOutcome`, `pendingCommits`, `nextCommitIdentifier`, `failed`, `gracefulCloseFinished`, `cleanupComplete`, `stopScope`) | C1, F5, F14, F16 |
| **FSM-13** | `PaimonCompactionExecutor` 任务守卫与受控取消状态机 | 隐式 | `PaimonCompactionExecutor.java:29-35,202-258` (`delegate`, `controlFailure`, `sealed`, `outstanding`, `finalAttempt`, `TaskState.{cancelOwner, runner}`) | F2, F3, F4, P132 |
| **FSM-14** | `PaimonNativeCommitterClose` 与 `PaimonStreamTableCommitter` 维护关闭状态机 | 隐式 | `PaimonNativeCommitterClose.java:12-16,29-53`, `PaimonStreamTableCommitter.java:21-23` (`attempted`, `failure`, `closed`, `TableCommitImpl.maintainExecutor`) | F12, F15 |
| **FSM-15** | `PaimonBucketWriterStrategy` 五大桶策略状态机 | 隐式 | `AbstractPaimonBucketWriterStrategy.java:31` (`closed`), `HashDynamic` (`HashBucketAssigner`), `KeyDynamic` (`GlobalIndexAssigner` + RocksDB bootstrap + `emittedRows`), `HashFixed`/`Postpone`/`BucketUnaware` | F9, F16 |
| **FSM-16** | Spill 目录、POSIX 租约、跨 JVM 回收与启动限流状态机 | 隐式（跨 JVM + 磁盘） | `PaimonSpillLease.java:258-266`, `PaimonSpillReclaimer.java:39-45`, `PaimonSpillDirCleaner.java:44,396-399`, `PaimonSpillAudit.java:74` (`OWNERS`, `RECLAIM_MONITOR`, `RECLAIM_WORKER`, `Root.retired`, 磁盘 `owner.lock`/`io/`) | F1, F1b, F6, F8, F10, F11, F13 |
| **FSM-17** | 有限读 `PaimonGuardedReader` 与无限读 `streamRead()` 双轨状态机 | 隐式 | `PaimonGuardedReader.java:8-11` (`outstanding`, `completesScope`); `PaimonService.java:2422-2731` (`running`, `currentOffsets`, `eventQueue`, 固定线程池) | C4, M6 |
| **FSM-18** | 文件系统隔离初始化与 `overwrite` 类覆写状态机 | 隐式（ClassLoader/Shade 级） | `PaimonFileSystemInitialization.java:14-15`, `PaimonS3AFileSystem.java`, `overwrite/ThreadUtils.java`, `overwrite/HintFileUtils.java:44-46` (`LAST_ORPHAN_LOG`), `pom.xml:240-251` | F7, M5 |

---

## 三、关键隐式状态机跳转图与精准源码映射

### 3.1 FSM-02 + FSM-03 + FSM-04：全局生命周期与双栅栏停机状态机

```mermaid
stateDiagram-v2
    [*] --> NEW
    NEW --> INITIALIZING: onStart / init
    INITIALIZING --> RUNNING: initializeCatalog + publishRunning
    INITIALIZING --> CLOSED_CLEAN: init失败 -> cleanupAfterInitializationFailure
    RUNNING --> FENCED_RUNNING: recordStickyFailure (write/scheduler/fatal)
    RUNNING --> RETAINED_BEFORE_CLOSE: 预close调用 stopController.retain() [C5陷阱!]
    FENCED_RUNNING --> STOPPING_QUIESCING: onStop -> startCloseOperation
    RUNNING --> STOPPING_QUIESCING: onStop -> startCloseOperation [C2窗口: started=true但lifecycle仍RUNNING!]
    RETAINED_BEFORE_CLOSE --> FAILED_RETAINED: onStop直接命中isFinished() 跳过performCloseWorker [C5线程泄漏!]
    STOPPING_QUIESCING --> STUCK_QUIESCENCE: 准入回调卡死 + stopTimeout到期 [H1: close worker永不退出!]
    STOPPING_QUIESCING --> STOPPING_DRAIN: awaitSchedulerTermination + awaitLifecycleQuiescence
    STOPPING_DRAIN --> STOPPING_CLEANUP: flushTableInternal(无条件!) [C1陷阱: 可能提交半写污染批!]
    STOPPING_CLEANUP --> CLOSED_CLEAN: 全部表cleanupComplete & stopResources为空 & catalog关闭
    STOPPING_CLEANUP --> FAILED_RETAINED: 任一表未完成 / 孤儿Scope[C6] / 超时 -> PaimonStopResources.RETAINED永久强引用
```

**核心隐藏跳转陷阱**：
1. **`RUNNING` → `STOPPING_QUIESCING` 的双变量撕裂（C2）**：`PaimonService.startCloseOperation()`（`:3389-3395`）先执行 `operation.start()`（设置 `stopController.started = true`）并启动后台线程，之后后台线程才执行 `lifecycle.beginStopping()`（`:3412`）。在此间隙中，`PaimonAsyncCommitScheduler` 触发 `flushScheduledTable()` → `enterIngress("scheduler")`（`:3674`）抛出 `IllegalStateException`，而 `:1602` 检查 `lifecycle.state()` 仍见 `RUNNING`，于是将其上抛给 `failureHandler` 毒化整个正常 `onStop()`。
2. **`FENCED_RUNNING` → `STOPPING_DRAIN` 的未校验提交（C1）**：当 `writeRecordsWithStreamWriteInternal()`（`:1256-1267`）写完第 `1..k` 行（`writeContext.failed` 仍为 `false`）并在第 `k+1` 行的 `convertToGenericRow` / `validateRoutingRow`（`:1949-1982`）抛错时，只设置了 `stickyWriteFailure` 与 `lifecycle = FAILED`。随后的 `performDrainAndCleanup()`（`:3437-3445`）**未判断 `stickyWriteFailure == null`**，直接对之前已有缓冲（`bufferedRecordCount > 0`）的表调用 `flushTableInternal(..., "stop", true)` → `writeContext.commit()`，把半写失败批次与孤儿 `DELETE` 永久提交进 Paimon！
3. **`RETAINED_BEFORE_CLOSE` 绕过停机工作流（C5）**：运行中 `PaimonGuardedReader` / `clearTable` / `Preflight` 调用 `stopController.retain()` 会将 `stopController.finished` 提前置 `true`（此时 `startedNanos == 0`）。后续 `onStop()` 在 `:3388` 直接短路返回，**永不调用 `asyncCommitScheduler.shutdownAndAwait()`**，导致 `ScheduledThreadPoolExecutor` 的非超时核心线程永久驻留并钉死 ClassLoader。

---

### 3.2 FSM-12 + FSM-13：`PaimonTableWriteContext` 与 `PaimonCompactionExecutor` 耦合状态机

```mermaid
stateDiagram-v2
    [*] --> ACTIVE
    ACTIVE --> ACTIVE_PENDING: commit() -> prepareCommit -> pendingCommits.put
    ACTIVE_PENDING --> ACTIVE: commitPrepared / filterAndCommit + save(id+1)
    ACTIVE --> POISONED: write() / prepareCommit() throw (failed=true)
    ACTIVE --> CLOSING_FINAL_PREPARE: closeForStop(finalize=true) -> beginFinal
    ACTIVE --> CLOSING_WAIT_NO_ATTEMPT: closeForStop(finalize=false) [attempt=null -> F5不可取消!]
    POISONED --> CLOSING_WAIT_NO_ATTEMPT: closeForStop(finalize=false)
    CLOSING_FINAL_PREPARE --> CLOSING_WAIT: prepareFinalCommit返回/取消 -> sealFinalPrepare
    CLOSING_WAIT --> CANCEL_REQUESTED: finalBudget到期 -> pollCancellation -> cancelForStop [F2 NPE / F3 / F4 / P132 AsyncOut死循环]
    CANCEL_REQUESTED --> SYNC_ALL: executor.isTerminated() == true (盲区: AsyncOut仍在后台写!)
    CLOSING_WAIT --> SYNC_ALL: compaction正常结束
    CLOSING_WAIT_NO_ATTEMPT --> FAILED_RETAINED: 无法取消 -> 死等180s stopTimeout到期 [F5]
    SYNC_ALL --> FINAL_COMMIT: failure==null & !discarded & hasFinalCompaction & admitFinalCommit
    SYNC_ALL --> CLOSE_WRITER: 否则跳过提交 (若admitFinalCommit迟到拒绝 -> 孤儿文件)
    FINAL_COMMIT --> CLOSE_WRITER: commitPrepared
    CLOSE_WRITER --> CLOSE_COMMITTER: writerStrategy.close() (失败会短路跳过committer与spill!)
    CLOSE_COMMITTER --> CLOSE_SPILL: tableCommitter.close() [F15: 未start时ASYNC维护无限循环!]
    CLOSE_SPILL --> CLOSED_CLEAN: ioManager.close() + releaseAfterClose + scope.completed()
    CLOSE_SPILL --> FAILED_RETAINED: 任一步失败 -> scope.retain()
```

---

### 3.3 FSM-16：Spill 租约、跨 JVM 回收与 Paimon `IOManagerImpl` 状态机

```mermaid
stateDiagram-v2
    [*] --> ABSENT
    ABSENT --> DIR_CREATED: Files.createDirectory(lease) [CURRENT即刻可见!]
    DIR_CREATED --> LOCKFILE_CREATED: FileChannel.open(owner.lock, CREATE_NEW) [F1无锁竞态窗口!]
    LOCKFILE_CREATED --> LOCKLESS_CORRUPT: 跨JVM Reclaimer抢锁+unlink(owner.lock)+close -> Owner仍在unlinked inode上tryLock成功+建io/ [F1!]
    LOCKLESS_CORRUPT --> PERMANENT_LEAK: Owner崩溃 -> 后续Reclaimer遇NoSuchFileException -> rmdir(lease)返回KEPT [F1b!]
    LOCKFILE_CREATED --> LOCKED: channel.tryLock()成功且inode仍在目录树
    LOCKED --> IO_CREATED: Files.createDirectory(io)
    IO_CREATED --> ROLLBACK_GC_LEAK: IOManager.create()失败 + rollback retire()失败 -> Factory调用scope.completed()丢强引用 [F8/INV-02违例!]
    IO_CREATED --> ACTIVE_UNINIT: IOManager.create()成功 (lazyChannelManager==null!)
    ACTIVE_UNINIT --> CLOSED_UNINIT: IOManagerImpl.close() 空操作且无closed标志
    CLOSED_UNINIT --> RESURRECTED_ORPHAN: 僵尸线程调createChannel()在close后懒建paimon-io-UUID [P132复活!]
    ACTIVE_UNINIT --> ACTIVE_SPILLED: 写入溢写 -> FileChannelManagerImpl创建paimon-io-UUID
    ACTIVE_SPILLED --> CRASHED_SYMLINK_BLIND: Owner崩溃且根为软链(/tmp) -> collectTmpDirRoots跳过软链根 [F6!]
    ACTIVE_SPILLED --> RETIRED: ioManager.close() -> deleteTree(io) -> 持锁unlink -> release/close -> rmdir
```

---

## 四、外部指令 → 状态跳转与锁序总矩阵

### 4.1 全部外部指令与后台触发器分发表

| 指令 / 触发器 | 入口位置 | 准入守卫 | 获取锁序 | 关键副作用 / 隐患 |
|---|---|---|---|---|
| `onStart` | `PaimonConnector:72-92`, `PaimonService:269-306` | `lifecycle==NEW`, `stopController` | `this(PaimonService)` → `stopResources` → `gate` → `lifecycle` | 破坏性修改调用方 `nodeConfig.remove("database")`；触发启动期磁盘回收；`init()` 失败残留非空 `paimonService`；二次调用 `init()` 反向杀死存活服务（H5） |
| `connectionTest` | `PaimonConnector:125-160`, `PaimonService:532-562` | **无 `enterIngress`** | `onStart` / `onStop` | 副作用建库 `createDatabase`；库已存在时仅只读即报写权限通过（M7）；`finally { onStop() }` 可能覆盖原始异常（H6） |
| `createTable` | `PaimonConnector:382-400`, `PaimonService:682-900` | `enterIngress`, `stopController` | `lifecycle`, `gate` | 写入 `num-sorted-run.stop-trigger=2147483647`、`write-only=true`、`snapshot.num-retained.max=5`、未禁 `async-file-write` |
| `dropTable` / `clearTable` | `PaimonConnector:409-433`, `PaimonService:926-1055` | `enterIngress`, `stickyFailure`, `stopController` | `lifecycle`, `commitLock` → `coordinator.lock` → `gate`; `callbackExecutionLock`; `scheduler.lock` | `finally` 存在 `stopController` TOCTOU 可能永久锁死 `drainingTables`（H4）；卸载 `dynamicSourceIngressGuards` 击穿并发写护栏（H2）；`clearTable` 可直接 `retain()` 触发 C5 |
| `writeRecord` | `PaimonConnector:526-541`, `PaimonService:1107-1299` | `stickyFailure`, `enterIngress`, `DynamicIngressGuard` | `lifecycle`, `DynamicIngressGuard`, `bindLock`, `commitLock` → `CommitStateStore` / `stopResources` / `coordinator.lock` / `gate`; `callbackExecutionLock`; `scheduler.lock` | `validateBatch` 跳过 `UPDATE_BEFORE`（C3）；中段转换失败留 `ctxFailed=false` 埋下 C1；预检失败漏关匿名 `Scope`（C6）；首写重复查 Catalog 与双次解析语义契约 |
| `afterInitialSync` | `PaimonConnector:511-515`, `PaimonService:1175-1208` | `enterIngress`, `DynamicIngressGuard` | `lifecycle`, `DynamicIngressGuard`, `bindLock`, `commitLock` | **直接丢弃两次 commit 返回的 `CallbackReservation` 列表**，导致源泳道心跳永久挂死（H3） |
| `processControl` (Heartbeat) | `PaimonConnector:662-672`, `PaimonService:1370-1416` | `enterIngress` | `lifecycle`, `coordinator.lock`; `callbackExecutionLock` | 持 `callbackExecutionLock` 与 `activeConsumers=1` 调外部 `flushOffsetCallback` |
| `batchRead` / `batchCount` / `executeCommand` / `queryByAdvanceFilter` | `PaimonConnector:465-481,584-651`, `PaimonService:2781-3332` | `enterIngress`, `PaimonGuardedReader`, `Scope` | `lifecycle`, `stopResources`, `gate` | `executeQueryBatches` 的 `consumer.accept` 绕过 `stopController.run`（M6）；`queryByAdvanceFilter` 忽略所有过滤条件；`PaimonGuardedReader` 失败时可能重复调用 `releaseBatch()` |
| `streamRead` | `PaimonConnector:493-509`, `PaimonService:2422-2731` | **无任何准入守卫！** | 局部线程池 + `BlockingQueue` | 完全绕过 `lifecycle`/`stopController` 导致 `catalog` 释放后使用（C4）；表数超过 CPU 核数永久饿死；空表 `checkpoint()==null` 触发 `ConcurrentHashMap` NPE；恢复时 `nextSnapshotId + 1` 双加跳快照；生产者先推进偏移导致数据丢失 |
| `onStop` / `close()` | `PaimonConnector:100-114`, `PaimonService:3349-3670` | `closeCoordinationLock`, `stopController`, `lifecycle` | 调用方：`closeCoordinationLock` → `gate`；Worker：`lifecycle`, `scheduler.lock`, `this(PaimonService)` → `commitLock` / `callbackExecutionLock` / `stopResources` / `gate` | C1 / C2 / C5 / H1 / F2 / F3 / F4 / F5 / F14 / F15 / M2 / Cascade-1 全部在此交汇 |
| `PaimonAsyncCommitScheduler` | `PaimonAsyncCommitScheduler:151-240`, `PaimonService:1588-1611` | `scheduler.lock`, `enterIngress("scheduler")` | `scheduler.lock` → `coordinator.lock`; `lifecycle`, `commitLock`, `callbackExecutionLock` | 与 `startCloseOperation` 形成 C2 竞态；宽泛 `catch(IllegalStateException)` 在 `STOPPING` 期吞掉真实异常 |

### 4.2 锁序层次 DAG（无静态内部死锁，存在外部回调重入死锁面）

```
PaimonService(this)
  ├──► commitLocks[tableKey]
  │      ├──► PaimonCommitStateStore(this) ──► stopController.gate
  │      ├──► stopResources(this) / Scope.handles(this)
  │      ├──► lifecycle(this) ──► microBatchCoordinator.lock ──► stopController.gate
  │      └──► microBatchCoordinator.lock ──► stopController.gate
  ├──► callbackExecutionLock
  │      ├──► lifecycle(this) ──► microBatchCoordinator.lock ──► stopController.gate
  │      ├──► ConsumerPermit(this) ──► lifecycle(this)
  │      └──► [外部回调 flushOffsetCallback.accept(...)]  ◄── 回调内同步调 close() 将死锁至 stopTimeout
  ├──► lifecycle(this)
  ├──► stopResources(this)
  └──► stopController.gate

PaimonCompactionExecutor.controlLock ──► stopController.gate
closeCoordinationLock ──► stopController.gate
DynamicIngressGuard ──► lifecycle(this)
PaimonAsyncCommitScheduler.lock ──► microBatchCoordinator.lock
PaimonSpillReclaimer.RECLAIM_MONITOR (JVM-wide String.intern()) ──► [SLF4J Appender I/O]  ◄── F11 阻塞全部 ClassLoader
```
