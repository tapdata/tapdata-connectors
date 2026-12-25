# Research & Architecture Decisions: Paimon Write Metrics Monitoring (V1.7)

> **Feature**: `write-metrics-monitoring`
> **Source Spec**: [`SPEC-paimon-write-metrics-monitoring.md`](../../src/doc/specs/SPEC-paimon-write-metrics-monitoring.md)（V1.7）
> **Baseline**: connector `develop` (`5e4fea9f2a8c4324b19b8f2ca579bbd722639d11`) · Apache Paimon `1.3.2` (`c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`)
> **Revision**: V1.7 — 闭环解决 Codex R7 唯一 P0（彻底消除 Compaction 追踪对共享 `ConcurrentHashMap` 的全部依赖）与 2 组 P2 建议。

---

## R1. 全通道非阻塞分发、原子优先级与生命周期对账（P0-01 / R2-P0-01 / R2-P1-03 / P1-16）

### Decision
1. **Connector 侧全异步非阻塞分发（`PaimonMetricsDispatcher`）**：
   - **SLF4J 主通道**：容量 `1024`，满丢弃计 `droppedEngineEvents`，禁用 `CallerRunsPolicy`。
   - **Tapdata 任务 `Log` 副通道**：单一短叶锁 `taskQueueLock` 保护容量 `256` 的 `ArrayDeque`：
     - 普通 `WARN` 仅在 `queue.size() < 224`（`capacity - priorityHeadroom`）时原子入队，彻底消除多生产者争抢最后 33 槽位的竞态（`M22`）；
     - 高优先级（`INITIAL_SYNC_SUMMARY`、`SERVICE_STOP_SUMMARY`、`ERROR` 告警）允许使用全部 `256` 槽位；若满且队内存在非高优先级 `WARN`，弹出最旧 `WARN` 腾槽（计入 `droppedTaskLogs`）以保障里程碑与 `ERROR` 送达。
   - **外部/V2 Sink 单一有序邮箱 + 溢出/异常统一自愈对账（R3-P1-02 / R4-P1-05 & `M23`）**：每个外部 Sink 独占 1 个 FIFO 有界邮箱（容量 `1024`），每条 `REGISTER`/`CLOSE` 命令携带注册表单调 `registryVersion`。无论是生命周期命令溢出，还是正常出队执行 `onMetricRegistered`/`onMetricGroupClosed` 抛出非致命异常，均计数（`lifecycleDispatchOverflows` / `sinkFailures`）并在 `mailboxLock` 内**清空邮箱中所有陈旧生命周期命令**（防旧 `REGISTER` 复活已关闭 Scope）、递增 `reconcileEpoch`、置 `needsReconcile = true`。当 `needsReconcile == true` 时，即使邮箱空闲，工作线程也通过条件变量有界指数退避（默认 `100ms → 5s`，测试可注入）自主唤醒重试：锁外获取带 `snapshotVersion` 的权威活跃快照（`snapshotActiveMetrics()`）并调用 `sink.onReconcile(snapshotVersion, live)`；成功且 `reconcileEpoch` 未变时清 `needsReconcile` 并推进 `lastReconciledVersion = snapshotVersion`（丢弃 `<= lastReconciledVersion` 旧命令）；抛错计 `sinkFailures` 并继续退避重试；资源关闭时立即打断退避，最终空快照最多尝试 3 次。成功或用尽预算后均调用 `sink.close()` 并释放邮箱资源。
   - **ClassLoader 友好线程与显式 `TCCL=null`（R3-P2-02 / R6-P1-01）**：核实 `PaimonBackgroundThreads.java:27` 会保留调用方 TCCL，因此全部监控线程使用独立根 `ThreadGroup` 工厂并**显式执行 `worker.setContextClassLoader(null)`**（对齐 `PaimonStopResources.java:13`）。各分发通道的 worker 配置 `core=0, max=1, keepAlive=60s`。独立 launcher 在运行期预启动且不超时，避免由业务线程构造线程。只要仍有 worker，启动确认就保留队列中的任务并稍后复查。终态汇总入队后，日志通道排空并关闭，外部 Sink 的 launcher 启用 60 秒空闲超时，允许迟到的资源关闭请求重启。**专用控制线程 `metricsControlThread`** 为单一 `daemon` 控制线程（不使用空闲退出池），从 `init()` 持续运行至 `TERMINAL_FROZEN` 并执行单消费者关闭排空后退出 `run()`。`SERVICE_STOP_SUMMARY` 入队自带标量事件与目标 `Log` 引用，所有残余 Scope 注销、外部 Sink 最终对账与引用清理由定稿后的 `performResourceCloseLocked()` 统一执行。
2. **Paimon 1.3.2 原生 `CompactTimer` 同步日志副作用边界（R2-P0-01 & M21）**：
   - 核实源码：`TableWriteImpl#withMetricRegistry` → `AbstractFileStoreWrite#withMetricRegistry` (L473) → `KeyValueFileStoreWrite:294–296` / `BucketedAppendFileStoreWrite:96–98` 激活 `CompactionMetrics.Reporter`；`CompactTask:45–96` 在 worker 线程调用 `CompactTimer#start/finish`（读 `System.currentTimeMillis()`），若墙钟回拨抛出 `IllegalArgumentException`，`MetricUtils#safeCall:26–31` 同步调用 `LOG.warn(...)`。
   - **决策**：不篡改 Paimon 1.3.2 字节码；彻底禁止跨线程轮询 `CompactTimer`（消除并发调用引发的计时异常）；将原生宿主机墙钟回拨同步 `WARN` 明确界定为 Paimon 内核固有边界（与 `FileStoreCommitImpl:414` 同步 `LOG.info`、既有 `Service:1536` `getAsyncCommitLog().debug` 同类）；确保即便 Compaction worker 阻塞于原生同步日志，`PaimonStopController` 监督路径仍按预算超时并进入 `FAILED_RETAINED`（`M21`），且 `enableMetrics=false` 可完全跳过 `withMetricRegistry` 作为应急降级开关。

---

## R2. 三层异常隔离边界（P0-02）

### Decision
- **原生指标适配层**（`PaimonManagedMetricGroup`、`PaimonDualHistogram`、Counter/Gauge 代理）、**观察层**（Observer/Collector/Coordinator）、**输出层**（Dispatcher/Sink）各自捕获全部非致命 `Throwable`，**仅放行** `VirtualMachineError` 与 `ThreadDeath`（显式捕获 `RuntimeException`、`LinkageError`、`AssertionError` 并计数 `metricsInternalErrors`）。
- 指标注册方法异常时返回类型正确的 NOOP 实例（绝不返回 `null`）。`M05` 必须断言 `pendingCommits`、原始业务异常对象、`filterAndCommit` 次数、`controlFailure` 与线程中断状态均与关闭监控时完全一致。

---

## R3. 严格无锁监控触发 + 零 CHM Compaction 追踪 + 单消费者控制循环协议（P0-03 / R2-P0-02 / R3-P0-01 / R4-P0-01 / R5-P0-01 / R5-P1-01 / R6-P0-01 / R6-P1-01 / R7-P0-01 / M19 / M20）

### Decision
1. **门禁内发布（Level 2，零外部调用）**：`PaimonStopController` 在 `synchronized (gate)` 内唯一一次 `if (!finished)` 翻转 `finished = true`、写入 `terminal` 并设局部 `boolean notifyWinner = true`；释放 `gate` 并 `completed.countDown()` 后，仅由 `notifyWinner == true` 的唯一线程在锁外调用**新增监控链严格 O(1) 全无锁**的 `onTerminal(terminal)`。
2. **专用 `LockSupport.parkNanos` 控制循环 + 零 `ConcurrentHashMap` 直接句柄 Compaction 追踪（彻底消除 R5-P0-01 / R6-P0-01 / R7-P0-01）**：
   - `PaimonMetricsCoordinator` 摒弃 `ScheduledThreadPoolExecutor`，采用单一专用 `LockSupport.parkNanos` 控制线程 `metricsControlThread`（根 `ThreadGroup` + `TCCL=null` + `daemon`，不使用 `keepAlive=60s` 空闲退出池）。`onTerminalFreezeRequested(Terminal)` 在监督线程上**仅执行三条无锁指令**：`volatile pendingTerminal = terminal; volatile freezeRequested = true; LockSupport.unpark(controlThread);`——零 `shutdownNow()`、零 `lifecycleRwLock`、零多表循环、零 Level 4 队列锁！
   - 核实 OpenJDK 8 `ConcurrentHashMap`（`putVal` L966–984、`replaceNode` L1050–1071）在 `put` 与 `remove` 均会进入桶锁 `synchronized (f)`；即便移除取消回调的 `remove()`，若 `onSubmitted` 仍在 `controlLock` 内执行 `put()`，当 worker A 持同桶锁暂停、close worker C 持 `controlLock` 调 `onSubmitted` 时，STOP 监督线程仍会被 `controlLock → CHM 桶锁` 间接阻塞（R7-P0-01）。
   - **终极零锁解法**：`PaimonCompactionExecutor` 单表固定为单 worker（`1, 1`），因此**完全移除共享 `ConcurrentHashMap`**！等待任务仅由 `TaskState` 持有的直接句柄 `ActiveCompactionTask`（`AtomicInteger state`: `WAITING(0) → RUNNING(1) → FINALIZED(2)`）+ `AtomicLong waitingTasks` 表达；运行任务由单一无锁 `AtomicReference<ActiveCompactionTask> runningTask` + `AtomicLong runningTasks` 表达：
     - `onSubmitted`（`controlLock` 内）：仅 `new ActiveCompactionTask(taskId, submittedAtNanos)` + `waitingTasks.getAndIncrement()`（若 `0→1` 则无锁 `unpark` 提前唤醒控制线程），零共享 Map、零桶锁！
     - `onSubmissionRolledBack`（`controlLock` 内）与 `CANCELLED_BEFORE_START`（锁外，可能在监督线程）：仅 `if (handle.state.compareAndSet(WAITING, FINALIZED)) waitingTasks.decrementAndGet();`——100% 无锁！
     - `onStarted`（worker 线程）：先写 `handle.startedAtNanos = startedAtNanos`，再以 `handle.state.compareAndSet(WAITING, RUNNING)` 安全发布（JLS §17.4.5），原子转换 `waitingTasks--`/`runningTasks++`、`runningTask.set(handle)` 并无锁唤醒控制线程调度 30s 在途检查！
     - worker `onTerminal`（锁外）：`int prev = handle.state.getAndSet(FINALIZED)`，若 `prev == RUNNING` 则 `runningTask.compareAndSet(handle, null)`、`runningTasks.decrementAndGet()` 并闭合 `SlidingBusyWindow`；随后进入 Layer 2 冻结保护统计发布。无锁保证严格限定于新增监控调用链（既有 `cancelForStop` 仍保留原 `controlLock` 与 `delegate.shutdownNow()`）。
3. **显式 JLS §17.4.5 可见性 + `LockSupport` 退出谓词/提前截止点/中断防空转 + 统一定稿后关闭顺序（彻底消除 R5-P1-01 / R6-P1-01 / R7-P2-01）**：
   - **跨线程协调字段全部为 `volatile` / `Atomic*`**：`volatile pendingTerminal`、`volatile freezeRequested`、`volatile resourcesCloseRequested`、`volatile terminalFinalized`、`volatile resourcesClosed`、`volatile controlThread`、`volatile controlExited`、`AtomicInteger lifecycleDrainWip`。
   - **提前截止点唤醒与非终态中断防空转（R7-P2-01）**：新产生更早截止点（10s Commit 节流桶、30s Compaction 节流桶、`waitingTasks` `0→1`、任务进入 `RUNNING`）时调用无锁 `LockSupport.unpark(controlThread)` 立即重算最小等待时间；每次 `parkNanos` 返回先检查 `if (freezeRequested || stopController.isFinished()) break;`；若非终态且 `Thread.interrupted()` 为真，清除非终态中断标志并再次复检终态谓词，防止 OpenJDK 8 `Parker::park`（`os_linux.cpp:5839–5844`）残留中断标志引发 CPU 空转；**唯有终态谓词成立才退出周期循环并进入 `writeLock` 定稿**。
   - **唯一终态定稿与统一关闭顺序**：`metricsControlThread` 退出循环后独占获取 `lifecycleRwLock.writeLock().lock()` 排空已准入微秒级读者，取 `t = (pendingTerminal != null) ? pendingTerminal : stopController.terminal()` 定稿唯一 `SERVICE_STOP_SUMMARY`，置 `terminalFinalized = true` 并通知 `dispatcher.onTerminalFrozen()`，释放 `writeLock()` 后**先**置 `volatile controlExited = true; volatile controlThread = null;`，再调用 `drainCloseAsSingleConsumer()` 并退出线程。`onResourcesClosed()` **仅**置 `volatile resourcesCloseRequested = true;` + `LockSupport.unpark(ct)` + `if (controlExited) drainCloseAsSingleConsumer();`——提前到达时绝不直接关闭 Sink 或释放引用，全部残余 Scope 注销、最终 Sink 唤醒对账/关闭及强引用释放均统一在定稿后的 `performResourceCloseLocked()` 中由 `AtomicInteger lifecycleDrainWip` 单消费者循环执行一次（独立模型核验 1/2/3 并发关闭 168 / 876 / 4,578 状态均 0 违例收敛）。

---

## R4. 正交 `CommitObservation` 模型（P0-04 / R2-P1-01 / P1-01 / P1-12）

### Decision
1. 拆分四个正交状态维度：
   - `NativeCommitStatus`：`DIRECT_CONFIRMED` | `FILTER_RECOMMITTED` | `FILTER_ALREADY_COMMITTED` | `UNKNOWN_OR_FAILED`
   - `StateSaveStatus`：`SUCCEEDED` | `FAILED` | `NOT_ATTEMPTED`
   - `LogicalCommitStatus`：`CONFIRMED` | `STATE_SAVE_FAILED` | `FAILED_OR_UNKNOWN`
   - 独立计数与去重键：`(generationId, identifier, nativeCallSeq)` + `nativeCommitCalls` + `connectorRetryCount` + `kernelRetryCount`。
2. **保留 `STATE_SAVE_FAILED` 原生证据与严格双重守卫（R4-P1-03 & M04）**：新增 `CommitObservation.kernelRetryProven`（`nativeConfirmed && kernelReportFresh && kernelSnapshot != null`），`kernelRetryCount` 在未证实时为 `-1L` 且在 `commit_completed`/`COMMIT_RETRY` 中省略（区分“证实零重试”与“无法确认”）；10s 普通提交聚合亦严格要求 `nativeConfirmed && kernelReportFresh && kernelSnapshot != null`（未证实提交绕过节流，绝不把未知文件数按 `0` 计入 `commit_summary`）。当 `kernelRetryProven == true` 时，即便随后 `stateSaveStatus == FAILED`，依然保留 `kernelRetryCount`、去重文件计数与 `compactionPayloadProven` 证据！
3. **经 `CommitMessageImpl` 安全提取 Index-only Compact（R3-P1-04 / R4-P1-02）**：核实 `CommitMessage` 接口仅有 `partition/bucket/totalBuckets`，`compactIncrement()` 属于 `CommitMessageImpl`（L83）。监控提取严格使用 `if (msg instanceof CommitMessageImpl)` 检查 `compactIncrement().newIndexFiles()/deletedIndexFiles()`；未知类型仅监控降级为 `false`，绝不改变 `PaimonNativeWriteAccess#hasFinalCompaction` 及业务异常语义。
4. **独立 `DIAGNOSTIC_FAILURE` 事件（R2-P1-07）**：非提交阶段（`WRITE|OFFSET_CALLBACK|DDL|STOP_CONTROL`）的粘滞/致命失败发 `EventType.DIAGNOSTIC_FAILURE` 到 SLF4J `ERROR`，绝不混入 `COMMIT_FAILED`。
5. **Offset Callback 服务级归属与监控准入线性化点（R2-P1-04 / R3-P1-06 / R4-P1-04 & M26）**：`CallbackReservation` 可依赖多张表，归属 Service 级；区分 `success` / `failed` / `publish_failed`（对应事件字段 `offsetCallbacksSucceeded` / `offsetCallbacksFailed` / `offsetCallbackPublishFailed` 及统一 Prometheus 标签 `result`）。所有监控记账以 `lifecycleRwLock.readLock()` 准入为线性化点（绝不在 `PaimonStopController.gate` 内反向获取监控锁），`M26` 显式验证三路：冻结前完成并准入、业务 `completeCallback` 发布后但在监控记账前暂停遇冻结（确定性丢弃不污染终态）、以及冻结后在途返回（`PaimonBoundedStopTest:96–118`）。

---

## R5. 锁顺序、`emittedRows` 口径与回绕安全 `SlidingBusyWindow`（R2-P1-02 / R2-P1-04 / R2-P2-03）

### Decision
1. **区分既有业务锁与新增监控锁序 + 零 CHM Compaction 两层分离（R3-P1-05 / R4-P1-06 / R5-P0-01 / R6-P0-01 / R7-P0-01）**：保留既有 Level 0 业务锁嵌套（如 `Service:1193–1202`）；新增监控组件严格遵守 Level 0 → Level 1 → Level 2 → Level 3a (`lifecycleRwLock`) → Level 3b (单组件叶锁) → Level 4 (Dispatcher 队列锁)。`peekMetricsSnapshot` 在 `Coordinator.lock`（Level 1）内只读复制 3 标量；`PaimonCompactionObserver` **完全不使用共享 `ConcurrentHashMap`**，严格拆分为两层：① **Layer 1 零锁直接句柄任务账本**（`onSubmitted` 在 `controlLock` 内仅创建 `ActiveCompactionTask(WAITING)` 句柄 + `AtomicLong waitingTasks` 递增，零共享 Map；`onSubmissionRolledBack` 与锁外 `CANCELLED_BEFORE_START` 均仅执行直接句柄 `CAS(WAITING→FINALIZED)` + `waitingTasks.decrementAndGet()`；worker `onStarted` 先写 `startedAtNanos` 再 `CAS(WAITING→RUNNING)` 安全发布并写入 `AtomicReference<ActiveCompactionTask> runningTask`；worker `onTerminal` 锁外无条件 `getAndSet(FINALIZED)`、`runningTask.compareAndSet(handle, null)`、`runningTasks.decrementAndGet()` 并闭合 `SlidingBusyWindow`）；② **Layer 2 受冻结保护统计发布**（仅非 `CANCELLED_BEFORE_START` 终结在完成 Layer 1 清理后、严格在 `controlLock` 外进入 `lifecycleRwLock.readLock()` 判定是否更新统计与发事件）。
2. **统一 5 策略 `emittedRows` 接缝与独立前提矩阵（R3-P1-03 / R4-P2-01 / R5-P2-01 & M25）**：`AbstractPaimonBucketWriterStrategy` 提供 `emitToNativeWriter(row)` / `emitToNativeWriter(row, bucket)`，由全部 5 种策略（`HashFixed`/`HashDynamic`/`KeyDynamic`/`BucketUnaware`/`Postpone`）统一调用并计数。`M25` 独立限定三组前提：① 跨分区无 before（`DEDUPLICATE`、旧索引存在、主键不变、关闭主键更新检测 → 2 次）；② 跨分区带 before（`DEDUPLICATE`、旧索引存在、主键不变 → 3 次）；③ 主键变更（开启主键更新检测、完整 before、新主键无跨分区冲突 → 2 次）；并核实 `TableWriteImpl:184–193` `RowKindFilter` 边界。
3. **回绕安全 `SlidingBusyWindow`（R2-P2-03）**：
   - 全部时间比较采用有符号差值：若 `hasLastNanos && (nowNanos - lastNanos) < 0L` 则钳制为 `lastNanos`（禁用 `Math.max(lastNanos, nowNanos)`）。
   - 定义精确区间交集：`W = 60s`；空窗口返回 `0.0`；已完成区间 `[s, e]` 与 `[now - W, now]` 用有符号差值求交；运行超 `60s` 活跃区间贡献满窗 `W`（`1.0`）；取消任务于 `run()` finally 闭合区间，`CANCELLED_BEFORE_START` 贡献 `0`。
4. **原生 Compaction 聚合大小 Gauge 替代声明（P1-04）**：明确 `CompactionMetrics.{max/avgCompactionInputSize, OutputSize}` 因 worker 非 volatile 写，刻意由 Connector `PaimonCompactionObserver` 精确单次 `CompactResult` 统计替代，不跨线程读取。

---

## R6. 原子 `HistogramSnapshot`、全局 Prometheus 序列隔离与精确 `FinalCompactionDecision`（R2-P1-05 / R2-P1-06 / P1-03 / P1-11）

### Decision
1. **原子一次性 `HistogramSnapshot`（M17 / M24）**：`ReadOnlyHistogram` 只暴露 `HistogramSnapshot snapshot()`，在 `PaimonDualHistogram` 单一叶锁内原子拷贝 `count`、`sumSeconds`、`upperBoundsSeconds`、`cumulativeBucketCounts`（防御性拷贝）、`windowP95Millis`、`windowMaxMillis`，并发抓取恒满足 `+Inf == count` 且累计桶单调。
2. **导出序列隔离、最终生效 FileIO 端点/Access Point `warehouseHash` 与 `result` 标签统一（R3-P1-07 / R4-P2-02 / R5-P2-02 / R6-P2-01 & M18）**：统一 `result` 值域为 `success|failed|publish_failed`；核实 `PaimonService.java:425–469` 与 Hadoop 3.3.6 `S3AFileSystem:966–974`、`S3AUtils:1152–1182` 支持 `fs.s3a.bucket.<bucket>.accesspoint.arn`（优先于普通 endpoint）、bucket 级 `fs.s3a.bucket.<bucket>.endpoint` 及全局 `fs.s3a.endpoint`，因此 `warehouseHash` 必须在应用全部 `s3Properties`/存储选项后的实际 FileIO 路径上按优先级解析最终生效目标身份（S3A 依次查 `fs.s3a.bucket.<bucket>.accesspoint.arn` → `fs.s3a.bucket.<bucket>.endpoint` → `fs.s3a.endpoint` → `s3Endpoint`；Paimon S3 查最终 `s3.endpoint`；OSS 查 `fs.oss.endpoint`/`ossEndpoint`；HDFS 查权威 host:port；本地取 `local`），剥离凭证密钥后与规范 `getFullWarehousePath()` 计算 12 位 SHA-256；同库多 Service 在 V2 共享全局 Registry 时由 Engine 注入稳定 `task_scope` 常量标签（或按任务独立 Registry）隔离服务级序列，V1 在 `RecordingPrometheusSink` 中覆盖异库、异端点、S3A 全局/bucket 级端点与 Access Point ARN 覆盖及同库多 Service 验证。
3. **修复 `FinalCompactionDecision` 不可达及先于采样取消分支（R3-P1-01 / R4-P1-01 & M11）**：核实 `PaimonStopController.java:172–190,348` 中 `beginFinal()` 返回前已设 `ready=true`，正预算任务可能在首次采样 `permitsPrepare()` 前被监督线程取消。因此在 `FinalAttempt` 新增只读方法 `hasInitialPrepareBudget()`（返回创建时在 `gate` 内固定的不可变 `allowance > 0`），决策优先级严格为：`admitFinalCommit` 胜出 → `discarded=false`；`!attempt.hasInitialPrepareBudget()` → `BUDGET_EXHAUSTED`；`attempt.cancelRequested()` → `STOP_CANCELLED`（含首次采样前取消）；`controller.isRetained()` → `BUDGET_EXHAUSTED`；原生最终合并普通失败 → `NATIVE_FAILURE`。
4. **抑制数即时单点结算（R3-P1-06 & M27）**：每次冷却抑制时当场同步递增 `ServiceLifetimeStats.alertsSuppressedTotal` 与 `cooldown.suppressedCount`（仅作下次发射 `suppressedSinceLast` 展示用）；无论后续再发射、4096 满表 LRU 淘汰还是关闭，总抑制数永不重复、永不丢失。

---

## R7. 兼容 Surefire 2.22.1 且防优化剥离的验证脚本（R2-P2-01 / R3-P2-01 / R4-P1-07 / R4-P2-05）

### Decision
- 核实 `connectors/pom.xml:279–283` 固定 `maven-surefire-plugin:2.22.1`，其 `plugin.xml` 未给 `reportsDirectory` 绑定 `${surefire.reportsDirectory}`，但明确绑定 `${surefire.reportNameSuffix}`（且 `StatelessXmlReporter` / `WrappedReportEntry#getReportName(String)` 字节码证实生成 `TEST-{fqn}-{suffix}.xml` 与 `testsuite/@name="{fqn}({suffix})"`）。因此 `run_verified_tests` 每轮生成唯一 `run_suffix` 传入 `-Dsurefire.reportNameSuffix="$run_suffix"`，校验精确文件名、`testsuite/@name == f"{fqn}({run_suffix})"`、`executed > 0`、`skipped == 0`、`failures == 0`、`errors == 0`，结束后清理本轮后缀文件。
- 编译依赖全量比对与 Shade Jar 校验**全部禁用 Python `assert`**（改用显式 `if ...: fail(...)` 退出码 `1`，免疫 `python3 -O`）；依赖比对在临时 `git worktree add --detach` 的干净 `develop` 基线上实时生成基线树，使用精确树形缩进前缀正则 `^(?:(?:\|  |   ))*(?:\+- |\\- )(.+)$` 保留 `-foo` 等合法 groupId 前导 `-`，完整解析 5 段（`g:a:t:v:s`）与 6 段含 classifier（`g:a:t:c:v:s`）及含 `+`/`~` 等特殊后缀版本的 Maven 坐标并严格校验末段 scope 属于 Maven 合法 scope 枚举（不可识别行或非法 scope 直接失败退出，消除 R5-P2-03 & R6-P2-02 假绿边界），校验双向集合相等 `curr == base`、`len(curr) >= 2` 且含 `paimon-core`、零禁止 SDK、全仓 `*pom.xml` 相对 `develop` 零变更。
