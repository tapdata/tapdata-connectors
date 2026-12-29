# Implementation Plan: Paimon Write Metrics Monitoring (V1.7)

> **Spec**：[`SPEC-paimon-write-metrics-monitoring.md`](../../src/doc/specs/SPEC-paimon-write-metrics-monitoring.md)（V1.7）
> **Design Artifacts**：[`research.md`](research.md) · [`data-model.md`](data-model.md) · [`contracts/metrics-spi.md`](contracts/metrics-spi.md) · [`quickstart.md`](quickstart.md) · [`tasks.md`](tasks.md)
> **Branch / Baseline**：基于 `develop` (`5e4fea9f2a8c4324b19b8f2ca579bbd722639d11`)；Apache Paimon `1.3.2` (`c05f7d1f1b1e5d37e64edab0f2978124d90b64f7`)
> **Revision**：V1.7 — 针对 Codex R7 唯一 P0（零共享 CHM 直接句柄 Compaction 追踪）与 2 组 P2 完成设计修订（待 R8 定向终审准入）。
> **存放约定**：使用独立目录 `connectors/paimon-plus-connector/tasks/write-metrics-monitoring/`，不修改既有 `tasks/plan.md`、`tasks/todo.md` 或 `tasks/spill-owner-isolation/`。

---

## 1. Technical Context

| 维度 | 确定值（已在 `research.md` R1–R7 核实） |
| :--- | :--- |
| **目标模块** | `connectors/paimon-plus-connector` |
| **Java / Maven** | 生产 `<release>8</release>`；测试 `<testRelease>11</testRelease>`；构建 JDK 17 + Maven 3.9.16 |
| **核心依赖** | `paimon-core:1.3.2`、`paimon-common:1.3.2`、`slf4j-api`（传递引入、shade 排除）、Tapdata PDK `Log`；**V1 零新增第三方生产依赖** |
| **异步分发架构** | `PaimonMetricsDispatcher`：SLF4J 引擎通道（1024）、任务 `Log` 通道（256，单一 `taskQueueLock` 原子预留 32 高优先级槽位）、外部 Sink 单一 FIFO 有序邮箱（1024 + 溢出与普通 `REGISTER`/`CLOSE` 异常统一版本屏障清空并退避自愈 `onReconcile`），专用根 `ThreadGroup` + 显式 `setContextClassLoader(null)` 空闲可退线程 |
| **关键既有接缝** | `PaimonConfig`、`spec.json`、`PaimonMicroBatchCoordinator`（只读 `peekMetricsSnapshot`）、`PaimonStopController`（唯一全无锁 `onTerminal` 通知与 `FinalAttempt#hasInitialPrepareBudget()`，唤醒专用 `LockSupport` 单消费者 `metricsControlThread` 与 `lifecycleDrainWip` 无漏关闭交接）、`PaimonService`、`PaimonTableWriteContextFactory`、`PaimonTableWriteContext`（`CommitMessageImpl` 安全提取）、`AbstractPaimonBucketWriterStrategy`（全部 5 个策略统一 `emitToNativeWriter` 计数）、`PaimonCompactionLifecycle`、`PaimonCompactionExecutor`（Layer 1 必达无锁任务账本与 Layer 2 冻结统计分离） |

---

## 2. Project Invariants / Gate Evaluation (V1.7)

以下门禁区分**设计阶段契约就绪（Design Ready）**与**待实施阶段实测验证（Pending Runtime Verification）**，不把静态推导表述为已通过测试：

| Gate | 约束要求 | V1.7 设计评估 | 对应强制验证反例 |
| :--- | :--- | :---: | :--- |
| **G1 Java 8 & 零新增依赖** | 生产代码 `<release>8</release>`；无 `assert` 校验脚本 + 干净 `develop` 临时 worktree 精确树前缀剥离、合法 Maven scope 校验与 5/6 段坐标双向集合相等比对 + 全仓 `*pom.xml` 零变更；唯一 Shade Jar 排除 `org/slf4j/**`；兼容 Surefire 2.22.1 `-Dsurefire.reportNameSuffix` | Design Ready（待 `T029` 实测） | `quickstart.md §1.1 & §3.2–3.3` + `T029` |
| **G2 单向锁序与非阻塞隔离** | 区分既有 Level 0 业务锁与新增 Level 3–4 监控锁单向偏序；STOP 监督线程新增监控调用链全无锁且 Compaction 追踪**零共享 `ConcurrentHashMap`**（`onSubmitted`/`onSubmissionRolledBack`/`CANCELLED_BEFORE_START` 全部仅为直接句柄 `ActiveCompactionTask.state` CAS + `AtomicLong`，运行态由 `AtomicReference` 持有，消除一切直接及经 `controlLock` 间接 CHM 桶锁阻塞）；Connector 全通道异步非阻塞；原生 `CompactTimer` 边界诚实界定 | Design Ready（待 `T011`/`T027` 实测） | `M06`, `M07`, `M19`, `M21`, `M22`, `M23` |
| **G3 STOP / 单消费者终态冻结 / 后台恢复** | `gate` 内发布 `finished=true` + 监督线程 O(1) 无锁 `unpark` + 全量 `volatile`/`Atomic*` 显式可见性 + `parkNanos` 返回重检终态谓词/提前截止点唤醒/非终态中断清理 + `metricsControlThread` 单消费者定稿 + `controlExited` Dekker & `lifecycleDrainWip` 统一定稿后关闭顺序（独立模型验证 4,578 可达态 0 违例）；`FinalAttempt#hasInitialPrepareBudget()` 不可变初始预算证据 | Design Ready（待 `T016`/`T025`/`T027` 实测） | `M08–M13`, `M19`, `M20` |
| **G4 内核风险防护与关联正确性** | 三层异常隔离（含 `AssertionError`）；正交 `CommitObservation` + `CommitMessageImpl` 安全提取 `compactIndexFilesPresent` + `kernelRetryProven` 严格双重守卫（缺失省略且绕过节流）；`attempts - generatedSnapshots`；5 策略统一 `emittedRows`（独立限定三组前提）；Callback 监控准入线性化点；回绕安全 `SlidingBusyWindow`；`-1` 保护与抑制数即时单点结算 | Design Ready（待 `T010`/`T016`/`T019`/`T022`/`T025` 实测） | `M01–M05`, `M15`, `M16`, `M25`, `M26`, `M27` |
| **G5 既有签名向后兼容** | 保留 `PaimonTableWriteContext`、`Factory`、`Lifecycle`、`Executor` 全部既有重载与测试构造器 | Design Ready（待 `T029` 回归） | 既有全部回归 (`T029`) |
| **G6 只读 Prometheus Pull SPI 基础** | 单调 `ReadOnlyCounter`、原子一次性 `HistogramSnapshot`（16 档累计桶）、统一 `result` 标签值域（`success\|failed\|publish_failed`）、按实际 FileIO 最终生效端点/Access Point ARN（含 S3A Access Point、bucket 级与全局覆盖）计算的 `warehouse` 标签 + V2 同库多 Service `task_scope` 隔离、`MetricScopeId` 条件注销、邮箱溢出/普通回调失败退避自愈对账、`maxTrackedTables=1024` 预算 | Design Ready（Pull 适配基础就绪，待 `T010`/`T026` 实测） | `M14`, `M17`, `M18`, `M23`, `M24` |

---

## 3. Architecture Decisions Summary（详见 `research.md` R1–R7）

1. **AD-01 统一非阻塞异步分发与溢出/异常自愈对账**：`PaimonMetricsDispatcher` 为 SLF4J（1024）、任务 `Log`（256，原子预留 32 槽）和外部 Sink（单一 FIFO 有序邮箱 1024 + 溢出及普通 `REGISTER`/`CLOSE` 异常统一版本屏障清空后经条件变量有界指数退避自主唤醒 `onReconcile` 对账 + 定稿后统一关闭屏障）提供严格隔离；分发通道采用 `core=0, max=1, keepAlive=60s` 空闲可退线程，专用控制线程不空闲退出，全线程根 `ThreadGroup` 显式设 `TCCL=null`。
2. **AD-02 严格无锁监控触发 + 专用 `LockSupport` 单消费者控制循环与显式内存可见性**：摒弃 `ScheduledThreadPoolExecutor`，改用专用 `LockSupport.parkNanos` 控制线程 `metricsControlThread`；全量跨线程协调标志声明为 `volatile`/`Atomic*`；`parkNanos` 每次返回必重检 `freezeRequested || stopController.isFinished()`、清除非终态中断标志防空转，并支持新更早截止点无锁 `unpark` 重算；STOP 监督线程新增监控链全无锁（`onTerminalFreezeRequested` 仅 3 条无锁操作）；全部关闭/对账/引用释放统一由定稿后的 `lifecycleDrainWip` 单消费者 `performResourceCloseLocked()` 执行（`M19`/`M20`）。
3. **AD-03 正交 `CommitObservation`、`CommitMessageImpl` 安全提取与严格双重守卫**：拆分 `NativeCommitStatus`/`StateSaveStatus`/`LogicalCommitStatus`，保留 `STATE_SAVE_FAILED` 原生证据（`M04`）；安全判断 `instanceof CommitMessageImpl` 提取 `compactIndexFilesPresent`；新增 `kernelRetryProven` 严格区分“证实零重试”与“证据缺失（`-1L` 省略）”，无新鲜确认报告的提交绕过 10s 节流不按 `0` 混算（`M01–M04`）。
4. **AD-04 单向锁序（Level 0 → Level 4）与零 CHM Compaction 两层分离**：保留既有 Level 0 业务锁嵌套；新增监控叶锁严格单向（`lifecycleRwLock` Level 3a → 单组件叶锁 Level 3b → Dispatcher 队列锁 Level 4）；`PaimonCompactionObserver` **完全不用共享 `ConcurrentHashMap`**，由直接句柄 `ActiveCompactionTask`（`AtomicInteger state` `WAITING→RUNNING→FINALIZED` + 安全发布 `startedAtNanos`）+ `AtomicLong` + `AtomicReference<ActiveCompactionTask> runningTask` 构成 Layer 1 零锁账本，消除一切直接及经 `controlLock` 间接 CHM 桶锁竞争，并与 Layer 2 锁外冻结统计发布分离。
5. **AD-05 5 策略 `emittedRows`、Callback 准入线性化点与不可变初始预算**：全部 5 个桶策略经 `emitToNativeWriter` 统一计数（独立限定跨分区无 before / 带 before 与主键变更三组前提，`M25`）；Callback 与全部监控统计以 `lifecycleRwLock.readLock()` 准入为线性化点、不在 `gate` 内取监控锁（`M26` 三路径）；抑制数当场单点结算（`M27`）；`FinalAttempt#hasInitialPrepareBudget()`（不可变 `allowance > 0`）彻底区分初始预算不足与首次采样前取消（`M11`）。
6. **AD-06 原子 `HistogramSnapshot` + 最终生效 FileIO 端点/Access Point `warehouse` 与统一标签值域**：单叶锁拷贝完整累计直方图快照（`M17`/`M24`）；统一 `result` 为 `success|failed|publish_failed`；`warehouseHash` 按应用 `s3Properties` 后的实际 FileIO 最终生效目标（优先 S3A `accesspoint.arn`，其次 bucket/全局 endpoint，不含凭证）计算，防同路径异端点碰撞（`M18`）。

---

## 4. Component Dependency Graph & Vertical Slices

```text
Phase 1: Setup & Configuration (T001–T004)
  T001 PaimonMetricsConfig ─┬─► T002 PaimonConfig 校验与加载链
                            └─► T003 [P] spec.json (en_US/zh_CN/zh_TW)
                                      └─► T004 PaimonMetricsConfigTest (全加载链 + 边界)
                    │
Phase 2: Foundational Models, Safe Primitives, Async Dispatcher & Registry (T005–T011)
  T005 12 枚举 + MetricScopeId + TableMetricCapabilities + HistogramSnapshot + PaimonMetricDescriptor
    ├──► T006 PaimonMetricEvent (标量/脱敏/11事件) + ReadOnlyMetric + PaimonMetricsSink(含 onReconcile) + PaimonCompactionObserver
    └──► T007 [P] PaimonDualHistogram (原子快照) + SlidingBusyWindow (有符号防回绕) + ThrottledBatchState (公共节流状态)
            │
            ▼ (T006 + T007)
         T008 PaimonManagedMetricGroup + PaimonMetricsRegistry (三层隔离 + createMetricGroup + 权威 snapshotActiveMetrics + 序列预算)
         T009 [P] PaimonMetricsDispatcher (SLF4J + 原子水位 TapLog + 有序邮箱与溢出 onReconcile) + LogMetricsSink + NoopMetricsSink
            │
         T010 [P] PaimonDualHistogramTest + PaimonMetricsRegistryUnitTest (M05 单元, M17, M24)
         T011 [P] LogMetricsSinkTest + PaimonMetricsDispatcherTest (M06 单元, M22, M23)
                    │
      [Checkpoint A: 配置、模型、双模直方图、Registry、异步分发器与 Sink 单元全绿]
                    │
Phase 3: US1 (P1 - MVP) 内核接入、原子终态冻结、常规写入 3 分钟心跳与服务级 Callback (T012–T016)
  T012 PaimonMicroBatchCoordinator#peekMetricsSnapshot (Level 1 纯读) + KernelGaugeSnapshot + 4 作用域 PaimonTableMetricsCollector (含 256 窗口延迟蓄水池)
    │
  T013 PaimonMetricsCoordinator (LockSupport 单线程控制循环 + 5 态机 + 全无锁 onTerminalFreezeRequested + 单消费者 lifecycleDrainWip 关闭交接 + US1 3 分钟心跳与服务级 Callback 汇总)
    │
  T014 PaimonStopController#onTerminal (唯一全无锁通知) & FinalAttempt#hasInitialPrepareBudget() + ActiveCompactionTask 直接句柄模型 + Factory/Context 受保护 Scope 生命周期 + 全 5 策略统一 emitToNativeWriter emittedRows 接缝 + CompactionExecutor 零 CHM Layer 1 最小任务账本
    │
  T015 PaimonService 接入 Coordinator、writeRecords DML、executeCallbacks 三态记录、独占安全采样、DDL 收尾与 recoverRetainedResources 释放
    │
  T016 PaimonMetricsRegistryTest + PaimonWriteHeartbeatTest (真实 Paimon 1.3.2、并发零 CME、3min 心跳、M15, M19, M20, M25, M26)
                    │
      [Checkpoint B (MVP): US1 心跳、原子终态冻结与零泄漏闭环可独立交付]
                    │
        ┌───────────┴───────────┐
        ▼                       ▼
Phase 4: US2 (P1) (T017–T019)   Phase 5: US3 (P1) (T020–T022)
  T017 CommitMetricSnapshot +     T020 CompactionMetricsPolicy (消费 T014 ActiveCompactionTask,
       CommitObservation +             静默 / 30s 节流 / 30s 在途心跳 / SlidingBusyWindow)
       CommitMetricsPolicy        T021 PaimonCompactionExecutor 零 CHM 两层完整观察接入
  T018 Context direct/recovery/        (直接句柄无锁入队/回滚/未启动取消 / AtomicReference 运行态)
       FINAL_COMMIT + Service     T022 CompactionMetricsPolicyTest (M08–M10)
  T019 CommitMetricsPolicyTest
       (M01–M04)
        └───────────┬───────────┘
                    ▼
      [Checkpoint C: US1–US3 核心写入/提交/合并场景全绿]
                    │
Phase 6: US4 (P2) 阶段里程碑汇总、10 类冷却告警与非提交诊断 (T023–T025)
  T023 AlertConditionState + AlertCooldownState + FinalCompactionDecision + AlertMetricsPolicy (原子冷却 + 即时单点抑制结算、30s 独立队列检查、LRU 淘汰、DIAGNOSTIC_FAILURE)
  T024 PaimonTableWriteContext FinalCompactionDecision + PaimonService (afterInitialSync 里程碑、onTerminal 唯一 STOP 汇总、COMPACTION_DISCARDED_ON_STOP、DIAGNOSTIC_FAILURE)
  T025 AlertMetricsPolicyTest + PaimonMetricsLifecycleTest (M11–M13, M16, M27, 里程碑双写)
                    │
      [Checkpoint D: US1–US4 全场景 + 告警 + STOP/恢复闭环全绿]
                    │
Phase 7: US5 (P2) Prometheus SPI 契约、6 类表形态与全通道故障/STOP 隔离 + 开销基准 (T026–T028)
  T026 [P] RecordingPrometheusSink (SeriesKey 级断言) + PaimonMetricsBucketModeIntegrationTest (6 类表形态 + write-only + M14, M17, M18, M23, M24, M25)
  T027 [P] PaimonMetricsIsolationTest (永久阻塞 SLF4J/TapLog/Sink/注册注销回调 + 原生 Histogram/Timer 异常 + M05–M07, M10, M12, M21)
  T028 [P] PaimonMetricsOverheadBenchmarkTest (enableMetrics=false vs true 同基线高频写入锁内开销对比)
                    │
      [Checkpoint E: quickstart Scenario 4 全套 22 个测试套件 (M01–M27 + 既有 STOP/Spill/Compaction/DDL 回归) 经 Surefire 2.22.1 唯一 reportNameSuffix 防假绿脚本全绿]
                    │
Phase 8: Polish & Release Verification (T029)
  T029 clean package 全量回归 + 无 assert 唯一 Shade Jar 校验 + 干净 develop worktree 编译依赖双向全量比对 + 回填 SPEC 实测证据
```

---

## 5. Risk Matrix & Mitigations

| Risk | Severity | Mitigation & Counterexample Proof |
| :--- | :---: | :--- |
| Connector SLF4J / TapLog / 外部 Sink / 生命周期回调永久阻塞或异常失配 | High | `PaimonMetricsDispatcher` 分通道隔离 + 单一 FIFO 邮箱溢出与普通回调失败统一退避自愈 `onReconcile` + 原子任务日志水位 (`M06`, `M07`, `M22`, `M23`) |
| 激活 Paimon 原生 `CompactionMetrics` 后宿主机墙钟回拨触发原生 `CompactTimer` 同步 `WARN` | High | 严禁跨线程轮询 `CompactTimer`；显式界定原生内核边界；验证 STOP 监督路径仍按预算超时入 `FAILED_RETAINED` 且 `enableMetrics=false` 可降级关闭 (`M21`) |
| Terminal 发布与监控冻结竞态窗口 / STOP 监督阻塞 / 写者交接遗漏 | High | `gate` 内唯一 `notifyWinner` + 监督线程 O(1) 全无锁 `unpark(controlThread)` + 专用 `LockSupport` 单消费者定稿 + `controlExited` Dekker & `lifecycleDrainWip` 单消费者关闭交接 (`M12`, `M13`, `M19`, `M20`) |
| 原生 `finally` 监控异常污染提交恢复或 writer 关闭证明 | High | 三层非致命 `Throwable`（含 `AssertionError`）隔离 + 类型安全 NOOP 回退 (`M05`) |
| 提交双快照误报、失败尝试污染、状态保存失败丢原生证据、`filterAndCommit(0)` 复算 | High | 正交 `CommitObservation` + `CommitMessageImpl` 安全提取 + `kernelRetryProven` 严格双重守卫 + `(generationId, identifier)` 去重 (`M01–M04`) |
| Compaction 先完成后登记、未启动取消泄漏、冻结后活动任务残留、迟到 IO 误归类 | High | Layer 1 必达内部任务账本与 Layer 2 锁外冻结统计分离 + `FinalAttempt#hasInitialPrepareBudget()` 不可变初始预算证据 (`M08–M11`) |
| 并发抓取 Histogram `+Inf != count` 或跨仓库/跨端点同路径序列冲突 | Medium | 单叶锁原子 `HistogramSnapshot` + 含规范存储端点的 `warehouse` 标签 + `maxTrackedTables=1024` 预算 (`M14`, `M17`, `M18`, `M24`) |
| `KEY_DYNAMIC` 跨分区多行展开、Callback 记账线性化窗口、LRU 淘汰丢抑制计数 | Medium | 全 5 策略统一 `emitToNativeWriter`（明确 `DEDUPLICATE` 前提）+ Callback 监控准入线性化点 + 抑制数即时单点结算 (`M25`, `M26`, `M27`) |

---

## 6. Unified Counterexample Traceability Matrix (M01–M27)

唯一事实源追踪表（与 `SPEC §8`、`tasks.md`、`quickstart.md Scenario 4` 1-to-1 对齐）：

| ID | 反例场景 | 负责任务 | 验证测试类 |
| :---: | :--- | :---: | :--- |
| M01 | `APPEND+COMPACT` 无重试（`attempts=2, snapshots=2`）：T019 验证 `kernelRetryProven=true && kernelRetryCount=0`；T025 验证真实 `AlertMetricsPolicy` 发射 0 条 `COMMIT_RETRY` 告警 | T017–T019, T025 | `CommitMetricsPolicyTest`, `AlertMetricsPolicyTest` |
| M02 | `APPEND` 成功、`COMPACT` 失败，不虚报合并落地与确认文件/重试字段（省略而非输出 0） | T017–T019 | `CommitMetricsPolicyTest` |
| M03 | direct commit 异常、`filterAndCommit` 返回 `0`，不复算文件数且绕过 10s 节流 | T017–T019 | `CommitMetricsPolicyTest` |
| M04 | Snapshot 确认后 `stateSave` 失败，准确区分且保留原生成功/重试/文件证据 | T017–T019 | `CommitMetricsPolicyTest` |
| M05 | `Histogram.update` 抛异常（含 `AssertionError`），pending/异常/恢复/中断不变 | T008, T010, T027 | `PaimonMetricsRegistryUnitTest`, `PaimonMetricsIsolationTest` |
| M06 | SLF4J 或 Sink `onEvent` 永久阻塞，写入与 STOP 超时正常推进（区分既有 `Service:1536`） | T009, T011, T027 | `PaimonMetricsDispatcherTest`, `PaimonMetricsIsolationTest` |
| M07 | `onMetricRegistered` / `onMetricGroupClosed` / `close` 阻塞，不影响 Factory/DDL 关闭 | T009, T027 | `PaimonMetricsIsolationTest` |
| M08 | Compaction 在 `submit` 返回前完成，或提交准入后遇冻结再终结，Layer 1 `runningTask`、`waitingTasks`、`runningTasks` 均归零 | T014, T020–T022 | `CompactionMetricsPolicyTest` |
| M09 | 未启动 Callable 即被取消（含冻结后取消退场），Layer 1 直接句柄 `CAS(WAITING→FINALIZED)` 清理 `waitingTasks` 且无冻结后统计发布 | T014, T020–T022 | `CompactionMetricsPolicyTest` |
| M10 | 取消后出现迟到独立 `IOException`，保留既有硬失败审计（T022 验 Observer Outcome；T025/T027 验 `COMPACTION_FAILED` 告警与隔离） | T021–T022, T025, T027 | `CompactionMetricsPolicyTest`, `AlertMetricsPolicyTest`, `PaimonMetricsIsolationTest` |
| M11 | STOP 最终合并全分支：`allowance<=0` (`!hasInitialPrepareBudget()`) → `BUDGET_EXHAUSTED`；正预算在 `ready=true` 后至首次采样前即取消 → `STOP_CANCELLED`；原生失败 → `NATIVE_FAILURE`；`admitFinalCommit` 胜出 → `discarded=false` | T014, T023–T025 | `PaimonMetricsLifecycleTest` |
| M12 | `FAILED_RETAINED` 后无二次 `close()`，监控非阻塞立即冻结且 5s 后台恢复释放不重发终态 | T013–T016, T024–T025, T027 | `PaimonMetricsLifecycleTest`, `PaimonMetricsIsolationTest` |
| M13 | 构造回滚首次失败、后台多次恢复后最终成功，Scope 精确注销一次 | T014, T024–T025 | `PaimonMetricsLifecycleTest` |
| M14 | DDL 重建后旧代次迟到注销通知，不影响新代次导出序列 | T008, T026 | `PaimonMetricsBucketModeIntegrationTest` |
| M15 | 原生采样 `18 → -1 → 19`，实际新增抢占仅 `1` | T012, T016 | `PaimonWriteHeartbeatTest` |
| M16 | 同一 90% 高水位快照被重复读取，不满足连续两次越界 | T023, T025 | `AlertMetricsPolicyTest` |
| M17 | Histogram 输入 `10,000` 个样本，累计 `count`/`sum`/16 档桶准确 | T007, T010, T026 | `PaimonDualHistogramTest`, `PaimonMetricsBucketModeIntegrationTest` |
| M18 | 异库同名表、异端点/异 Access Point 同路径（含 S3A `fs.s3a.bucket.<bucket>.accesspoint.arn`、bucket 级 `fs.s3a.bucket.<bucket>.endpoint` 与全局 `fs.s3a.endpoint` 覆盖）经最终生效目标 `warehouse` 标签隔离 + 同库两 Service 经独立 Registry / V2 `task_scope` 隔离服务级 Callback 序列 | T005, T008, T026 | `PaimonMetricsBucketModeIntegrationTest` |
| M19 | 暂停**竞争路径持锁者**（已准入 `readLock` 读者、控制循环执行者、Dispatcher 队列锁持有者、以及三方竞争场景：worker A 终结退出 + close worker C 在 `controlLock` 内执行无共享 CHM 的 `onSubmitted` + STOP 监督线程发起 `cancelForStop` 取消 B 与 `onTerminal`）：STOP 监督线程仍独立按预算立即返回（零直接/间接桶锁竞争、零互等）、此时汇总尚未定稿且新迟到读者被无锁快检拒绝；释放竞争者后由 `metricsControlThread` 唯一一次定稿 `SERVICE_STOP_SUMMARY` 且活跃计数归零（并含无后续业务事件的提前截止点唤醒与非终态中断恢复测试） | T013–T016 | `PaimonWriteHeartbeatTest` |
| M20 | 三类确定性并发交错（全量 `volatile`/`Atomic*` 可见性与统一定稿后关闭顺序）：① 定稿写者检查关闭标志后解锁前收到 `onResourcesClosed` → 最终必入 `RESOURCES_CLOSED`；② 后台恢复先于 `onTerminal` 到达 → 仅保留请求不提前关 Sink，按序定稿、注销与最终对账均仅一次；③ 最后读者与双写者竞争 → 汇总一次、Scope 清零、无遗漏请求（T016 验 MVP 字段；T025 验完整全诊断字段） | T013–T016, T025 | `PaimonWriteHeartbeatTest`, `PaimonMetricsLifecycleTest` |
| M21 | 原生 `CompactTimer` 异常叠加 SLF4J 阻塞，STOP 监督仍按预算入 `FAILED_RETAINED` 且 `enableMetrics=false` 可降级 | T027 | `PaimonMetricsIsolationTest` |
| M22 | 多生产者并发争抢任务日志最后 33 个槽位，高优先级预留 32 槽严格原子不突破 | T009, T011 | `PaimonMetricsDispatcherTest` |
| M23 | 外部 Sink 邮箱溢出（旧 REGISTER 在队 + CLOSE 溢出）、空闲邮箱普通 `REGISTER`/`CLOSE` 抛错自动退避自愈、及 `onReconcile` 首调抛错重试，最终经版本屏障与关闭屏障归零 | T008–T009, T011, T026 | `PaimonMetricsDispatcherTest`, `PaimonMetricsBucketModeIntegrationTest` |
| M24 | 多线程并发更新与抓取 `ReadOnlyHistogram#snapshot()`，恒满足 `+Inf == count` 且快照不可变 | T007, T010, T026 | `PaimonDualHistogramTest`, `PaimonMetricsBucketModeIntegrationTest` |
| M25 | 全 5 策略 `emittedRows` 接缝与独立三组前提：跨分区无 before（`DEDUPLICATE`+旧索引+主键不变+关主键更新检测 → 2 次）、跨分区带 before（`DEDUPLICATE`+旧索引+主键不变 → 3 次）、主键变更（开主键更新检测+完整 before+无冲突 → 2 次）及 `RowKindFilter` 边界 | T014–T016, T026 | `PaimonWriteHeartbeatTest`, `PaimonMetricsBucketModeIntegrationTest` |
| M26 | 多表依赖 source lane 的 Callback 三路径：① 冻结前完成三态计数准确；② `completeCallback` 发布后但在监控准入前暂停遇冻结确定性丢弃（不触碰 `gate`）；③ 冻结后在途返回（`PaimonBoundedStopTest:96–118`）由冻结安全拦截 | T015–T016 | `PaimonWriteHeartbeatTest` |
| M27 | `maxAlertKeys=4096` 满表 LRU 淘汰，因抑制数即时单点结算，`alertsSuppressedTotal` 零丢失零重复 | T023, T025 | `AlertMetricsPolicyTest` |
