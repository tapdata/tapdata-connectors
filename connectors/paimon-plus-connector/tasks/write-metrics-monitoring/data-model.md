# Data Model: Paimon Write Metrics Monitoring (V1.7)

> **Feature**: `write-metrics-monitoring`
> **Source Spec**: [`SPEC-paimon-write-metrics-monitoring.md`](../../src/doc/specs/SPEC-paimon-write-metrics-monitoring.md)（V1.7）
> **Canonical Constraint Registry**: 本文档为全部实体、受约束字段、逐事件字段契约与状态迁移的唯一事实源（供 `tasks.md` 精确引用 `Entity.field`）。
> **Monotonic Clock Rule**: 所有 `*Nanos` 字段允许任意有符号 `long`；初始化状态由独立 `boolean` 标志表达；全部时间顺序与超时比较必须使用有符号差值（`nowNanos - prevNanos`），严禁使用 `Math.max` 或 `>= 0` 哨兵。

---

## 1. Configuration & Capability Entities

### Entity: `PaimonMetricsConfig`
不可变服务级配置对象（生命周期内不可变；允许表级规范化同值，拒绝不同值或非法值）：

| Field | Type | Required | Constraints / Default | Notes |
| :--- | :--- | :---: | :--- | :--- |
| `enableMetrics` | `boolean` | Yes | 默认 `true`；`null` → `true`；仅接受 `Boolean` 或忽略大小写 `"true"`/`"false"` | `false` 时不调用 `withMetricRegistry`、不启动调度器、绑定 `NoopMetricsSink` |
| `reportIntervalSeconds` | `int` | Yes | 正整数 `[10, 86400]`，默认 `180`；`null` → `180`；`enableMetrics=false` 时仍须校验 | 常规写入心跳周期 |
| `gaugeRefreshMinIntervalMs` | `long` | Yes | 非负整数（`>= 0`），默认 `5_000L` | 独占写/提交线程采样 `KernelGaugeSnapshot` 的最小间隔 |
| `commitThrottleWindowMs` | `long` | Yes | 非负整数（`>= 0`），默认 `10_000L` | `< window` 聚合，`>= window` 直出/刷桶 |
| `compactionThrottleWindowMs` | `long` | Yes | 非负整数（`>= 0`），默认 `30_000L` | 适用全部写入阶段的小合并节流窗口 |
| `compactionSlowBypassMs` | `long` | Yes | 正整数（`> 0`），默认 `30_000L` | 单次耗时 `>= 30s` 绕过节流直出（独立于 60s 告警） |
| `compactionInProgressIntervalMs` | `long` | Yes | 正整数（`> 0`），默认 `30_000L` | 运行中任务首次及后续在途心跳周期 |
| `compactionQueueCheckIntervalMs` | `long` | Yes | 正整数（`> 0`），默认 `30_000L` | `waitingTasks > 0` 时用于 `COMPACTION_QUEUE_BACKLOG` 的独立检查周期 |
| `alertCooldownMs` | `long` | Yes | 非负整数（`>= 0`），默认 `300_000L` | 按 `(tableKey, alertCode)` 冷却时长 |
| `slowCommitThresholdMs` | `long` | Yes | 正整数（`> 0`），默认 `10_000L` | 基于 `connectorDurationMs` 触发 `SLOW_COMMIT` |
| `slowCompactionThresholdMs` | `long` | Yes | 正整数（`> 0`），默认 `60_000L` | 单次/在途耗时触发 `SLOW_COMPACTION`（按 `taskId` 去重） |
| `largeCompactionBypassBytes` | `long` | Yes | 正整数（`> 0`），默认 `268_435_456L` | 单次合并输入字节达到 256 MiB 绕过节流直出 |
| `bufferPreemptSurgeThreshold` | `long` | Yes | 正整数（`> 0`），默认 `3L` | 单窗口有效抢占增量告警阈值 |
| `bufferHighWatermarkPct` | `double` | Yes | `(0.0, 100.0]`，默认 `85.0` | 需 2 次时间间隔 `>= gaugeRefreshMinIntervalMs` 的新鲜有效采样或伴随抢占增长 |
| `level0BacklogThreshold` | `long` | Yes | 正整数（`> 0`），默认 `20L` | 有效阈值 `Math.max(level0BacklogThreshold, capabilities.compactionTrigger)` |
| `compactionQueueBacklogThreshold` | `long` | Yes | 正整数（`> 0`），默认 `8L` | 基于 `waitingTasks` 连续 2 个 `compactionQueueCheckIntervalMs` 周期未下降 |
| `maxSampleStalenessMs` | `long` | Yes | 正整数（`> 0`），默认 `600_000L` | 过期快照不推进连续越界 |
| `engineLogQueueCapacity` | `int` | Yes | `>= 16`，默认 `1024` | SLF4J 主通道异步队列容量 |
| `taskLogQueueCapacity` | `int` | Yes | `>= 64`，默认 `256` | 任务 `Log` 副通道异步队列容量 |
| `taskLogPriorityHeadroom` | `int` | Yes | `0 < headroom < taskLogQueueCapacity`，默认 `32` | 高优先级（里程碑/`ERROR`）原子预留槽位 |
| `sinkMailboxCapacity` | `int` | Yes | `>= 64`，默认 `1024` | 每个外部 Sink 单一有序邮箱容量 |
| `windowLatencyReservoirSize` | `int` | Yes | `>= 32`，默认 `256` | 单心跳窗口内写批延迟有界采样蓄水池容量 |
| `maxAlertKeys` | `int` | Yes | `>= 64`，默认 `4096` | 告警冷却状态上限，超限 LRU 淘汰并递增 `alertStateEvictions`（总抑制数已于抑制发生时单点即时结算） |
| `maxTrackedTables` | `int` | Yes | `>= 16`，默认 `1024` | 单 Service Prometheus 每表序列预算上限 |

### Entity: `TableMetricCapabilities`
| Field | Type | Constraints | Notes |
| :--- | :--- | :--- | :--- |
| `bucketMode` | `BucketMode` | 非空 | `HASH_FIXED`, `HASH_DYNAMIC`, `KEY_DYNAMIC`, `BUCKET_UNAWARE`, `POSTPONE_MODE` |
| `primaryKeyTable` | `boolean` | 非空 | 区分 `HASH_FIXED` PK 表 vs `HASH_FIXED` Append 表 |
| `writeOnly` | `boolean` | 非空 | 来自 `CoreOptions#writeOnly()` |
| `onlineCompaction` | `boolean` | 派生：`!writeOnly && (primaryKeyTable ? bucketMode != POSTPONE_MODE : bucketMode == HASH_FIXED)` | 反映是否创建非 Noop `CompactManager` |
| `level0Supported` | `boolean` | 派生：`onlineCompaction && primaryKeyTable` | 仅主键表在线合并支持 Level0/TotalFileSize |
| `compactionTrigger` | `int` | `>= 1` | 来自 `CoreOptions#numSortedRunCompactionTrigger()` |

---

## 2. Enums, Scope Identity, Histogram Snapshot & Prometheus Descriptor

### Bounded Enums
- **`PaimonMetricType`**：`COUNTER`, `GAUGE`, `HISTOGRAM`
- **`CommitTrigger`**（8 值）：`SIZE`, `TIME`, `SCHEDULER`, `INITIAL`, `DDL`, `STOP`, `PENDING_RETRY`, `FINAL_COMPACTION`
- **`SyncStageTag`**（4 值）：`INITIAL_SYNC`, `CDC`, `MIXED`, `IDLE`
- **`FailureStage`**（8 值）：`WRITE`, `PREPARE`, `COMMIT`, `CONFIRM`, `STATE_SAVE`, `OFFSET_CALLBACK`, `DDL`, `STOP_CONTROL`
- **`NativeCommitStatus`**（4 值）：`DIRECT_CONFIRMED`, `FILTER_RECOMMITTED`, `FILTER_ALREADY_COMMITTED`, `UNKNOWN_OR_FAILED`
- **`StateSaveStatus`**（3 值）：`SUCCEEDED`, `FAILED`, `NOT_ATTEMPTED`
- **`LogicalCommitStatus`**（3 值）：`CONFIRMED`, `STATE_SAVE_FAILED`, `FAILED_OR_UNKNOWN`
- **`CompactionOutcome`**（6 值）：`COMPLETED`, `NATIVE_TASK_FAILURE`, `STOP_AUTHORIZED_CANCELLATION`, `CANCELLED_BEFORE_START`, `CONTROL_FAILURE`, `FINAL_BUDGET_EXHAUSTED`
- **`CompactionDiscardReason`**（3 值）：`BUDGET_EXHAUSTED`, `STOP_CANCELLED`, `NATIVE_FAILURE`
- **`AlertCode`**（10 值）：`BUFFER_PREEMPT_SURGE`, `BUFFER_HIGH_WATERMARK`, `COMMIT_RETRY`, `SLOW_COMMIT`, `COMMIT_FAILED`, `LEVEL0_BACKLOG`, `COMPACTION_QUEUE_BACKLOG`, `SLOW_COMPACTION`, `COMPACTION_FAILED`, `COMPACTION_DISCARDED_ON_STOP`
- **`AlertSeverity`**：`WARN`, `ERROR`
- **`EventType`**（11 值）：`WRITE_HEARTBEAT` (`write_heartbeat`), `SERVICE_HEARTBEAT` (`service_heartbeat`), `COMMIT_COMPLETED` (`commit_completed`), `COMMIT_SUMMARY` (`commit_summary`), `COMPACTION_COMPLETED` (`compaction_completed`), `COMPACTION_SUMMARY` (`compaction_summary`), `COMPACTION_IN_PROGRESS` (`compaction_in_progress`), `INITIAL_SYNC_SUMMARY` (`initial_sync_summary`), `SERVICE_STOP_SUMMARY` (`service_stop_summary`), `DEGRADATION_ALERT` (`degradation_alert`), `DIAGNOSTIC_FAILURE` (`diagnostic_failure`)

### Entity: `MetricScopeId`
| Field | Type | Required | Constraints |
| :--- | :--- | :---: | :--- |
| `serviceInstanceId` | `String` | Yes | 非空，内部所有权键（禁作 Prometheus Label） |
| `warehouseHash` | `String` | Yes | 非空，12 位小写十六进制 SHA-256 摘要（按实际 FileIO 路径在应用 `s3Properties`/存储选项后解析最终生效端点——S3A 优先识别 `fs.s3a.bucket.<bucket>.accesspoint.arn`，其次 `fs.s3a.bucket.<bucket>.endpoint` 与全局 `fs.s3a.endpoint`——组合 `effectiveScheme\|effectiveEndpointOrAccessPoint\|fullWarehousePath`，不含凭证密钥，防异库与异端点/异 Access Point 同路径碰撞，R4-P2-02 / R5-P2-02 / R6-P2-01） |
| `tableKey` | `String` | Yes | 规范 `database.tableName` 或 `"<service>"` |
| `generationId` | `long` | Yes | 服务内单调正整数（`>= 1`；服务级为 `0`），内部所有权键（禁作 Prometheus Label） |

### Entity: `HistogramSnapshot`
由 `ReadOnlyHistogram#snapshot()` 在单一叶锁内一次性生成的不可变一致性快照（解决 R2-P1-05 & M24）：

| Field | Type | Constraints | Notes |
| :--- | :--- | :--- | :--- |
| `count` | `long` | `>= 0` | 累计样本总数；恒等于 `cumulativeBucketCounts[last]` (`+Inf`) |
| `sumSeconds` | `double` | `>= 0.0`（有限值） | 累计样本总时长（秒） |
| `upperBoundsSeconds` | `double[]` | 长度 16，严格递增，末位 `Double.POSITIVE_INFINITY`（防御性拷贝） | 固定包含 `10.0, 30.0, 60.0` |
| `cumulativeBucketCounts` | `long[]` | 长度 16，单调非递减，末位 `== count`（防御性拷贝） | 与 `count` / `sumSeconds` 严格同版本 |
| `windowP95Millis` | `long` | `>= 0` | 最近 100 样本 nearest-rank P95（空样本为 `0`） |
| `windowMaxMillis` | `long` | `>= 0` | 最近 100 样本最大值（空样本为 `0`） |

### Entity: `PaimonMetricDescriptor`
| Field | Type | Required | Constraints |
| :--- | :--- | :---: | :--- |
| `name` | `String` | Yes | 匹配 `^paimon_connector_[a-z][a-z0-9_]*$`；`COUNTER` 必以 `_total` 结尾；`HISTOGRAM` 必以 `_seconds` 结尾 |
| `type` | `PaimonMetricType` | Yes | 非空 |
| `groupName` | `String` | Yes | 固定集合：`compaction`, `writerBuffer`, `commit`, `scan`, `connectorWrite`, `connectorService` |
| `labels` | `Map<String, String>` | Yes | 不可变有序 Map；白名单键：`warehouse`, `table`, `bucket_mode`, `operation`, `trigger`, `result`（统一 3 值：`success\|failed\|publish_failed`）, `alert_code`, `severity`；拒绝空值与禁止键 |
| `help` | `String` | Yes | 非空英文短描述（`<= 200` 字符） |

---

## 3. Runtime Snapshot, Correlation & Accounting Entities

### Entity: `KernelGaugeSnapshot`
| Field | Type | Constraints | Notes |
| :--- | :--- | :--- | :--- |
| `sampleSequence` | `long` | `>= 1`，单调递增 | 防重复读取同一快照推进连续越界（M16） |
| `sampledAtNanos` | `long` | 任意 `long` | 用于新鲜度与采样时间间隔校验 |
| `numWriters` | `long` | `>= 0` 或 `-1L` | `WriterBufferMetric.numWriters` |
| `bufferUsedBytes` | `long` | `>= 0` 或 `-1L` | `-1L` 为不可用 |
| `bufferTotalBytes` | `long` | `>= 0` 或 `-1L` | `<= 0` 时省略使用率且不触发高水位 |
| `bufferPreemptCount` | `long` | `>= 0` 或 `-1L` | `-1L` 跳过且不覆写有效基线（M15） |
| `maxLevel0FileCount` | `long` | `>= 0` 或 `-1L` | 仅 `level0Supported == true` 有效 |
| `avgLevel0FileCount` | `double` | `>= 0.0` 或 `-1.0` | 仅 `level0Supported == true` 有效 |
| `maxTotalFileBytes` | `long` | `>= 0` 或 `-1L` | 仅 `level0Supported == true` 有效 |
| `avgTotalFileBytes` | `double` | `>= 0.0` 或 `-1.0` | 仅 `level0Supported == true` 有效 |
| `avgCompactionTimeMs` | `double` | `>= 0.0` 或 `-1.0` | 仅 `onlineCompaction == true` 有效 |

### Entity: `CommitMetricSnapshot`
| Field | Type | Constraints | Notes |
| :--- | :--- | :--- | :--- |
| `reportSequence` | `long` | `>= 1` | 同代次单调递增 |
| `kernelLastDurationMs` | `long` | `>= 0` | `CommitMetrics.lastCommitDuration` |
| `commitDurationP95Ms` | `long` | `>= 0` | `PaimonDualHistogram#snapshot().windowP95Millis` |
| `attempts` | `long` | `>= 0` | `CommitMetrics.lastCommitAttempts` |
| `generatedSnapshots` | `long` | `>= 0` | `CommitMetrics.lastGeneratedSnapshots` |
| `partitionsWritten` | `long` | `>= 0` | `CommitMetrics.lastPartitionsWritten` |
| `bucketsWritten` | `long` | `>= 0` | `CommitMetrics.lastBucketsWritten` |
| `filesAdded` | `long` | `>= 0` | `CommitMetrics.lastTableFilesAdded` |
| `filesDeleted` | `long` | `>= 0` | `CommitMetrics.lastTableFilesDeleted` |
| `filesAppended` | `long` | `>= 0` | `CommitMetrics.lastTableFilesAppended` |
| `deltaRecordsAppended` | `long` | `>= 0` | `CommitMetrics.lastDeltaRecordsAppended` |
| `changelogFilesAppended` | `long` | `>= 0` | `CommitMetrics.lastChangelogFilesAppended` |
| `changelogRecordsAppended` | `long` | `>= 0` | `CommitMetrics.lastChangelogRecordsAppended` |
| `filesCommitCompacted` | `long` | `>= 0` | `CommitMetrics.lastTableFilesCommitCompacted`（删除+新增 manifest entry 总数） |
| `deltaRecordsCompacted` | `long` | `>= 0` | `CommitMetrics.lastDeltaRecordsCommitCompacted`（合并前后记录总数） |
| `changelogFilesCommitCompacted` | `long` | `>= 0` | `CommitMetrics.lastChangelogFileCommitCompacted` |
| `changelogRecordsCommitCompacted` | `long` | `>= 0` | `CommitMetrics.lastChangelogRecordsCommitCompacted` |
| `compactionInputBytes` | `long` | `>= 0` | `CommitMetrics.lastCompactionInputFileSize` |
| `compactionOutputBytes` | `long` | `>= 0` | `CommitMetrics.lastCompactionOutputFileSize` |

### Entity: `CommitObservation`（正交拆分，解决 R2-P1-01 & M01–M04）
| Field | Type | Constraints | Notes |
| :--- | :--- | :--- | :--- |
| `generationId` | `long` | `>= 1` | 所属表代次 |
| `identifier` | `long` | `>= 0` 或 `-1L` | Paimon commit identifier（与 `generationId` 联合防文件复算） |
| `nativeCallSeq` | `long` | `>= 0` | 该逻辑提交关联的最后一次原生调用序号 |
| `trigger` | `CommitTrigger` | 非空 | 8 值规范枚举 |
| `nativeCommitCalls` | `int` | `>= 0` | 本次逻辑提交执行的原生 `commit` + `filterAndCommit` 调用总次数 |
| `connectorRetryCount` | `int` | `>= 0` | 进入 `filterAndCommit` 恢复的总次数（含 Context 立即恢复 + Service 外层重试） |
| `nativeCommitStatus` | `NativeCommitStatus` | 非空 | `DIRECT_CONFIRMED`, `FILTER_RECOMMITTED`, `FILTER_ALREADY_COMMITTED`, `UNKNOWN_OR_FAILED` |
| `stateSaveStatus` | `StateSaveStatus` | 非空 | `SUCCEEDED`, `FAILED`, `NOT_ATTEMPTED` |
| `logicalCommitStatus` | `LogicalCommitStatus` | 非空 | `CONFIRMED`, `STATE_SAVE_FAILED`, `FAILED_OR_UNKNOWN` |
| `connectorDurationMs` | `long` | `>= 0` | Connector 端到端耗时 |
| `kernelReportFresh` | `boolean` | 非空 | 本次原生调用期间 `reportSequence` 递增 |
| `compactIndexFilesPresent` | `boolean` | 非空 | 仅对 `msg instanceof CommitMessageImpl` 安全提取 `((CommitMessageImpl) msg).compactIncrement().newIndexFiles()/deletedIndexFiles()` 非空（未知 `CommitMessage` 类型监控降级为 `false`，绝不改动 `PaimonNativeWriteAccess#hasFinalCompaction` 及业务异常语义，R4-P1-02） |
| `kernelSnapshot` | `CommitMetricSnapshot` | 仅 `kernelReportFresh == true` 时非空 | `FILTER_ALREADY_COMMITTED` 时恒为 `null` |
| `nativeConfirmed` | `boolean` | 派生：`nativeCommitStatus == DIRECT_CONFIRMED || nativeCommitStatus == FILTER_RECOMMITTED` | 确认本次原生调用已真实落盘生成 Snapshot；区别于 `FILTER_ALREADY_COMMITTED` 与 `UNKNOWN_OR_FAILED`（防失败 `finally` 统计污染） |
| `kernelRetryProven` | `boolean` | 派生：`nativeConfirmed && kernelReportFresh && kernelSnapshot != null` | 严格区分“证实零内核重试”与“证据缺失无法确认”（R4-P1-03） |
| `compactionPayloadProven` | `boolean` | 派生：`nativeConfirmed && kernelReportFresh && (compactIndexFilesPresent || (kernelSnapshot != null && (kernelSnapshot.filesCommitCompacted > 0 || kernelSnapshot.changelogFilesCommitCompacted > 0 || kernelSnapshot.compactionInputBytes > 0 || kernelSnapshot.compactionOutputBytes > 0 || kernelSnapshot.deltaRecordsCompacted > 0 || kernelSnapshot.changelogRecordsCommitCompacted > 0)))` | 保留 `STATE_SAVE_FAILED` 原生证据；覆盖数据/Changelog/Index-only Compact；排除失败尝试与未证实恢复 |
| `kernelRetryCount` | `long` | 派生：`kernelRetryProven ? Math.max(0L, kernelSnapshot.attempts - kernelSnapshot.generatedSnapshots) : -1L` | `>= 0` 仅当 `kernelRetryProven == true`；`-1L` 表示证据缺失（输出事件/告警时省略该字段，绝不以 `0` 冒充已证实零重试） |
| `failureStage` | `FailureStage` | 仅失败时非空 | 提交失败限定 `PREPARE`、`COMMIT`、`CONFIRM`、`STATE_SAVE` |
| `errorType` | `String` | 失败时用于告警 | 对应最后失败阶段的异常类简单名。重试时每次原生调用重新建立归因，缺少 pending 的附加诊断不覆盖保存失败。 |

### Entity: `FinalCompactionDecision`
由 `PaimonTableWriteContext#closeForStop` 权威产生，解决 P1-03 / R3-P1-01 / R4-P1-01 & M11：

| Field | Type | Constraints |
| :--- | :--- | :--- |
| `hasInitialPrepareBudget` | `boolean` | 读取 `PaimonStopController.FinalAttempt#hasInitialPrepareBudget()`（创建时在 `gate` 内固定的不可变 `allowance > 0`；彻底消除 `beginFinal()` 置 `ready=true` 后至首次采样窗口内被取消误判为预算不足） |
| `discarded` | `boolean` | 仅当未取得 `FINAL_COMMIT` 准入且存在放弃最终合并时为 `true`（`admitFinalCommit` 胜出后恒为 `false`） |
| `discardReason` | `CompactionDiscardReason` | `discarded == true` 时必非空，按顺序归因：① `!hasInitialPrepareBudget` → `BUDGET_EXHAUSTED`（M11）；② `attempt.cancelRequested()` → `STOP_CANCELLED`（含首次采样前取消）；③ `controller.isRetained()` → `BUDGET_EXHAUSTED`；④ 其余原生失败 → `NATIVE_FAILURE` |
| `identifier` | `long` | `>= 0` 或 `-1L` |

### Entity: `ActiveCompactionTask`
无共享 `ConcurrentHashMap` 的直接任务句柄（`PaimonCompactionExecutor` 单 worker 运行态由 `AtomicReference<ActiveCompactionTask> runningTask` 持有，等待态由 `TaskState` 直接句柄 + `AtomicLong waitingTasks` 表达，解决 R6-P0-01 / R7-P0-01 / R7-P2-02）：

| Field | Type | Constraints | Notes |
| :--- | :--- | :--- | :--- |
| `taskId` | `long` | `>= 1`（`final`） | 入队前在 `controlLock` 内创建直接句柄 |
| `submittedAtNanos` | `long` | 任意 `long`（`final`） | 入队单调时间戳 |
| `state` | `AtomicInteger` | 单向状态机：`WAITING(0) → RUNNING(1) → FINALIZED(2)`，或 `WAITING(0) → FINALIZED(2)` | 无锁 CAS 驱动：`onSubmissionRolledBack`/`CANCELLED_BEFORE_START` 仅 `CAS(0→2)`；`onStarted` 先写 `startedAtNanos` 再 `CAS(0→1)`（JLS §17.4.5 安全发布）；worker `onTerminal` 执行 `getAndSet(2)` 保证至多终结一次 |
| `startedAtNanos` | `long` | 任意 `long`（`state == RUNNING` 有效） | 在 worker `onStarted` 严格先于 `state.compareAndSet(WAITING, RUNNING)` 写入，确保 `metricsControlThread` 观测到 `RUNNING` 时安全可见（R7-P2-02） |
| `inProgressLogged` | `boolean` | 默认 `false`（仅由单线程 `metricsControlThread` 读写） | 是否已发过在途心跳 |
| `lastInProgressLogNanos` | `long` | 任意 `long`（`inProgressLogged == true` 有效，仅控制线程读写） | 上次在途心跳时间 |
| `slowAlertEmitted` | `AtomicBoolean` | 默认 `false`，单向 `false → true` | 按 `taskId` 原子去重 `SLOW_COMPACTION`（控制线程在途与 worker 完成双路径安全） |

### Entity: `ThrottledBatchState`
| Field | Type | Constraints | Notes |
| :--- | :--- | :--- | :--- |
| `hasDirectEmit` | `boolean` | 默认 `false` | 是否有直出时间基准 |
| `lastDirectEmitNanos` | `long` | 任意 `long` | 节流窗口起点 |
| `hasPendingWindow` | `boolean` | 默认 `false` | 是否有待刷聚合桶 |
| `windowStartedNanos` | `long` | 任意 `long` | 截止点调度计算到期时间 |
| `aggregatedCount` | `long` | `>= 0` | 仅计被节流抑制条目（不含首条直出） |
| `totalDurationMs` | `long` | `>= 0` | 累计耗时 |
| `maxDurationMs` | `long` | `>= 0` | 窗口内最大耗时 |
| `filesAdded` / `deltaRecords` | `long` | `>= 0` | Commit 节流桶专用 |
| `beforeFiles` / `afterFiles` | `long` | `>= 0` | Compaction 节流桶专用 |
| `beforeBytes` / `afterBytes` | `long` | `>= 0` | Compaction 节流桶专用 |

### Entity: `AlertConditionState` & `AlertCooldownState`
| Entity.Field | Type | Constraints | Notes |
| :--- | :--- | :--- | :--- |
| `AlertConditionState.lastSampleSequence` | `long` | `>= 0` | 仅 `> lastSampleSequence` 才推进连续越界 |
| `AlertConditionState.hasLastSample` | `boolean` | 默认 `false` | 时间基准已建立标志 |
| `AlertConditionState.lastSampleNanos` | `long` | 任意 `long` | 用于最小采样时间间隔校验 |
| `AlertConditionState.lastObservedValue` | `long` | `>= 0` | 用于排队长度下降重置 |
| `AlertConditionState.consecutiveBreaches` | `int` | `>= 0` | 未越界或下降时归零 |
| `AlertCooldownState.emittedOnce` | `boolean` | 默认 `false` | `ERROR` 首次不抑制 |
| `AlertCooldownState.lastEmittedAtNanos` | `long` | 任意 `long` | 上次实际发射时间戳 |
| `AlertCooldownState.suppressedCount` | `long` | `>= 0` | 自上次实际发射以来的冷却期抑制数（用于下次发射输出 `suppressedSinceLast` 后归零）；每次抑制发生时**同步当场递增** `ServiceLifetimeStats.alertsSuppressedTotal`，故正常再发射、LRU 淘汰或关闭均无重复或漏算（R3-P1-06 & M27） |

### Entity: `MicroBatchMetricsView`（由 `PaimonMicroBatchCoordinator#peekMetricsSnapshot` 返回）
| Field | Type | Constraints |
| :--- | :--- | :--- |
| `bufferedRecordCount` | `long` | `>= 0` |
| `accumulatedRecordCount` | `long` | `>= 0` |
| `hasPendingCommit` | `boolean` | 非空 |

### Entity: `AccountingScopes`（4 作用域账本）
- **`WindowStats`**（Level 3 短锁原子轮换）：`windowStartedNanos`, `ins`, `upd`, `del`, `emittedRows`, `batchCount`, `windowBatchLatencies`（容量 `256` 蓄水池用于窗口 P95/Max）, `bufferPreemptDelta`, `commitsInWindow`, `compactionsInWindow`, `sawInitial`, `sawCdc`。
- **`InitialSyncStats`**（首批非空全量写入在处理第一条记录前启动，累计至 `afterInitialSync` 确认）：`started`, `startedAtNanos`, `ins`, `upd`, `del`, `emittedRows`, `compactionsCompleted`, `taskCompactionInputBytes`, `taskCompactionOutputBytes`, `bufferPreemptTotal`。
- **`TableGenerationStats`**（单表代次累计）：`hasValidPreemptBaseline`, `lastValidPreemptBaseline`, `lastConfirmedFileCommitId`（按 `(generationId, identifier)` 防文件复算）, `commitsConfirmed`, `commitRetries`, `commitFailures`, `stateSaveFailures`, `compactionsCompleted`, `compactionFailures`, `taskCompactionInputBytes`, `taskCompactionOutputBytes`。
- **`ServiceLifetimeStats`**（服务级原子累计，独立于表移除）：`startedAtNanos`, `totalTablesOpened`, `totalRecords`, `totalEmittedRows`, `totalCommits`, `commitRetries`, `commitFailures`, `stateSaveFailures`, `compactionsCompleted`, `compactionFailures`, `compactionDiscardedTables`, `taskCompactionInputBytes`, `taskCompactionOutputBytes`, `bufferPreemptTotal`, `offsetCallbacksInvoked`, `offsetCallbacksSucceeded`, `offsetCallbacksFailed`, `offsetCallbackPublishFailed`, `alertsTotal`, `alertsSuppressedTotal`, `droppedEngineEvents`, `droppedTaskLogs`, `sinkDroppedEvents`, `sinkFailures`, `lifecycleDispatchOverflows`, `alertStateEvictions`, `tableSeriesBudgetOverflows`, `metricsInternalErrors`。

---

## 4. Event Entity & Per-Event Field Contract

### Entity: `PaimonMetricEvent`
| Field | Type | Required | Constraints |
| :--- | :--- | :---: | :--- |
| `type` | `EventType` | Yes | 11 值有界枚举 |
| `severity` | `String` | Yes | `INFO`, `WARN`, `ERROR` |
| `ownerId` | `String` | Yes | `serviceWriterOwner` 前 8 位 |
| `tableKey` | `String` | Yes | 规范 `database.tableName` 或 `"<service>"` |
| `timestampMillis` | `long` | Yes | `>= 0` |
| `fields` | `Map<String, Object>` | Yes | 不可变 `LinkedHashMap`；值仅允许 `String`/`Long`/`Integer`/`Double`/`Boolean`；字符串清洗换行并截断 `<= 256` 字符 |
| `deliverToTaskLog` | `boolean` | Yes | 仅 `INITIAL_SYNC_SUMMARY` / `SERVICE_STOP_SUMMARY` / `DEGRADATION_ALERT` 允许 `true`；其余（含 `DIAGNOSTIC_FAILURE`）强制为 `false` |
| `priorityTaskLog` | `boolean` | Yes | 仅 `INITIAL_SYNC_SUMMARY`、`SERVICE_STOP_SUMMARY` 及 `ERROR` 级 `DEGRADATION_ALERT` 为 `true` |

### 4.2 逐事件字段契约表（全部 11 类事件）

| Event | 必填字段（位于固定头 `event`, `owner`, `[table]` 后） | 条件可选字段（条件不满足时省略） |
| :--- | :--- | :--- |
| `write_heartbeat` | `bucketMode`, `syncStage`, `windowSec`, `records`, `emittedRows`, `tps`, `ins`, `upd`, `del`, `writeBatchP95Ms`, `writeBatchMaxMs`, `bufferedRecords`, `accumulatedRecords`, `numWriters`, `bufferPreemptDelta` | `bufferUsedBytes`, `bufferTotalBytes`, `bufferUsagePct`（仅 `bufferTotalBytes > 0`）；`compactionsInWindow`, `waitingTasks`, `runningTasks`, `threadBusyPct`（仅 `onlineCompaction` 且 `compactionsInWindow > 0` 或 `waitingTasks > 0` 或 `runningTasks > 0`）；`maxLevel0Files`（前项成立且 `level0Supported && fresh && maxLevel0FileCount >= 0`） |
| `service_heartbeat` | `windowSec`, `activeTables`, `totalTables`（当前已安装且未关闭表数，DDL drop 移除后递减；历史累计见 `service_stop_summary.totalTablesOpened`）, `totalRecords`, `totalEmittedRows`, `totalTps`, `totalBufferedRecords`, `commitsInWindow`, `compactionsInWindow`, `offsetCallbacksSucceeded`, `offsetCallbacksFailed`, `offsetCallbackPublishFailed`, `offsetCallbackP95Ms`, `alertsInWindow`, `droppedEngineEvents`, `droppedTaskLogs`, `metricsInternalErrors` | `totalBufferUsedBytes`, `totalBufferTotalBytes`（至少 1 表有效缓冲池） |
| `commit_completed` | `bucketMode`, `trigger`, `nativeCommitStatus`, `stateSaveStatus`, `logicalCommitStatus`, `nativeCommitCalls`, `connectorRetryCount`, `durationMs`, `commitDurationP95Ms` | `kernelRetryCount`, `kernelDurationMs`, `attempts`, `snapshots`, `partitionsWritten`, `bucketsWritten`, `filesAdded`, `filesDeleted`, `filesAppended`, `deltaRecordsAppended`, `changelogFilesAppended`, `changelogRecordsAppended`（仅 `nativeConfirmed && kernelReportFresh`）；`filesCommitCompacted`, `deltaRecordsCompacted`, `changelogFilesCommitCompacted`, `changelogRecordsCommitCompacted`, `compactionInputBytes`, `compactionOutputBytes`, `compactIndexFilesPresent`（仅 `compactionPayloadProven`） |
| `commit_summary` | `bucketMode`, `windowSec`, `commitCount`, `totalDurationMs`, `maxDurationMs`, `totalFilesAdded`, `totalDeltaRecords`（仅聚合满足 `nativeConfirmed && kernelReportFresh` 的普通直出合格提交） | — |
| `compaction_completed` | `bucketMode`, `taskId`, `durationMs`, `waitingTasks`, `runningTasks`, `completedTotal`, `threadBusyPct` | `beforeFiles`, `afterFiles`, `beforeBytes`, `afterBytes`（仅 `filesValid` 为真时提供）；`compressionRatio`（`filesValid && beforeBytes > 0`）；`avgCompactionTimeMs`（`>= 0`）；`maxLevel0Files`, `avgLevel0Files`, `maxTotalFileBytes`（`level0Supported && fresh`） |
| `compaction_summary` | `bucketMode`, `windowSec`, `taskCount`, `totalDurationMs`, `maxDurationMs`, `waitingTasks`, `runningTasks`, `threadBusyPct` | `beforeFiles`, `afterFiles`, `beforeBytes`, `afterBytes`（仅聚合 `filesValid` 为真的任务，采集失败的任务不进入汇总）；`maxLevel0Files`（`level0Supported && fresh`） |
| `compaction_in_progress` | `bucketMode`, `taskId`, `runningElapsedMs`, `waitingTasks`, `runningTasks`, `threadBusyPct` | `maxLevel0Files`（`level0Supported && fresh`） |
| `initial_sync_summary` | `bucketMode`, `elapsedMs`, `totalRecords`, `totalEmittedRows`, `avgTps`, `ins`, `upd`, `del`, `finalCommitDurationMs`, `compactionsCompleted`, `taskCompactionInputBytes`, `taskCompactionOutputBytes`, `bufferPreemptTotal` | `filesAdded`（仅 `nativeConfirmed && kernelReportFresh`） |
| `service_stop_summary` | `outcome`, `uptimeMs`, `totalTablesOpened`, `totalRecords`, `totalEmittedRows`, `avgTps`, `totalCommits`, `commitRetries`, `commitFailures`, `stateSaveFailures`, `compactionsCompleted`, `compactionFailures`, `compactionDiscardedTables`, `taskCompactionInputBytes`, `taskCompactionOutputBytes`, `bufferPreemptTotal`, `offsetCallbacksInvoked`, `offsetCallbacksSucceeded`, `offsetCallbacksFailed`, `offsetCallbackPublishFailed`, `alertsTotal`, `alertsSuppressedTotal`, `droppedEngineEvents`, `droppedTaskLogs`, `sinkDroppedEvents`, `sinkFailures`, `lifecycleDispatchOverflows`, `alertStateEvictions`, `tableSeriesBudgetOverflows`, `metricsInternalErrors` | — |
| `degradation_alert` | `severity`, `alertCode`, `suppressedSinceLast` + 各 `AlertCode` 专属必填字段（完整契约见 §4.3） | 各 `AlertCode` 条件可选字段（完整契约见 §4.3，确认提交字段严格要求 `nativeConfirmed && kernelReportFresh`） |
| `diagnostic_failure` | `severity` (`ERROR`), `failureStage`, `errorType` | `errorSummary`（脱敏非空） |

### 4.3 10 类 `DEGRADATION_ALERT` 精确字段契约表（解决 R3-P1-04 & R3-P1-06）

全部告警均先带固定公共字段 `severity`, `alertCode`, `suppressedSinceLast`，后接下表专属字段（所有字段均具备明确数据源，确认型内核提交字段严格要求 `nativeConfirmed && kernelReportFresh`）：

| `AlertCode` | `severity` | 专属必填字段（及数据源） | 条件可选字段（不满足时省略） |
| :--- | :---: | :--- | :--- |
| `BUFFER_PREEMPT_SURGE` | `WARN` | `preemptDelta`（`WindowStats.bufferPreemptDelta`）, `threshold`（`bufferPreemptSurgeThreshold`）, `windowSec` | `bufferUsedBytes`, `bufferTotalBytes`, `bufferUsagePct`（仅 `bufferTotalBytes > 0`） |
| `BUFFER_HIGH_WATERMARK` | `WARN` | `bufferUsedBytes`, `bufferTotalBytes`, `bufferUsagePct`（均来自新鲜 `KernelGaugeSnapshot`）, `thresholdPct`（`bufferHighWatermarkPct`）, `consecutiveBreaches` | `preemptDelta`（当伴随 `preemptDelta > 0` 触发时输出） |
| `COMMIT_RETRY` | `WARN` | `trigger`, `nativeCommitStatus`, `connectorRetryCount`, `durationMs`（`CommitObservation`） | `kernelRetryCount`, `attempts`, `snapshots`（仅 `nativeConfirmed && kernelReportFresh`） |
| `SLOW_COMMIT` | `WARN` | `trigger`, `nativeCommitStatus`, `logicalCommitStatus`, `durationMs`, `thresholdMs`（`slowCommitThresholdMs`） | `kernelDurationMs`, `attempts`, `snapshots`, `filesAdded`, `deltaRecordsAppended`（仅 `nativeConfirmed && kernelReportFresh`） |
| `COMMIT_FAILED` | `ERROR` | `trigger`, `failureStage`（`PREPARE\|COMMIT\|CONFIRM\|STATE_SAVE`）, `nativeCommitStatus`, `stateSaveStatus`, `logicalCommitStatus`, `durationMs`, `errorType` | `kernelRetryCount`, `attempts`, `snapshots`, `filesAdded`（仅 `nativeConfirmed && kernelReportFresh`，如 `STATE_SAVE_FAILED` 保留原生证据 M04）；`errorSummary`（脱敏非空） |
| `LEVEL0_BACKLOG` | `WARN` | `maxLevel0Files`, `avgLevel0Files`（新鲜 `KernelGaugeSnapshot`）, `effectiveThreshold`（`max(level0BacklogThreshold, compactionTrigger)`）, `consecutiveBreaches` | `maxTotalFileBytes`（`maxTotalFileBytes >= 0`） |
| `COMPACTION_QUEUE_BACKLOG` | `WARN` | `waitingTasks`, `runningTasks`, `threshold`（`compactionQueueBacklogThreshold`）, `consecutiveBreaches` | `threadBusyPct`（`>= 0.0`） |
| `SLOW_COMPACTION` | `WARN` | `taskId`, `phase`（`in_progress\|completed`）, `elapsedMs`, `thresholdMs`（`slowCompactionThresholdMs`）, `waitingTasks`, `runningTasks` | `beforeFiles`, `beforeBytes`, `afterFiles`, `afterBytes`（仅 `phase=completed`） |
| `COMPACTION_FAILED` | `ERROR` | `taskId`, `outcome`（`NATIVE_TASK_FAILURE\|CONTROL_FAILURE`）, `durationMs`, `errorType` | `errorSummary`（脱敏非空） |
| `COMPACTION_DISCARDED_ON_STOP` | `WARN` | `discardReason`（`BUDGET_EXHAUSTED\|STOP_CANCELLED\|NATIVE_FAILURE`）, `hasInitialPrepareBudget`（`FinalCompactionDecision`） | `identifier`（`>= 0`） |

---

## 5. Lifecycle State Machines

### 5.1 Coordinator & Lock-Free Single-Consumer Terminal Freeze State Machine
跨线程协调字段全部具备 JLS §17.4.5 强可见性：`volatile pendingTerminal`、`volatile freezeRequested`、`volatile resourcesCloseRequested`、`volatile terminalFinalized`、`volatile resourcesClosed`、`volatile controlThread`、`volatile controlExited`、`AtomicInteger lifecycleDrainWip`。`metricsControlThread` 每次 `parkNanos` 返回均须先重检 `freezeRequested || stopController.isFinished()`，非终态中断须清除中断标志后继续正常截止点循环（防空转），新产生的更早截止点（10s Commit / 30s Compaction / 30s 排队 / 30s 在途）经无锁 `LockSupport.unpark(controlThread)` 立即重算等待时间；仅终态谓词成立才退出循环定稿；定稿后立即通知日志通道排空关闭，并允许外部 Sink 的 launcher 空闲退出。注册表关闭、外部 Sink 最终对账与引用释放统一由 `performResourceCloseLocked()` 触发。

```mermaid
stateDiagram-v2
    [*] --> NEW
    NEW --> RUNNING: init() sets volatile controlExited=false & starts single LockSupport metricsControlThread (no idle-exit pool)
    RUNNING --> STOPPING: Service.close() start
    RUNNING --> TERMINAL_FROZEN: gate sets finished=true -> lock-free unpark(controlThread) -> predicate (freezeRequested || isFinished) true -> writeLock drains readLock & finalizes summary once
    STOPPING --> TERMINAL_FROZEN: gate sets finished=true -> lock-free unpark(controlThread) -> predicate true -> writeLock drains readLock & finalizes summary once
    TERMINAL_FROZEN --> RESOURCES_CLOSED: volatile controlExited=true + Dekker/lifecycleDrainWip single-consumer performResourceCloseLocked() closes scopes, final sink reconcile & refs once
    RESOURCES_CLOSED --> [*]
```
