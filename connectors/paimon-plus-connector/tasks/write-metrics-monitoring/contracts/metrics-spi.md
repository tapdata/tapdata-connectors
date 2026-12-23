# Interface & Log Schema Contracts: Paimon Write Metrics Monitoring (V1.7)

> **Feature**: `write-metrics-monitoring`
> **Source Spec**: [`SPEC-paimon-write-metrics-monitoring.md`](../../../src/doc/specs/SPEC-paimon-write-metrics-monitoring.md)（V1.7）
> **Data Model**: [`data-model.md`](../data-model.md)

---

## Contract 1: `spec.json` & `PaimonConfig` Configuration Contract

### 1.1 `spec.json` Node Properties (`configOptions.node.properties`)
新增节点级属性 `enableMetrics`（`x-index: 160`）与 `metricsReportIntervalSeconds`（`x-index: 165`），置于现有 `enableDeduplicateUpdateAfterCompletenessCheck`（`x-index: 150`）之后，**禁止** `x-perTable: true`；三语键 `messages.en_US`、`messages.zh_CN`、`messages.zh_TW` 完整对齐（`enableMetrics`, `enableMetrics_tip`, `metricsReportIntervalSeconds`, `metricsReportIntervalSeconds_tip`, `metricsReportIntervalSeconds_placeholder`）。

```json
"enableMetrics": {
  "type": "boolean",
  "title": "${enableMetrics}",
  "x-decorator": "FormItem",
  "x-decorator-props": { "tooltip": "${enableMetrics_tip}" },
  "x-component": "Switch",
  "default": true,
  "x-index": 160,
  "x-reactions": [
    {
      "dependencies": ["$inputs"],
      "fulfill": { "state": { "display": "{{$deps[0].length > 0 ? \"visible\":\"hidden\"}}" } }
    }
  ]
},
"metricsReportIntervalSeconds": {
  "type": "number",
  "title": "${metricsReportIntervalSeconds}",
  "x-decorator": "FormItem",
  "x-decorator-props": { "tooltip": "${metricsReportIntervalSeconds_tip}" },
  "x-component": "InputNumber",
  "x-component-props": {
    "min": 10,
    "max": 86400,
    "precision": 0,
    "placeholder": "${metricsReportIntervalSeconds_placeholder}"
  },
  "default": 180,
  "x-index": 165,
  "x-reactions": [
    {
      "dependencies": ["$inputs", ".enableMetrics"],
      "fulfill": { "state": { "display": "{{$deps[0].length > 0 && $deps[1] ? \"visible\":\"hidden\"}}" } }
    }
  ]
}
```

### 1.2 `PaimonConfig` Loading & Validation Contract
- 支持完整加载链 `connectionConfig` → `nodeConfig`（含空 `nodeConfig`、多次 `load`、显式 `null`）→ `setTableConfig` → `new PaimonService` → `init()`。
- `enableMetrics`：接受 `null`（→ `true`）、`Boolean`、去空格忽略大小写 `"true"`/`"false"`；拒绝其他字符串或类型。
- `metricsReportIntervalSeconds`：接受 `null`（→ `180`）或 `BigDecimal#intValueExact()` 解析后处于 `[10, 86400]` 的整数（支持数字字符串如 `"180"`，拒绝小数、溢出与超界）；**`enableMetrics=false` 时仍须校验**。
- 表级配置：规范化后与节点级同值允许，不同值或非法值抛 `IllegalArgumentException("Metrics settings do not support table overrides")`。

---

## Contract 2: Atomic Read-Only Metric Handles, `PaimonMetricsSink` SPI & Registry

### 2.1 只读安全指标句柄（含原子 `HistogramSnapshot`，解决 R2-P1-05 & M24）
```java
package io.tapdata.connector.paimon.metrics;

public interface ReadOnlyMetric {
    PaimonMetricType type();
}

public interface ReadOnlyCounter extends ReadOnlyMetric {
    long getCount();
    @Override default PaimonMetricType type() { return PaimonMetricType.COUNTER; }
}

public interface ReadOnlyGauge extends ReadOnlyMetric {
    double getDoubleValue();
    boolean isAvailable();
    @Override default PaimonMetricType type() { return PaimonMetricType.GAUGE; }
}

public interface ReadOnlyHistogram extends ReadOnlyMetric {
    /** Single atomic lock-protected snapshot guaranteeing +Inf == count and defensive array copies. */
    HistogramSnapshot snapshot();
    @Override default PaimonMetricType type() { return PaimonMetricType.HISTOGRAM; }
}
```

### 2.2 Pluggable `PaimonMetricsSink` SPI（含溢出对账回调，解决 R2-P1-03 & M23）
```java
package io.tapdata.connector.paimon.metrics;

import java.util.List;

/**
 * Pluggable metrics output SPI.
 * ALL callbacks run strictly in FIFO order on this sink's isolated bounded async mailbox worker,
 * never on business, Compaction, DDL, STOP, or scheduler threads.
 */
public interface PaimonMetricsSink extends AutoCloseable {

    void onEvent(PaimonMetricEvent event);

    default void onMetricRegistered(
            MetricScopeId scope, PaimonMetricDescriptor descriptor, ReadOnlyMetric metric) {}

    default void onMetricGroupClosed(MetricScopeId scope, String groupName) {}

    /**
     * Called automatically when this sink's bounded mailbox recovers after EITHER a lifecycle
     * overflow OR a failed onMetricRegistered/onMetricGroupClosed callback (in both cases, stale
     * queued lifecycle commands are purged under mailboxLock and needsReconcile=true triggers
     * bounded backoff self-wakeup even on an idle mailbox — R3-P1-02 / R4-P1-05 / M23).
     * Pull/registry sinks MUST replace their active series map with authoritativeLiveMetrics.
     * Each non-fatal failure increments sinkFailures and triggers backoff during normal operation.
     * Close wakes the mailbox immediately. The final empty snapshot gets at most three attempts
     * before sink.close(), even if every attempt fails.
     */
    default void onReconcile(long snapshotVersion, List<RegisteredMetricEntry> authoritativeLiveMetrics) {}

    @Override
    default void close() {}
}
```

### 2.3 Canonical Exported Series Contract（含 `warehouse` 隔离，解决 R2-P1-06 & M18）
全部注册指标必须携带低基数 `warehouse` 标签（等于 `scope.warehouseHash()`），完整 28 项规范指标如下：
- 写入与微批（5）：`paimon_connector_write_records_total{warehouse, table, bucket_mode, operation}`、`paimon_connector_write_emitted_rows_total{warehouse, table, bucket_mode}`、`paimon_connector_write_batch_duration_seconds{warehouse, table}`、`paimon_connector_microbatch_buffered_records{warehouse, table}`、`paimon_connector_microbatch_accumulated_records{warehouse, table}`
- 服务级 Offset Callback（2）：`paimon_connector_offset_callbacks_total{warehouse, result}`（`result` 统一为 `{success, failed, publish_failed}`）、`paimon_connector_offset_callback_duration_seconds{warehouse}`
- Write Buffer（4）：`paimon_connector_writer_buffer_writers{warehouse, table}`、`paimon_connector_writer_buffer_used_bytes{warehouse, table}`、`paimon_connector_writer_buffer_total_bytes{warehouse, table}`、`paimon_connector_writer_buffer_preempts_total{warehouse, table}`
- Commit（5）：`paimon_connector_commits_total{warehouse, table, trigger, result}`（`result` 为 `{success, failed}`）、`paimon_connector_commit_duration_seconds{warehouse, table}`、`paimon_connector_commit_last_attempts{warehouse, table}`、`paimon_connector_commit_files_added_total{warehouse, table}`、`paimon_connector_commit_files_deleted_total{warehouse, table}`
- Compaction（10）：`paimon_connector_compaction_tasks_total{warehouse, table, bucket_mode}`、`paimon_connector_compaction_tasks_completed_total{warehouse, table, bucket_mode}`、`paimon_connector_compaction_tasks_waiting{warehouse, table, bucket_mode}`、`paimon_connector_compaction_tasks_running{warehouse, table, bucket_mode}`、`paimon_connector_compaction_duration_seconds{warehouse, table, bucket_mode}`、`paimon_connector_compaction_input_bytes_total{warehouse, table, bucket_mode}`、`paimon_connector_compaction_output_bytes_total{warehouse, table, bucket_mode}`、`paimon_connector_compaction_level0_files_max{warehouse, table}`、`paimon_connector_compaction_thread_busy_ratio{warehouse, table}`、`paimon_connector_compaction_max_total_file_bytes{warehouse, table}`
- 告警与预留（2）：`paimon_connector_alerts_total{warehouse, table, alert_code, severity}`、`paimon_connector_scan_*`（V2 预留）

### 2.4 `PaimonMetricsRegistry` Contract
- `TableMetricScope` 重写 `createMetricGroup(String groupName, Map<String, String> variables)`（及默认 `createTableMetricGroup` 委托），强制绑定 `table = scope.tableKey()`、`warehouse = scope.warehouseHash()`；
- 重复注册返回既有实例；关闭后注册返回安全 NOOP `MetricGroup`；超 `maxTrackedTables` 跳过每表 Prometheus 注册并递增 `tableSeriesBudgetOverflows`；全方法隔离非致命 `Throwable`（含 `AssertionError`），绝不返回 `null`；
- 维护权威 `snapshotActiveMetrics()`（返回含单调 `snapshotVersion` 与活跃 `RegisteredMetricEntry` 列表的不可变快照）供 `PaimonMetricsDispatcher` 溢出版本屏障对账使用。

---

## Contract 3: `PaimonCompactionObserver` & Lock-Order Contract

```java
package io.tapdata.connector.paimon.metrics;

/**
 * Pure read-only observer for PaimonCompactionExecutor. Must never throw, block, or acquire Level 0-2 locks.
 * Uses ZERO shared ConcurrentHashMap: waiting tasks are represented by direct ActiveCompactionTask handles
 * (AtomicInteger state: WAITING -> RUNNING -> FINALIZED) + AtomicLong waitingTasks, and the single running
 * task on the 1-thread PaimonCompactionExecutor is held in AtomicReference<ActiveCompactionTask> runningTask.
 * Strictly separates Layer 1 lock-free mandatory task bookkeeping (NEVER skipped after terminal freeze)
 * from Layer 2 freeze-gated stats accounting & event publishing (R4-P1-06 / R6-P0-01 / R7-P0-01).
 */
public interface PaimonCompactionObserver {

    PaimonCompactionObserver NOOP = new PaimonCompactionObserver() {};

    /**
     * Invoked inside controlLock BEFORE delegate.execute(future): Layer 1 strictly lock-free allocation of
     * direct ActiveCompactionTask(WAITING) handle + AtomicLong waitingTasks increment (and lock-free
     * unpark of metricsControlThread if 0->1). NEVER touches any shared ConcurrentHashMap or Level 3/4 lock.
     */
    default Object onSubmitted(long taskId, long submittedAtNanos) { return null; }

    /**
     * Invoked inside controlLock if delegate.execute throws RejectedExecutionException: Layer 1 strictly
     * lock-free direct-handle CAS(WAITING -> FINALIZED) + waitingTasks.decrementAndGet() ONLY (zero CHM).
     */
    default void onSubmissionRolledBack(long taskId, Object taskHandle) {}

    /**
     * Invoked on Compaction worker thread immediately before CompactTask.call(): writes handle.startedAtNanos
     * BEFORE handle.state.compareAndSet(WAITING, RUNNING) (JLS §17.4.5 safe publication), transitions
     * waitingTasks-- / runningTasks++, publishes runningTask.set(handle), and unparks metricsControlThread
     * for 30s in-progress scheduling.
     */
    default void onStarted(long taskId, Object taskHandle, long startedAtNanos) {}

    /**
     * Invoked at most once per taskId strictly OUTSIDE controlLock: on run() finally exit, or after
     * releasing controlLock for tasks drained by cancelForStop (CANCELLED_BEFORE_START, potentially
     * running on the STOP supervisor thread).
     * For CANCELLED_BEFORE_START, executes ONLY lock-free CAS(WAITING -> FINALIZED) on taskHandle +
     * waitingTasks.decrementAndGet() (zero shared Map, zero lifecycleRwLock, zero Level 3/4 locks — R6/R7-P0-01).
     * For all other worker-thread outcomes, executes handle.state.getAndSet(FINALIZED), clears
     * runningTask.compareAndSet(handle, null), decrements runningTasks/waitingTasks & closes SlidingBusyWindow
     * unconditionally (even post-freeze), then runs Layer 2 stats/event emission under lifecycleRwLock.readLock().
     */
    default void onTerminal(
            long taskId,
            Object taskHandle,
            CompactionOutcome outcome,
            long finishedAtNanos,
            long durationMs,
            int beforeFiles,
            int afterFiles,
            long beforeBytes,
            long afterBytes,
            String errorType,
            String errorSummary) {}
}
```

---

## Contract 4: Async Non-Blocking Dispatcher & Structured Log Contract

- **SLF4J 通道**：Logger `io.tapdata.connector.paimon.metrics`，前缀 `[paimon-metrics] `，固定头 `event=... owner=... [table=...] ...`，严格标量字段 + 白名单 `errorSummary`；异步队列 `1024`，满丢弃计 `droppedEngineEvents`。
- **任务 `Log` 通道**：单一 `taskQueueLock` 保护 `ArrayDeque`（容量 `256`，原子预留 `32` 高优先级槽位，M22），双重白名单守卫仅允许 `INITIAL_SYNC_SUMMARY`、`SERVICE_STOP_SUMMARY`、`DEGRADATION_ALERT`；满丢弃计 `droppedTaskLogs`。
- **外部 Sink 邮箱**：每 Sink 独立有序 FIFO 队列（容量 `1024`），每条生命周期命令携带注册表单调 `registryVersion`。当生命周期命令溢出**或**正常出队执行 `onMetricRegistered`/`onMetricGroupClosed` 抛出异常时（R4-P1-05），均在 `mailboxLock` 内先清空所有陈旧生命周期命令、递增 `reconcileEpoch` 置 `needsReconcile=true`。当 `needsReconcile=true` 时，工作线程在锁外按有界指数退避（默认 `100ms → 5s`，测试可注入）自主唤醒重试 `onReconcile(snapshotVersion, authoritativeLiveMetrics)`（即使邮箱空闲无新事件）；成功后推进 `lastReconciledVersion` 丢弃 `<= lastReconciledVersion` 的过时命令，失败则计 `sinkFailures` 保持 `needsReconcile=true` 继续退避重试；定稿后的单消费者 `performResourceCloseLocked()` 唤醒邮箱并触发最终空快照对账。最终对账最多尝试 3 次，成功或用尽预算后调用一次 `sink.close()`。每次非致命异常都计入 `sinkFailures`，即使关闭抛错也释放引用并关闭两个线程池。
- **关闭顺序与线程（区分控制线程与分发线程）**：专用根 `ThreadGroup` 工厂显式 `setContextClassLoader(null)`（不依赖保留调用方 TCCL 的 `PaimonBackgroundThreads`）。各通道的 worker 采用 `core=0, max=1, keepAlive=60s`，独立 launcher 在运行期预启动且不超时。终态汇总入队后，两个日志通道排空并关闭。外部 Sink 的 launcher 在空闲 60 秒后退出。冻结后收到资源释放请求时，由正在排空邮箱的 worker 或初始化时预建的关闭线程完成最终对账和关闭，无需重启 launcher。专用 `metricsControlThread` 为单一 `daemon` 控制线程（运行期不空闲退出，仅在 `TERMINAL_FROZEN` 并排空关闭后退出）。提前到达的 `onResourcesClosed()` 仅发布 `volatile resourcesCloseRequested=true` 并唤醒控制线程；实际关闭残余 Scope、触发最终 Sink 对账与 `sink.close()` 以及断开对 `PaimonService`/Collector/原生 Gauge 强引用均统一由定稿后的单消费者 `performResourceCloseLocked()` 执行。

---

## Contract 5: V2 Prometheus Compatibility Verification Contract (`RecordingPrometheusSink`)

测试用 `RecordingPrometheusSink` 必须以真实 Prometheus 导出序列键 `SeriesKey(metricName, sortedLabels)`（支持可选 V2 Engine `task_scope` 常量标签模拟同库多 Service 共享 Collector）做断言：
1. 所有注册的 `name` 与标签满足白名单与正则契约，且均包含 `warehouse` 标签，`result` 统一使用 `success|failed|publish_failed`；
2. Counter 连续采样严格单调非递减，不受 `-1` 或失败提交污染（M03, M15）；
3. 并发更新 + 抓取 `ReadOnlyHistogram#snapshot()`（10,000+ 样本）恒满足 `+Inf == count`、累计桶单调非递减、快照数组不可变（M17, M24）；
4. 异库同名表及异端点/异 Access Point 同路径 S3/S3A/OSS（含 `s3Properties` 中 `fs.s3a.bucket.<bucket>.accesspoint.arn`、bucket 级 `fs.s3a.bucket.<bucket>.endpoint` 与全局 `fs.s3a.endpoint` 覆盖后的最终生效目标差异）经 `warehouse` 标签导出不同 `SeriesKey`；同库多 Service 在独立 Registry 或配置 V2 `task_scope` 常量标签下服务级 Callback 序列与表级序列均互不碰撞且注销互不影响（M18）；
5. DDL 迟到 `onMetricGroupClosed(oldScope)` 不删除新代次 `SeriesKey`（M14）；
6. 邮箱溢出（含“旧 REGISTER 在队 + CLOSE 溢出”）、正常非溢出 `REGISTER`/`CLOSE` 回调抛错在空闲邮箱下的自动退避自愈、以及 `onReconcile` 首调抛错重试，经版本屏障对账与最终关闭屏障后均与权威快照一致且关闭后归零（M23）。
