# Tapdata Paimon-Plus Connector 隐式状态机全景与 TLA+ 形式化数学验证套件

> **验证基线**
> - Connector 代码：`connectors/paimon-plus-connector` @ `ba86ff004`（全量审计全部 54 个主源码文件 + 2 个 `overwrite` 覆写类 + `pom.xml` + 17 份历史 Spec/Review）
> - Apache Paimon 内核源码：本地 `release-1.3.2`（`5c59e6cb01`，已核对与 tag `release-1.3.2` 零 Java 源码差异）
> - Tapdata PDK 引擎契约（只读审计）：`tapdata` / `tapdata-common-lib` / `connector-core`
> - 形式化验证器：图灵奖得主 Leslie Lamport 发明的 **TLA+ / TLC Version 2.19**（`tla2tools.jar v1.7.4`）
> - 修改边界：**严格限定在 `connectors/paimon-plus-connector` 范围内，零修改 Tapdata 内核**

---

## 一、核心交付物导航

| 文档 / 资产 | 定位与内容 |
|---|---|
| [`01-IMPLICIT-STATE-MACHINES-ATLAS.md`](./01-IMPLICIT-STATE-MACHINES-ATLAS.md) | 全部 **18 个显式与隐藏隐式状态机**的完整定义、全部字段与锁序 DAG、外部 PDK 指令跳转矩阵、以及 Tapdata 内核真实并发契约对历史 Spec 假设的 4 项证伪 |
| [`02-PAIMON-1.3.2-KERNEL-SPILL-COMPACTION-AUDIT.md`](./02-PAIMON-1.3.2-KERNEL-SPILL-COMPACTION-AUDIT.md) | 基于本地 Apache Paimon 1.3.2 源码的 **Spill / Compaction 停止 / Write / Commit / IOManager / RocksDB** 深度内核挖掘（14 大内核陷阱 + `pom.xml` Shade 过滤漏洞与 `overwrite/ThreadUtils` 残余缺陷） |
| [`03-VULNERABILITY-CATALOG-AND-FIX-BLUEPRINT.md`](./03-VULNERABILITY-CATALOG-AND-FIX-BLUEPRINT.md) | 全部逻辑漏洞按 P0/P1/P2/P3 分级总表（含反例索引）、**100% Connector 范围无侵入修复蓝图**，以及面向 Lakehouse 100x 核心性能与架构演进路线图 |
| [`tla/TLC-VERIFICATION-RESULTS.md`](./tla/TLC-VERIFICATION-RESULTS.md) | **28 组 TLC 2.19 真机穷举验证报告**：24 组 `CURRENT` 最短反例轨迹（含 13 步跨 JVM POSIX 竞态链、12 步 Paimon `AsyncPositionOutputStream` 死循环链）+ 4 组 `FIXED` 全状态空间 0 违例与活性证明 |
| [`tla/PaimonSpillLeaseProtocol.tla`](./tla/PaimonSpillLeaseProtocol.tla) | Spill 租约、跨 JVM 回收、符号链接根、INV-02 强引用与 Paimon `IOManagerImpl` 复活 TLA+ 规约 |
| [`tla/PaimonCompactionStopProtocol.tla`](./tla/PaimonCompactionStopProtocol.tla) | Compaction 执行、STOP 受控取消、`AsyncPositionOutputStream`、`PaimonNativeCommitterClose` TLA+ 规约 |
| [`tla/PaimonConnectorLifecycle.tla`](./tla/PaimonConnectorLifecycle.tla) | Connector 全局生命周期、异步提交调度器、微批屏障、`streamRead`、动态桶护栏与多 ClassLoader 所有权 TLA+ 规约 |
| [`tla/PaimonEndToEndComposition.tla`](./tla/PaimonEndToEndComposition.tla) | **端到端跨层组合模型**（Tapdata 引擎 ↔ Connector ↔ Paimon 1.3.2 三层联合级联 + `WF_vars` 弱公平时序活性 `EventualSafeTermination` 证明） |
| [`tla/verify-all.sh`](./tla/verify-all.sh) | 一键复现全部 4 套 SANY 语义校验 + 28 组 TLC 2.19 穷举验证的自动化脚本 |

---

## 二、一键复现 TLC 2.19 数学验证

```bash
# 下载官方 tla2tools.jar (v1.7.4+) 后执行：
cd connectors/paimon-plus-connector/src/doc/formal-verification/tla
TLA2TOOLS_JAR=/path/to/tla2tools.jar ./verify-all.sh
```

预期输出：`Summary: 28 passed expectations, 0 unexpected.`
- **24 / 24 组 `*_Current_*.cfg`**：全部在 `Mode = "CURRENT"` 下由 TLC 2.19 机械定位精确不变式违例，输出数学最短 BFS 反例路径。
- **4 / 4 组 `*_Fixed.cfg`**：全部在 `Mode = "FIXED"` 且同时开启全部并发故障注入开关下，完成全可达状态空间穷举校验，**0 安全违例、0 活性违例**。

---

## 三、最高危跨层发现总览（Top 10 降维击穿点）

| 编号 | 级别 | 跨层链路 | TLC 最短反例 | 致命后果 |
|---|---|---|---|---|
| **C1** | **P0** | `writeRecords` 转换/校验失败 + `onStop()` 无条件 drain | 5 步 (`C1`) | `writeContext.failed` 仍为 `false`，停机阶段**将失败批次已写入的前 `1..k` 行及孤儿 `DELETE` 持久化提交到 Paimon（数据损坏）** |
| **F1 / F1b** | **P0** | `PaimonSpillLease.provisionRoot` (`CREATE_NEW`→`tryLock`) ↔ 跨 JVM `PaimonSpillReclaimer` | 11 步 / 13 步 (`F1`, `F1b`) | 跨 JVM 回收器在建锁窗口内抢锁并 unlink `owner.lock`；Owner 仍在已 unlink inode 上 `tryLock` 成功并创建 `io/`，形成**无锁活跃目录，崩溃后永久不可回收泄漏** |
| **P132-AsyncOut + F3** | **P0** | `PaimonCompactionExecutor.cancelForStop` ↔ Paimon 1.3.2 默认 `async-file-write=true` (`AsyncPositionOutputStream`) | 6 步 / 12 步 (`F3`, `P132_AsyncOutZombie`) | 中断 Compaction 线程后 `AsyncPositionOutputStream.close()` 投递 `EndEvent` 失败且被 `closeQuietly` 吞掉，**后台写线程永久死循环泄漏 FD/S3 分片上传**，且 `onlyExpectedInterruption()` 拒绝包装中断导致 STOP 报错 |
| **Cascade-1 (F5 + 60s强切 + CL)** | **P0** | Tapdata 中断 `onStop()` → `closeForStop(false)` (F5) → 引擎 60s `forceStoppingTask` → 新 CL 重启 | 5 步 (`Cascade1_SplitBrain`) | `closeForStop(false)` 无法取消在途 Compaction，卡死至 180s；Tapdata 60s 强切任务 `stopped` 后在新 ClassLoader 重启，绕过 per-CL `ACTIVE_PHYSICAL_TABLE_OWNERS`，造成**同物理表双写脑裂** |
| **F2** | **P0** | `GuardedFuture.cancelForStop` 双读 `volatile state.runner` vs worker 锁外置空 | 7 步 (`F2_NPE`) | `state.runner != null && state.runner.isInterrupted()` 触发 NPE，中止剩余任务取消并强转 `FAILED_RETAINED` |
| **C2** | **P0** | `startCloseOperation` 先设 `stopController.started=true` 后异步 `lifecycle.beginStopping()` ↔ `flushScheduledTable()` | 6 步 (`C2`) | 正常停机触发调度器竞态误毒化 `stickyWriteFailure`，导致正常 `onStop()` 失败并跳过 offset 回调与最终 Compaction |
| **C3** | **P0** | `PaimonDmlImageValidator.validateBatch` 遗漏 `UPDATE_BEFORE` 校验 | 代码实证 | 固定桶 / `POSTPONE_MODE` / `changelog-producer=input` 跨分区更新静默跳过 `UPDATE_BEFORE`，在旧分区遗留幽灵脏行 |
| **Cascade-3 (`abort` 陷阱)** | **P0** | 迟到 `admitFinalCommit` 拒绝 + Paimon 1.3.2 `FileStoreCommitImpl.abort()` | 4 步 (`Cascade3`) | Paimon 1.3.2 `FileStoreCommitImpl.abort()` **未剔除 `compactAfter ∩ compactBefore` 中的升级存活文件**，一旦调用将直接删除历史已提交快照的存活数据文件 |
| **Cascade-2 (无界 Spill)** | **P1** | Paimon 1.3.2 `BinaryExternalSortBuffer.write()` 忽略 `max-disk-size` + `ChannelWriterOutputView.closeAndDelete()` 掩码泄漏 | 3 步 (`Cascade2`) | 单热桶无上限写爆本地磁盘；写满后 `closeAndDelete()` 抛 `IllegalStateException` 掩盖原始 `IOException` 并泄漏打开 FD；`MergeTreeWriter.close()` 永不调用 `writeBuffer.clear()` |
| **C4 / C5 / C6 / F6 / F7 / F8** | **P1** | `streamRead` 绕过生命周期、预 `retain()` 泄漏异步线程池、`Preflight` 孤儿 `Scope`、符号链接根漏回收、`pom.xml` `ThreadUtils` shade 过滤失效、回滚破坏 INV-02 | 2~10 步 (全量验证) | 覆盖 Catalog 释放后使用、核心线程/ClassLoader 永久泄漏、macOS/Linux 软链临时盘永不回收、`FileLock` 被 GC 提前释放等全链路隐蔽漏洞 |
