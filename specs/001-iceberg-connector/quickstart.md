# Quickstart: Iceberg 目标端连接器验证指南

**Date**: 2026-12-11

本指南说明如何构建模块、运行测试，以及逐个用户故事做验证。配置项见 [contracts/connector-config.md](contracts/connector-config.md)，状态与摘要属性见 [data-model.md](data-model.md)。

## 前置条件

- JDK 17 或更高，Maven 3.8+。
- 能访问 Maven Central（首次构建需要下载 Iceberg 1.12.0）。
- 集成测试可选：本地 Docker，用于 MinIO 与 Hive Metastore。

## 构建

```bash
# 在仓库根目录
mvn -q -pl connectors/iceberg-connector -am -DskipTests package
# 产物：connectors/iceberg-connector/target/iceberg-connector-v*.jar
```

检查打包结果里 Iceberg 的 `FileIO` 服务声明是否被 shade 正确合并：

```bash
unzip -p connectors/iceberg-connector/target/iceberg-connector-v*.jar META-INF/services/org.apache.iceberg.io.FileIO
```

## 单元测试

```bash
mvn -q -pl connectors/iceberg-connector test
```

单元测试不依赖集群，使用 `InMemoryCatalog` 与临时目录。覆盖范围：类型映射矩阵、两种写入策略的分派、提交计划与异常映射、状态读写、微批决策。

## 集成测试

```bash
mvn -q -pl connectors/iceberg-connector -DskipITs=false verify
```

需要 MinIO 与 Hive Metastore 在本地运行。

## 按用户故事验证

### 故事 1：初始同步到三种格式版本

1. 用 `InMemoryCatalog` 建三张表，`format-version` 分别为 1、2、3。
2. 写入 1000 行初始同步事件。
3. 读回：行数为 1000；版本 1 的表每行 `_tapdata_op = 'I'`；版本 2、3 的表没有删除文件；表的格式版本、分区、属性未变。

### 故事 2：版本 2、3 按主键更新

1. 对同一主键依次写入：插入、更新、再更新、删除、再插入，分两次提交。
2. 再对另一主键在一个提交内写入：插入、更新。
3. 读回：两个主键各只有一行，值等于最后一次写入；读回时每个主键恰好 0 或 1 行。

### 故事 3：版本 1 追加写

1. 对版本 1 的表写入插入、更新、删除各一条。
2. 读回三行，标记依次为 `I`、`U`、`D`；每行的 `_tapdata_op_ts` 递增。
3. 按 `ROW_NUMBER() OVER (PARTITION BY <主键> ORDER BY _tapdata_op_ts DESC)` 取最新一条并排除 `D`，结果与源表一致。
4. 删掉表里的 `_tapdata_op` 列后再写入，确认该列被自动补上。

### 故事 4：故障重启

1. **提交后、回调前中断**：让位点回调抛出异常模拟进程被杀；重建 `IcebergService`（复用同一个 `stateMap`），重放同一批事件后继续写入。
   - 版本 2、3：无重复无丢失。
   - 版本 1：无重复无丢失。
2. **提交中断网**：用会抛 `CommitStateUnknownException` 的 `TableCommitter` 替身；确认任务失败、位点未被确认、没有重试、且 `pending` 文件清单留在 `stateMap` 中不被提前删除。
3. **残留文件清理（状态清单驱动）**：在 `stateMap` 预置一条 `pending` 记录（对应未生效的 `seq >= startingSeq` 与实际存在的数据文件）；启动恢复后对应文件被删除、`pending` 被清空；另测 `pending.seq < startingSeq`（已提交）时文件保留、仅清空 `pending`，且不删除其他提交者的文件。

### 故事 5：目录

- Hadoop Catalog：仓库指向本地临时目录、MinIO bucket，各跑一遍故事 1。
- Hive Catalog：对本地 Metastore 建库、建表、写入、删表，用 Metastore 客户端核对。
- `catalogType=glue`：连接测试返回 `ICEBERG_CATALOG_TYPE_UNSUPPORTED`。

### 故事 6：表管理

- 目标库不存在时建表：库和表都被创建。
- 已有表写入：结构、分区、属性、格式版本不变。
- 清表：数据为空，结构仍在。
- 收到加字段事件：任务失败，错误码 `ICEBERG_DDL_UNSUPPORTED`。

### 故事 7：停止与日志

- 有未提交数据时调用停止：数据在停止返回后可见。
- 最终提交挂起超过 `stopTimeoutSeconds`：停止以失败返回。
- 日志采集器里能按表名和序号找到 `iceberg_commit` 记录。

## 端到端验收

在引擎内运行真实同步任务，覆盖 Spec 附录 §17.1 的 A1–A10。其中 A4、A5 依赖对 O-2 两个前提的验证结论（位点可比较、状态崩溃后可见）。
