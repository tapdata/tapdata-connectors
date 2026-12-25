# Implementation Plan: Iceberg 目标端连接器（格式版本 1 / 2 / 3 写入）

**Branch**: `feature/iceberg-connector-spec` | **Date**: 2026-12-11（2026-12-19 增补 ORC） | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `/specs/001-iceberg-connector/spec.md`

## Summary

在 `connectors/iceberg-connector` 新增一个 Tapdata 目标端连接器，把初始同步数据与 CDC 事件写入 Iceberg 表。目标表为格式版本 1 时追加写并打操作类型标记；为版本 2、3 时在增量阶段按主键更新（equality delete）。数据文件与元数据由 `iceberg-core` 1.12.0 生成，连接器只实现提交编排：微批触发 → 关闭写入器 → `newAppend()` / `newRowDelta()` 提交 → 成功后按序确认位点。目录支持 Hadoop Catalog（含对象存储）与 Hive Catalog，通过 `CatalogProvider` 抽象可扩展。

架构、接口与源码引用全部来自 Spec 的"设计契约（附录）"（§2–§22），本计划不重新做技术选型。

**2026-12-19 增补**：数据文件格式从只支持 Parquet 扩展为 Parquet 与 ORC。增量计划见本文末尾"ORC 数据文件写入（增补计划）"一节，依据是 Spec US8、FR-027–FR-031 与附录 §23。这一增补不改变已有的提交编排，只改"写入器从哪里拿文件格式"。

## Technical Context

**Language/Version**: Java 17（`iceberg-core:1.12.0` 的 class 文件主版本为 61）

**Primary Dependencies**:
`org.apache.iceberg:iceberg-core:1.12.0`、`iceberg-data:1.12.0`、`iceberg-parquet:1.12.0`、`iceberg-hive-metastore:1.12.0`；`org.apache.hadoop:hadoop-common`、`hadoop-hdfs-client`、`hadoop-aws`（版本见 research.md R-1）；`io.tapdata:tapdata-pdk-api`（provided）。不引入任何 `org.apache.iceberg.flink` 构件。

2026-12-19 增补（ORC 数据文件，尚未实现）：计划新增 `org.apache.iceberg:iceberg-orc:1.12.0`，它带入 `orc-core:1.9.9`（无 Hive 版）、`orc-shims`、`hive-storage-api` 等；新增一个枚举类承载格式的解析，写入器与 `TableHandle` 各加一个格式字段。详见 Spec §23 与 research.md R-11，类路径验证先于编码。

**Storage**: Iceberg 表；仓库位于本地文件系统、HDFS 或 S3 兼容对象存储；元数据目录为 Hadoop Catalog 或 Hive Metastore。连接器状态保存在引擎的 `stateMap`。

**Testing**: JUnit 5 + Mockito（与 `paimon-plus-connector` 一致）。单元测试用 `iceberg-core` 自带的 `InMemoryCatalog` 与本地临时目录；集成测试用 MinIO、RustFS（Testcontainers）与本地 Hive Metastore。2026-12-19 起：凡以"写入后读回"为验证手段的测试，都在 Parquet、ORC 两种格式下各跑一遍（Spec §17.2）。

**Target Platform**: Tapdata 引擎进程内，JDK 17 及以上。

**Project Type**: 引擎连接器模块（Maven 子模块，shade 成带依赖的 jar）

**Performance Goals**: 初始同步 100 万行可完成；增量提交默认 5000 条或 10 秒触发。吞吐目标待压测后确定（Spec O-4）。

**Constraints**: 提交成功之前不得确认位点；`commit()` 的结果未知时不得自行重试；每次 Iceberg 提交对应一个微批，不合并多个微批；Java 17 是硬性要求。

**Scale/Scope**: 单进程、每表一把锁、每表一个写入器；8 个用户故事（2026-12-19 增补 US8）；31 条功能需求（FR-027–FR-031 为增补）。

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

`.specify/memory/constitution.md` 仍是未填写的模板，没有任何项目原则可检查。本门禁按"无适用原则"通过；项目建立原则后需要回头复查。

## Project Structure

### Documentation (this feature)

```text
specs/001-iceberg-connector/
├── plan.md              # 本文件
├── research.md          # 技术决策与依据
├── data-model.md        # 实体、状态键、快照摘要键
├── quickstart.md        # 验证与运行指南
├── contracts/           # 对外契约
│   ├── connector-config.md     # spec.json 配置项
│   ├── engine-capabilities.md  # 引擎能力注册与事件处理
│   ├── error-codes.md          # 错误码与日志事件
├── checklists/requirements.md
└── tasks.md             # 由 /speckit-tasks 生成
```

### Source Code (repository root)

```text
connectors/iceberg-connector/
├── pom.xml                                   # java.version=17，shade 打包
├── src/main/resources/
│   ├── spec.json                             # 连接器配置定义
│   └── docs/iceberg_en_US.md, iceberg_zh_CN.md
└── src/main/java/io/tapdata/connector/iceberg/
    ├── IcebergConnector.java
    ├── config/       IcebergConfig, IcebergWriteOptions, TableSettings
    ├── catalog/      CatalogProvider, CatalogProviderFactory, CatalogConfig,
    │                 CatalogHandle, HadoopCatalogProvider, HiveCatalogProvider
    ├── table/        TableResolver, TableHandle
    ├── schema/       TapTypeMapper, TapSchemaMapper, OperationMarkerColumn
    ├── record/       RowMapper
    ├── write/        WriteStrategy, WriteStrategyFactory, WriteEnvelope, Op,
    │                 AppendOnlyStrategy, EqualityDeltaStrategy,
    │                 RecordAppendTaskWriter, RecordDeltaTaskWriter,
    │                 DataFileFormat                      # 2026-12-19 增补：文件格式的解析与校验
    ├── commit/       CommitCoordinator, CommitPlanner, TableCommitter,
    │                 CommitUnit, CommitOutcome, CommitStatus,
    │                 CommitStateStore, MicroBatchCoordinator, OffsetReplayFilter,
    │                 TimedCommitScheduler, OffsetCallbackDispatcher
    ├── service/      IcebergService, TableSessionManager, StopController, EventRecordWriter
    └── exception/    IcebergErrorCode, IcebergConnectorException
connectors/pom.xml                           # 注册 <module>iceberg-connector</module>
src/test/java/io/tapdata/connector/iceberg/  # 单元测试，包路径与 main 对应
src/it/java/                                  # 集成测试（MinIO、Hive Metastore、RustFS）
```

**Structure Decision**: 单个 Maven 子模块，放在 `connectors/iceberg-connector`，与 `paimon-plus-connector` 平级并沿用它的打包方式。包结构按依赖方向自上而下分层（Spec 附录 §4.2）：`service → commit / write / schema / catalog / config → exception`。`write` 与 `commit` 之间只通过 `WriteResult` 和 `CommitUnit` 耦合。

2026-12-19：ORC 增补不改变这个结构。文件格式的解析、校验集中在一个类（`config/DataFileFormat`），不按文件格式拆子包，也不为 ORC 另写一套写入器。

## Complexity Tracking

宪法门禁没有违规项，本表为空。以下两处是有意增加的复杂度，记录其理由：

| 设计点 | 为什么需要 | 被否决的更简单做法 |
| --- | --- | --- |
| 提交层拆成 `CommitPlanner` 与 `TableCommitter` | 计划（组织表操作）与执行（调用 `commit()`、映射异常）分开，前者可脱离真实 Catalog 做单元测试 | 一个大类同时负责两者 |
| V1 重放过滤 `OffsetReplayFilter` | 追加写不幂等，没有它重启后会重复 | 接受重复行 |
| 2026-12-19：文件格式的解析集中到 `DataFileFormat` | 决定规则有 8 种场景，还要区分已有表与新建表；分散在写入器里会各写一遍且容易漏掉预检 | 在两个写入器里各自读表属性 |
| 2026-12-19：`TableHandle` 持有已解析的格式 | 运行期间格式必须不变（FR-028），而 `Table` 会被多次刷新 | 每次写文件时现读表属性 |

---

## ORC 数据文件写入（增补计划，2026-12-19）

**状态**: 已于 2026-12-19 按 M1–M6 实现，代码尚未提交。与计划的出入见文末"实施记录"；细粒度任务状态见 `tasks.md` Phase 12（T078–T097）。

**开始编码前的两个前提**:

1. 用户确认 Spec O-5（未指定格式时跟随已有表）、O-6（表的默认格式不受支持时预检失败）、O-7（ORC 默认压缩 `zstd`）。未确认前只能做验证关口（T078–T083），因为这三项决定解析规则和默认值。
2. 验证关口全部有结论。任何一项不成立，先改 Spec §23 再调整下面的设计。

### A. 目标与边界

**要达成的状态**: 往 ORC 表里写数据时，往 Parquet 表里写的每一条规则都成立——版本 1 的追加写与标记列、版本 2/3 的初始同步纯追加、版本 2/3 的按主键更新、先提交后确认位点、故障恢复清理。每张表的格式在首次为写入加载或建表时确定，可配置、可预检。

**明确不做**:

- 不为 ORC 另写一套写入器、策略类或提交逻辑。
- 不开放删除文件的格式配置；删除文件始终与数据文件同格式。
- 不支持 Avro 数据文件。
- 不新增 ORC 的条带大小、块大小、布隆过滤器等调优配置项，这些走已有的 `tableProperties`。
- 不改连接器状态的格式，不改快照摘要属性，不改位点与恢复逻辑。
- 不改 `TapTypeMapper` 的映射规则（除非验证关口第 4 项不成立，见 G）。

### B. 验证关口（T078–T083，最先做）

| # | 验证什么 | 怎么做 | 通过标准 | 不通过时 |
| --- | --- | --- | --- | --- |
| 1 | 类路径（Spec R-8） | 加上 `iceberg-orc:1.12.0` 后跑 `mvn dependency:tree`，列出所有新增构件；在引擎类路径下检查 `org.apache.orc`、`org.apache.hadoop.hive.ql.exec.vector`（`hive-storage-api`）、`org.threeten.extra` 是否有别的版本 | 这些包在依赖树里各只有一个版本；现有 47 个单元测试与本地集成测试全绿 | 逐个排除冲突构件；排除不掉则 ORC 支持顺延，恢复 Spec 后续版本 F-4 |
| 2 | 压缩对删除文件生效 | 版本 2 的 ORC 表，分别用 `zstd` 和 `none` 各写一批带更新的数据 | 两次产出的按主键删除文件大小有明显差异，或能从文件尾读出压缩编码 | 写入属性里同时放 `write.orc.compression-codec` 与 `write.delete.orc.compression-codec` |
| 3 | ORC 位置删除在对象存储上可写可读 | 在 RustFS 上对版本 2 的 ORC 表写入"同一提交内同主键两条" | 读回只剩一条，无残留文件 | 查 `PhysicalFsWriter` 对输出流的要求；必要时列为限制并写入文档 |
| 4 | 1582 年前的时间戳（Spec R-10） | 写入 `1000-01-01 00:00:00`、`1582-10-04`、`1582-10-15` 及其前后各一秒，读回比对 | 全部一致 | 在写入 ORC 表前拒绝这类值，报 `ICEBERG_VALUE_OUT_OF_RANGE` 并指出字段；更新 Spec §23.5 |
| 5 | 包体积与加载耗时 | 打包前后比较 shaded jar 大小；记录引擎加载连接器 jar 的耗时 | 增量记入 `research.md` R-11，没有数量级变化 | 记录并评估是否需要排除 ORC 的无用资源 |

结论写入 `research.md` 的 R-11。

### C. 设计

#### C1. `config/DataFileFormat`：格式的解析与校验（新增）

一个枚举，承载 Spec §23.2 的全部规则，使写入器和其他调用方不需要接触表属性名。

```java
public enum DataFileFormat {
    PARQUET, ORC;

    /** 解析配置项 fileFormat：空白表示未指定，返回 null；非法值抛 ICEBERG_CONFIG_INVALID。 */
    static DataFileFormat parseConfigured(String value);

    /** 已有表：显式配置优先，其次表属性 write.format.default；两者都给不出受支持的格式时抛 ICEBERG_CONFIG_INVALID。 */
    static DataFileFormat resolveExisting(Table table, DataFileFormat configured);

    /** 新建表：显式配置优先，其次建表属性里的 write.format.default，最后 PARQUET；建表属性里的值不受支持时抛 ICEBERG_CONFIG_INVALID。 */
    static DataFileFormat resolveForCreate(DataFileFormat configured, Map<String, String> createProperties);

    /** 转成 Iceberg 的 FileFormat，供写入器工厂与输出文件工厂使用。 */
    FileFormat toIceberg();

    /** 该格式对应的压缩属性名。 */
    String compressionProperty();
}
```

不直接用 Iceberg 的 `FileFormat.fromString` 做校验：它能接受 `avro`，而连接器只承诺 Parquet 与 ORC。

#### C2. `table/TableHandle` 与 `table/TableResolver`

- `TableHandle` 增加一个 `final` 字段 `DataFileFormat format` 和访问方法 `format()`。它在构造时确定，之后不变。
- **运行期间格式不变的保证**（FR-028）：连接器在多处调用 `TableHandle.refresh()` 和 `table.refresh()`，刷新的是表元数据。TableResolver 按表缓存格式并传给各批次的句柄，所以即使别的引擎中途改了表的默认格式，本任务也一直用首次解析出的格式，直到任务重启或删表。
- `TableResolver.load`：加载表、校验格式版本之后调用 `resolveExisting`。
- `TableResolver.create`：
  1. 先拼好建表属性（现有逻辑，含用户给的 `tableProperties`）。
  2. 调 `resolveForCreate` 得到最终格式。
  3. 把 `write.format.default` 写为最终格式（覆盖用户给的那一项）。
  4. 建表。遇到"表已存在"而转去 `load` 时，`load` 会按已有表的规则重新解析，结果正确。
- **两条告警**由 `TableResolver` 在解析后判断并输出，每张表每个任务最多一次：
  - `iceberg_file_format_mismatch`：显式配置与已有表的默认格式不同。字段：table、configuredFormat、tableFormat。
  - `iceberg_delete_format_ignored`：表属性设置了 `write.delete.format.default`。字段：table、deleteFormat。

#### C3. 两个写入器

`write/RecordAppendTaskWriter.java`（4 处）与 `write/RecordDeltaTaskWriter.java`（3 处）做同一件事：

```java
DataFileFormat format = tableHandle.format();
FileFormat icebergFormat = format.toIceberg();

// 两个工厂在构造时都会读取默认格式
Table table = WriterTable.forHandle(tableHandle);
String codec = options.compressionCodecFor(format);
Map<String, String> writerProps = new LinkedHashMap<>();
writerProps.put(format.compressionProperty(), codec);
writerProps.put(format.deleteCompressionProperty(), codec); // 仅 RecordDeltaTaskWriter

// 数据文件与删除文件传同一个格式
new GenericFileWriterFactory.Builder(table)
        .dataFileFormat(icebergFormat)
        .deleteFileFormat(icebergFormat)      // 仅 RecordDeltaTaskWriter
        ...
OutputFileFactory.builderFor(table, 0, commitSeq).format(icebergFormat)
```

继续显式向 Iceberg 传格式（不交给它自己读表属性），否则"配置与表不一致时按配置写"做不到。

#### C4. 配置：`config/IcebergWriteOptions` 与 `config/IcebergConfig`

- `IcebergWriteOptions` 构造器增加两个参数：`fileFormat`（可为空）与 `orcCompressionCodec`。构造器参数从 9 个增至 11 个，同步修改 `defaults()`、`IcebergConfig.fromMaps` 和所有测试里的调用处。
- 新增常量 `DEFAULT_ORC_CODEC = "zstd"`（待 O-7 确认）和白名单 `VALID_ORC_CODECS = zstd, snappy, zlib, lz4, none`。
- `fileFormat` 在 `IcebergWriteOptions` 里就调用 `DataFileFormat.parseConfigured`，非法值在配置校验阶段失败。
- `orcCompressionCodec` 的归一方式与 `parquetCompressionCodec` 相同：去首尾空白、转小写；空值取默认。
- `fileFormat` 只做节点级配置，不做表级覆盖。

#### C5. 配置界面与日志

- `src/main/resources/spec.json`：在 `parquetCompressionCodec`（`x-index` 80）之后加两项。
  - `fileFormat`：下拉，三个选项——"跟随表"（值 `""`）、`parquet`、`orc`；默认 `""`。
  - `orcCompressionCodec`：下拉，`zstd`、`snappy`、`zlib`、`lz4`、`none`；默认 `zstd`。
  - 两个语言包各加两组标题键。空字符串作为下拉选项值能否被引擎接受，需要在引擎里确认（T094）。
- `commit/CommitCoordinator.java` 第 188 行的 `iceberg_commit` 事件增加字段 `fileFormat`。

### D. 执行顺序

| 里程碑 | 内容 | 任务 | 完成判定 |
| --- | --- | --- | --- |
| M0 | 用户确认 O-5、O-6、O-7 | — | 三项都有结论 |
| M1 | 验证关口 | T078–T083 | B 表五项都有记录；不成立项已回写 Spec |
| M2 | 格式解析接入表句柄 | T084 → T090 → T091 | `DataFileFormatTest` 按 Spec §23.2 逐行通过；此时写入器行为不变 |
| M3 | 写入器与配置改用句柄里的格式 | T085 → T092 → T093 | ORC 表写出 `.orc` 数据文件；Parquet 测试全绿 |
| M4 | 测试矩阵与类型往返 | T086 → T087 | 现有读回类测试在两种格式下都通过；A13 通过 |
| M5 | 对象存储冒烟与日志 | T088 → T089 → T095 | RustFS 上 ORC 用例通过；两类新告警的字段断言通过 |
| M6 | 配置界面、文档、收尾 | T094 → T096 → T097 | 完整构建通过；shaded jar 不含测试依赖 |

M2 与 M3 分两步是为了让"行为不变的结构调整"和"行为变化"落在不同提交里，出问题时好定位。T079–T082 彼此独立，可并行；T084、T085、T087、T088 的测试可以先写。

### E. 提交拆分建议

每个提交都要求完整构建通过（`clean test failsafe:integration-test failsafe:verify package -DskipITs=false`），保持一个提交只做一类事：

1. **构建依赖**：`pom.xml` 加 `iceberg-orc`；`research.md` R-11 写入验证结论。此提交不改变任何运行行为。
2. **格式解析与写入器**：`DataFileFormat`、`TableHandle`、`TableResolver`、两个写入器、`IcebergWriteOptions`、`IcebergConfig`，以及它们的单元测试（`DataFileFormatTest`、`IcebergWriteOptionsTest`、两个写入器测试的参数化）。从这一提交起，已有的 ORC 表开始按 ORC 写入。
3. **测试矩阵**：surefire 第二个执行 `orc-test`、`TestFixtures` 的格式开关、`FileTypeEdgeValueRoundTripTest`、`OrcCompressionTest`、`RustfsSmokeIT` 的格式参数化、`LoggingTest` 的扩展与对应的日志实现。
4. **配置界面与文档**：`spec.json` 及 i18n 键、`README.md`、两份连接器文档，以及规格文件（`spec.md`、`tasks.md`、`plan.md`、`research.md`、`contracts/`）的增补。

提交前检查暂存区只包含 `connectors/iceberg-connector/` 与 `specs/001-iceberg-connector/` 下的文件。

### F. 测试策略

- **不写 ORC 专用的一套业务测试，也不逐个改测试。** `TestFixtures.createTableWithVersion` 建表时统一设置表属性 `write.format.default`，取值来自系统属性 `tapdata.iceberg.test.fileFormat`；`pom.xml` 的 surefire 增加第二个执行 `orc-test`，把整套单元测试用 ORC 再跑一遍，报告写到 `target/surefire-orc-reports`。因为连接器默认跟随表，现有的二十来处建表一行不用改就得到 ORC 表。（原计划逐个用 `@ParameterizedTest` 参数化，实现时发现改动面大且容易漏，改为整体再跑一遍。）
- **专属于格式的用例只有三组**：
  1. `config/DataFileFormatTest` 与 `table/TableResolverFileFormatTest`：Spec §23.2 的每一行一个用例，再加大小写与首尾空白的归一、显式配置与表格式不一致时的告警判定、句柄在刷新后保持格式。
  2. `config/IcebergWriteOptionsTest`：两个新配置项的合法值与非法值。
  3. `write/OrcCompressionTest`：五种 ORC 编码对数据文件、按主键删除、位置删除都生效（读文件内的压缩标记，不比文件大小）。
  4. `schema/FileTypeEdgeValueRoundTripTest`：1582 年前后的时间戳、微秒精度、`decimal(38)` 往返，两种格式各跑一遍；全部类型的往返由现有 `TapTypeMapperTest` 在 ORC 那一轮覆盖。
- **ORC 下要额外断言的**：数据文件与删除文件以 `.orc` 结尾（通过表的快照清单取文件路径）；版本 3 的 deletion vector 仍以 `.puffin` 结尾。
- **显式配置的路径**（`fileFormat=orc` 或 `parquet` 与表不一致）在 `DataFileFormatTest` 里直接测解析函数，不经过完整的写入流程。
- **集成层**：`RustfsSmokeIT` 增加一个 ORC 用例，与现有 Parquet 用例共用容器启动和读回断言，只有建表属性与文件后缀断言不同。

### G. 风险的触发条件与应对

| 风险 | 触发信号 | 应对 |
| --- | --- | --- |
| R-8 类路径冲突 | 引擎里出现 `NoSuchMethodError`、`NoClassDefFoundError`，或依赖树里 `org.apache.orc` 有多个版本 | 排除冲突构件或做 relocate；解决不了则 ORC 支持顺延，不带着风险合入 |
| R-9 ORC 写入器内存 | 分区数很多的表压测时内存明显上涨或抛出内存不足 | 文档建议调小 `write.orc.stripe-size-bytes`；不在此增补里改 fanout 写入逻辑 |
| R-10 历法 | 验证关口第 4 项不通过 | 在 `EventRecordWriter` 写入 ORC 表前拒绝 1582-10-15 之前的时间戳值，报 `ICEBERG_VALUE_OUT_OF_RANGE` 并指出字段；更新 Spec §23.5 |
| R-11 旧 ORC 文件缺字段 ID | 测试或排障读回 Hive 早先写的 ORC 表时字段对不上 | 只影响读回，不影响写入；写入文档，提示配置 `schema.name-mapping.default` |
| 压缩对删除文件不生效 | 验证关口第 2 项不通过 | 写入属性里同时放数据文件与删除文件两个压缩键 |
| 空字符串选项不被引擎接受 | `spec.json` 里"跟随表"选项在界面上无法保存 | 把"跟随表"做成真实的枚举值 `table`，解析时按未指定处理 |

### H. 完成标准

- [ ] `DataFileFormatTest` 覆盖 Spec §23.2 的全部 8 行，全部通过
- [ ] 现有读回类单元测试在 Parquet、ORC 两种格式下都通过
- [ ] `FileTypeEdgeValueRoundTripTest` 与 `OrcCompressionTest` 通过（或 R-10 的拒绝逻辑已实现并有测试）
- [ ] RustFS 上的 ORC 冒烟用例在 CI 上显示为通过（不是跳过）
- [ ] 完整构建通过：单元测试全绿，集成测试无新增失败，shaded jar 不含 `org/testcontainers`
- [ ] `iceberg_commit` 事件带 `fileFormat`；两条新告警有字段断言
- [ ] `spec.json` 两个新选项在引擎界面可选可保存
- [ ] 文档已更新：支持 Parquet 与 ORC、格式决定规则、O-5 带来的行为变化、ORC 的内存与压缩说明、旧 ORC 表读回注意事项
- [ ] `research.md` R-11 记录了五项验证的结论与包体积增量
- [ ] Spec A11、A12 已执行并记录；A13、A14 由测试覆盖

### 实施记录（2026-12-19）

- **关口结论**：五项全部通过，详见 `research.md` R-11。类路径一项比预期简单——ORC 构件原本就在类路径上。
- **与计划的三处出入**：
  1. `DataFileFormat` 放在 `config` 包。计划写的是 `write` 包，但 `write` 已依赖 `table`、`table` 已依赖 `config`，放进 `write` 会造成 `table` 与 `write` 互相依赖。
  2. 测试矩阵改为"整套再跑一遍"。`TestFixtures` 建表时统一采用系统属性指定的格式，surefire 多一个 `orc-test` 执行；没有逐个给二十来处建表加参数。
  3. 多了一条告警 `iceberg_file_format_overridden`：新建表时显式配置盖过了 `tableProperties` 里的格式，计划只写了"启动日志注明"，实现时把它定为结构化事件。
- **实现中纠正的错误**：把"表没有设置 `write.format.default`"误当成"格式不受支持"，会让所有没设该属性的表写不进去；现有单元测试当场暴露，已修正并有专门用例。
- **Spec R-12 已修复**。禁用 S3A 全局缓存并以两个 RustFS 端点连续验证，见 `research.md` R-11。
- **未做**：`spec.json` 两个新选项在真实引擎界面的确认；Spec A11、A12 的引擎内验收；引擎加载耗时对比。
