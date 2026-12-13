# Feature Specification: Iceberg 目标端连接器（格式版本 1 / 2 / 3 写入）

**Feature Branch**: `[001-iceberg-connector]`（当前在 `feature/iceberg-connector-spec` 上工作）

**Created**: 2026-12-11

**Status**: Draft

**Input**: User description: "开发一个新的 Iceberg 连接器，基于 Iceberg 最新版本，先做一个 Spec，支持格式版本 V1、V2、V3 的写入。运行在 Tapdata 引擎里，依赖 iceberg-core 写数据文件和生成元数据，自己只实现提交编排；按 Tapdata 引擎的规范实现。要接 CDC 并按主键 upsert；V1 表把 UPDATE/DELETE 全部转成追加写入，一条事件写一条，并生成带操作类型标记的列；Exactly-Once 跟随 Tapdata 引擎；Catalog 先做 Hadoop（含 S3 等对象存储）和 Hive，设计上兼容其他 Catalog。Iceberg 用 Latest (1.12.0)。"

## 概述

为 Tapdata 新增一个 Iceberg **目标端**连接器。使用 Tapdata 做数据同步、需要把数据落到 Iceberg 湖上的用户，可以在一个同步任务里把源库的存量数据和后续的变更持续写入 Iceberg 表。目标表无论是最老的格式版本 1，还是 2、3，都能写；写入过程不丢数据、不产生重复数据；目标表放在普通文件系统、HDFS 或 S3 这类对象存储上，由 Hive Metastore 或纯目录方式管理，都可以。

本文分两部分：前半部分（第 1 节起）说明用户需要什么、怎么验收；后半部分是"设计契约"附录，记录已核实的事实、抽象接口和源码引用，供实现阶段直接使用。

## User Scenarios & Testing *(mandatory)*

### User Story 1 - 初始同步到任意格式版本的表 (Priority: P1)

用户建一个同步任务，目标是一张 Iceberg 表（可以是别人已经建好的版本 1、2 或 3 的表，也可以让连接器自动建表）。任务启动后，源表的存量数据被完整写入目标表，行数和内容与源表一致。

**Why this priority**: 这是连接器最基本的用途。存量同步跑不通，后面所有能力都没有意义；而且只做这一件事就已经是一个可用的最小产品。

**Independent Test**: 选一张 100 万行的源表，分别同步到版本 1、2、3 的目标表，用任意支持 Iceberg 的查询引擎读回，比对行数、主键和字段值。

**Acceptance Scenarios**:

1. **Given** 目标是已存在的版本 1 表，**When** 任务完成初始同步，**Then** 目标表行数等于源表行数，每行都带"插入"标记，且表的格式版本、分区、属性没有被改动
2. **Given** 目标是已存在的版本 2 表，**When** 任务完成初始同步，**Then** 目标表行数等于源表行数，过程中只新增数据文件，不产生任何删除文件
3. **Given** 目标表不存在且允许自动建表，**When** 任务启动，**Then** 连接器按配置的默认格式版本建表，表上登记了主键，然后正常写入

---

### User Story 2 - 持续同步变更（版本 2 / 3 表，按主键更新） (Priority: P1)

初始同步完成后，任务持续运行。源表上发生的插入、更新、删除，会陆续出现在目标表里。对版本 2 或 3 的目标表，任何时刻目标表里每个主键最多只有一行，值等于源表上这一行的最新状态；源表删掉的行，目标表里也查不到。

**Why this priority**: 持续同步是 Tapdata 的核心场景，而按主键更新正是版本 2 相对版本 1 的主要价值。

**Independent Test**: 源表上依次对同一主键做插入、更新、再更新、删除、再插入，等待同步完成后读目标表，应当只有一行且值等于最后一次插入的内容。

**Acceptance Scenarios**:

1. **Given** 任务处于持续同步阶段，**When** 源表插入一行，**Then** 目标表出现这一行
2. **Given** 目标表已有某主键的一行，**When** 源表更新该行，**Then** 目标表该主键仍只有一行，字段值等于更新后的值
3. **Given** 目标表已有某主键的一行，**When** 源表删除该行，**Then** 目标表查不到该主键
4. **Given** 源表先删除、后重新插入同一主键，**When** 两条变更都已同步，**Then** 目标表只有一行
5. **Given** 同一个主键的多条变更落在同一批写入里，**When** 这一批提交完成，**Then** 目标表只有一行，值等于最后一条变更

---

### User Story 3 - 持续同步变更（版本 1 表，追加写 + 操作标记） (Priority: P1)

目标表是版本 1。版本 1 的表不支持按行删除，所以更新和删除都被转成"再追加一条记录"，一条事件对应一行。为了让下游能还原源表的状态，连接器在表里自动维护一列，标明每一行是插入、更新后的值，还是被删除的行。下游按连接器文档里的查询方式读这张表，得到的结果与源表一致。

**Why this priority**: 用户明确要求同时支持版本 1。很多存量表就是版本 1，不能升级；没有这个能力，这部分表完全写不了变更。

**Independent Test**: 向版本 1 的目标表同步插入、更新、删除各一条，读回应当是三行，标记依次为插入、更新、删除；按文档里的查询语句取"每个主键最新一条且不是删除"的结果，与源表一致。

**Acceptance Scenarios**:

1. **Given** 目标是版本 1 表，**When** 源表更新一行，**Then** 目标表新增一行，内容是更新后的值，标记为"更新"；旧行没有被改动或删除
2. **Given** 目标是版本 1 表，**When** 源表删除一行，**Then** 目标表新增一行，内容是被删前的值，标记为"删除"
3. **Given** 目标是版本 1 表且由连接器建表，**When** 查看表结构，**Then** 表里有一列操作类型标记列
4. **Given** 目标是版本 1 表且原先没有标记列，**When** 任务开始写入，**Then** 连接器自动补上这一列后再写入
5. **Given** 持续同步产生 1000 条不修改主键的变更事件，**When** 全部提交完成，**Then** 目标表新增的行数等于 1000（若更新事件携带更新前镜像且修改了主键值，该条事件拆为"旧主键删除 `D` + 新主键插入 `I`"两行）

---

### User Story 4 - 故障重启后不丢不重 (Priority: P1)

同步任务运行中进程崩溃、断网或被强制停止，重新启动后继续同步。用户最终在目标表看到的数据，与"从未中断过"的结果一致：没有丢行，也没有重复行。

**Why this priority**: 持续同步的任务动辄运行数天，故障是常态。做不到这一点，前三个场景的数据都不可信。

**Independent Test**: 在一批数据提交成功、位点尚未确认的瞬间杀掉进程并重启；在提交进行中拔网再恢复。两种情况恢复后比对目标表与源表。

**Acceptance Scenarios**:

1. **Given** 版本 2 或 3 的目标表，**When** 在"数据已提交、位点未确认"时崩溃并重启，**Then** 目标表没有重复行也没有丢失行
2. **Given** 版本 1 的目标表，**When** 发生同样的崩溃并重启，**Then** 目标表新增的行数与源表事件数一致，没有因重放产生的重复行
3. **Given** 一次提交正在进行中网络中断，**When** 网络恢复并重启任务，**Then** 任务自动恢复，没有重复提交，上一次未成功的提交留下的文件被清理掉
4. **Given** 一次提交的结果无法确定，**When** 连接器发现这种情况，**Then** 任务报"提交结果未知"并停止，不确认位点，也不自行重试

---

### User Story 5 - 连接不同类型的表目录 (Priority: P2)

用户的目标表分别部署在三种环境：本地或 HDFS 上的纯目录方式、S3 或 MinIO 这类对象存储上的纯目录方式、由 Hive Metastore 管理的表。三种环境下连接器都能连通、建表、写入。

**Why this priority**: 这是用户明确要求的首发范围，但它是在前四个场景成立之后的环境适配，所以排在数据正确性之后。

**Independent Test**: 分别配置三种环境的连接，各跑一遍"建表 + 初始同步 + 持续同步"，结果与本地目录环境一致。

**Acceptance Scenarios**:

1. **Given** 目标仓库在对象存储上，**When** 建表并写入，**Then** 读回结果与本地目录一致
2. **Given** 使用 Hive Metastore，**When** 建库、建表、写入、删表，**Then** Metastore 里的库表元数据与操作一致
3. **Given** 配置了一个不支持的目录类型，**When** 用户测试连接，**Then** 得到明确的"不支持的目录类型"提示，任务不能启动

---

### User Story 6 - 管理目标表 (Priority: P2)

用户在同步任务里选择自动建表；任务运行中源端删表或清表时，目标表做同样的操作。

**Why this priority**: 建表是"开箱即用"的必要条件，删表和清表保证目标任务与源端行为一致。

**Independent Test**: 用一张目标端不存在的表启动任务，确认表被建出来；在源端清空一张表，确认目标表数据被清空但表结构、分区、属性都还在。

**Acceptance Scenarios**:

1. **Given** 目标库不存在，**When** 任务需要建表，**Then** 连接器先建库再建表
2. **Given** 目标表已存在，**When** 任务写入，**Then** 连接器不修改该表的结构、分区、属性和格式版本（版本 1 补缺失的操作标记列及启用时的排序辅助列是唯一例外）
3. **Given** 源端清空某表，**When** 操作同步到目标，**Then** 目标表数据被清空，表结构、分区、属性、格式版本保持不变
4. **Given** 源端删除某表，**When** 操作同步到目标，**Then** 目标表及其数据文件被删除
5. **Given** 源端传来加减字段、改字段名这类结构变更，**When** 连接器收到，**Then** 任务明确失败并提示"不支持该结构变更"，不会悄悄忽略，也不会写入半批数据

---

### User Story 7 - 平滑停止与问题排查 (Priority: P3)

用户停止任务时，已经收到的数据被完整提交后才返回。任务运行期间出问题时，用户能从任务日志里看出每张表每次提交的概况和失败原因。

**Why this priority**: 它影响的是运维体验，不影响数据正确性；可以最后做。

**Independent Test**: 在有未提交数据时停止任务，确认停止完成后目标表数据完整；随机抽取一次提交，确认日志里有对应的提交记录。

**Acceptance Scenarios**:

1. **Given** 某表有已写入但未提交的数据，**When** 用户停止任务，**Then** 任务先完成提交再返回，位点没有丢失
2. **Given** 最终提交迟迟不结束，**When** 超过设定的等待上限，**Then** 停止以失败返回并说明原因
3. **Given** 任务运行中，**When** 某次提交失败，**Then** 日志里有一条记录包含表名、提交序号、错误码和原因

### Edge Cases

- **更新事件缺少更新后的镜像，或删除事件缺少必需的镜像**：该批整体失败，不写入任何数据，任务提示"镜像缺失"（版本 1 的删除需要完整删除前镜像以追加整行；版本 2、3 的删除只需删除前镜像中包含全部主键列）。
- **更新事件修改了主键列的值**：若事件携带更新前镜像且主键值发生变化，版本 2、3 先按旧主键删除再按新主键写入；版本 1 拆为"旧主键删除（`D`）+ 新主键插入（`I`）"两行，确保下游按主键合并时不残留旧主键。若源端未提供更新前镜像却修改了主键值，无法删除旧主键（已知限制，写入连接器文档）。
- **一张表找不到主键，或主键列类型不合法（如浮点型、复合嵌套类型）**：任务启动即失败并提示；不会退化成纯追加写。
- **版本 2、3 的分区表做按主键更新，而分区字段的来源列不在主键里**：任务启动即失败并提示，因为改变分区值的更新会在旧分区留下脏行（版本 1 为纯追加写，不受此限制）。
- **版本 1 表的标记列名或排序辅助列名与源表某个字段同名（或两列互相同名）**：任务启动即失败并提示用户修改列名。
- **目标表格式版本高于 3**：拒绝写入并提示不支持。
- **一批数据里同时有初始同步事件和增量事件**：该批失败，不写入。
- **增量数据事件缺少源通道标识（`nodeIds`）或未绑定位点回调，或增量心跳控制事件缺少位点**：该批/该事件失败，不写入。
- **数值超出目标列的取值范围，或时间超出当日 24 小时范围（如 MySQL 负时长/跨天 `TIME`）**：该条事件失败并指出字段，绝不静默写成空值；连接器新建表的时间戳统一为微秒精度（纳秒部分截断，写入连接器文档），已有版本 3 表若列类型已是纳秒时间戳则按纳秒写入。
- **某张表在一段时间内没有新数据**：不为它产生空快照。
- **任务收到心跳等不产生数据的控制事件**：不产生 Iceberg 提交；仅当该源通道（`sourceLane`）在此之前接收的所有表未提交数据都已提交成功后才确认该位点（若当前无任何未提交数据则立即确认），绝不越过未提交数据提前推进位点。
- **运行环境的 Java 版本低于 17**：连接测试与任务启动阶段都给出明确提示，不允许启动任务。
- **目标表初始同步之前已经有数据，且与源表主键冲突**：初始同步只追加，不覆盖已有行（已知限制，写入连接器文档）。

## Requirements *(mandatory)*

### Functional Requirements

**写入能力**

- **FR-001**: 连接器 MUST 作为 Tapdata 的目标端连接器工作，注册表发现（`tableCount`、`discoverSchema`，仅用于已有目标表建模）、写入、建表、删表、清表、建索引（空操作忽略）、字段级 DDL 拦截（显式报错拒绝）、处理控制事件、初始同步收尾这些能力；MUST NOT 注册任何数据读取能力
- **FR-002**: 连接器 MUST 能向格式版本为 1、2、3 的已有目标表写入；MUST NOT 自动升级或降级任何已有表的格式版本
- **FR-003**: 连接器 MUST 支持初始同步（存量数据）和增量同步（插入、更新、删除事件）两个阶段
- **FR-004**: 对格式版本 1 的表，连接器 MUST 把更新、删除事件转成追加记录；主键未变更时每条事件恰好对应一行，主键发生变更且携带更新前镜像时拆为"旧主键删除 + 新主键插入"两行
- **FR-005**: 对格式版本 1 的表，连接器 MUST 自动维护一列操作类型标记，取值为 `"I"`（插入）、`"U"`（更新）、`"D"`（删除）三种；该列为可选列（nullable，兼容已有数据文件），但列本身 MUST NOT 允许关闭
- **FR-006**: 对格式版本 1 的表，连接器 MUST 额外维护一列排序辅助信息，供下游判断同一主键的多条记录孰新孰旧 [NEEDS CLARIFICATION: 上一轮提出的待确认事项 O-1 —— 只有操作类型标记、没有顺序信息时，下游无法判断两条记录哪条更新，删除标记也就无法可靠应用。是否接受连接器额外加这一列（默认列名 `_tapdata_op_ts`，可改名或关闭）？]
- **FR-007**: 对格式版本 2、3 的表，连接器在增量阶段 MUST 按主键更新：插入和更新都写入新行并删除同主键的旧行，删除只删除该主键的行；目标表内每个主键 MUST NOT 因连接器的写入而出现重复
- **FR-008**: 对格式版本 2、3 的表，连接器在初始同步阶段 MUST 只追加数据，不产生删除操作
- **FR-009**: 连接器 MUST 在同一批写入内处理同一主键的多条变更，保证提交后目标表只保留最后一条的结果
- **FR-010**: 连接器 MUST 把源端的数据类型映射到 Iceberg 的对应类型；映射规则 MUST 集中在一处并有逐类型的测试

**提交与可靠性**

- **FR-011**: 连接器 MUST 保证先提交、后确认位点：任何位点（含心跳控制事件位点）MUST NOT 在该源通道此前进入的所有表数据提交成功之前被确认，且连接器配置 MUST 声明 `flush_offset_callback` 能力以接管引擎位点推进
- **FR-012**: 位点确认 MUST 按各源通道事件到达顺序串行进行，跨多表共享同一源通道时必须等待所有相关表对应批次均已提交后才可确认，不并发、不乱序
- **FR-013**: 每次提交 MUST 可被识别：提交记录里带有本任务的标识和单调递增的提交序号（从 1 开始），重启后能据此判断某次提交是否已经生效
- **FR-014**: 提交失败或结果无法确定时，连接器 MUST NOT 确认该批位点，MUST 使任务失败并交给引擎重试；对"结果无法确定"的情况 MUST NOT 自行重试
- **FR-015**: 写入中断、提交明确失败或任务重启后，连接器 MUST 按状态中记录的待提交文件清单清理本任务未成功提交留下的文件（无需全表遍历对象存储），且 MUST NOT 删除已生效快照引用的文件或不属于本任务的文件
- **FR-016**: 对格式版本 1 的表，由于 Tapdata 引擎透传的源位点在不同源连接器间异构且无统一全序（O-2 已验证），连接器承诺**至少一次（At-Least-Once）**语义（绝不丢数据）：仅对精确相等的已提交位点或严格可比较的纯整数标量位点执行重放过滤；对 MySQL/PostgreSQL/MongoDB 等不透明源位点，连接器 MUST 记录结构化告警（`iceberg_replay_filter_bypassed`）并放行，避免误判导致静默丢数据；下游按文档中的 `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY _tapdata_op_ts DESC)` 查询合并后仍与源表一致（版本 2、3 仍保持完整 Exactly-Once）
- **FR-017**: 任务停止时，连接器 MUST 先提交所有已接收的数据再返回；停止 MUST 有等待上限，超时以失败返回
- **FR-018**: 一旦某批数据开始写入后发生任何错误，该任务后续的写入 MUST 直接以同一原因失败，MUST NOT 带着半批数据继续写入

**目录与表管理**

- **FR-019**: 连接器 MUST 支持纯目录方式（含对象存储）和 Hive Metastore 两种目录；目录实现 MUST 以可替换的方式组织，新增一种目录不得改动写入与提交逻辑
- **FR-020**: 连接器 MUST 能自动建库、建表；新表的格式版本、主键、分区、表属性 MUST 可配置
- **FR-021**: 连接器新建表时 MUST 自动限制元数据历史文件的数量，避免持续写入时元数据文件无限累积
- **FR-022**: 对已有的目标表，连接器 MUST NOT 修改其结构、分区、属性、格式版本；唯一例外是为版本 1 的表补缺失的操作类型标记列（及启用时的排序辅助列）
- **FR-023**: 删表 MUST 同时删除表的数据；清表 MUST 保留表结构、分区、属性、格式版本
- **FR-024**: 连接器收到不支持的表结构变更（加列、删列、改列名、改列属性）时 MUST 使任务进入粘性失败并给出带错误码的明确提示，MUST NOT 静默忽略

**约束与提示**

- **FR-025**: 下列情况连接器 MUST 在连接测试或任务启动/建表预检时（而不是写入数据之后）失败并给出带错误码的提示：目录类型不支持、数值或枚举配置非法、找不到主键或主键类型不合法（如浮点型/复杂类型）、版本 2/3 分区表的分区字段来源列不在主键内、版本 1 标记列或排序辅助列与源字段同名、目标表格式版本高于 3、连接器状态损坏、运行环境 Java 版本低于 17
- **FR-026**: 连接器 MUST 输出结构化日志，至少包含每次提交（表、格式版本、提交序号、文件数、记录数、耗时、触发原因）、每次提交失败（表、序号、错误码、脱敏后的原因）和每次启动恢复（表、起始序号、清理的文件数）；日志与异常消息 MUST NOT 泄露对象存储密钥等凭据

### Key Entities

- **同步任务**：用户创建的一条同步配置。一个任务有一个稳定的任务标识，重启后不变
- **目标表**：Iceberg 里的一张表，由库名和表名确定。关键属性：格式版本、结构、主键、分区方式、表属性
- **提交序号**：每张目标表各自递增的整数，每次成功的提交对应一个
- **微批**：若干条事件累积成的一次提交单元。由条数上限、时间间隔或任务停止触发
- **位点**：源端事件在同步进度中的位置，由引擎提供；连接器在数据提交成功后把它交还给引擎
- **操作事件**：一条待写入的记录，类型为插入、更新或删除，附带所需的行数据（更新后的值或被删前的值）
- **写入方式**：针对"某种格式版本 + 某个同步阶段"的处理策略。共三种：版本 1 追加写并打标记、版本 2/3 初始同步纯追加、版本 2/3 增量按主键更新
- **提交单元**：一张表的一次待提交内容：序号、本批写出的文件、本批对应的位点列表
- **连接器状态**：连接器保存在引擎里、重启后仍可读取的信息：任务标识、各表下一个提交序号、各表待提交文件清单、各同步进度分片的已提交位点

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 100 万行的初始同步到三种格式版本的目标表，读回行数与源表一致，主键无重复
- **SC-002**: 对版本 2、3 的表同步任意混合的插入、更新、删除事件后，目标表每个主键恰好 0 行或 1 行，取值等于最后一条事件的结果；用两种不同的查询引擎读回结果一致
- **SC-003**: 对版本 1 的表，主键未变更时目标表新增行数恒等于事件数（携带更新前镜像的主键变更事件拆为 `D` + `I` 两行）；按连接器文档的查询方式读回，结果与源表一致
- **SC-004**: 在"已提交未确认位点"和"提交中断网"两种故障点各强制中断 10 次并重启，三种格式版本的目标表均无丢失、无重复
- **SC-005**: 本地目录、HDFS、对象存储、Hive Metastore 四种环境下，同一份同步任务的读回结果一致
- **SC-006**: 从任务停止指令发出到返回，95% 的情况下不超过设定的等待上限（默认 180 秒），返回时已接收数据全部可见
- **SC-007**: 每一次提交、提交失败、启动恢复都能在日志中按表名和提交序号检索到对应记录，覆盖率 100%
- **SC-008**: 所有 FR-025 列出的配置错误都在任务启动阶段被拦截，没有一个是在写入数据之后才暴露

## Assumptions

- Iceberg 采用 1.12.0 版本；其运行要求 Java 17，因此引擎需要运行在 JDK 17 及以上。仓库里已有三个连接器模块采用 Java 17，做法一致
- 首发只支持 Parquet 一种数据文件格式，不做 ORC、Avro
- 新建表的默认格式版本取 2（可配置为 1 或 3）；取 2 的理由是下游查询引擎对版本 3 的支持还不普遍
- 微批默认参数取 5000 条或 10 秒，以先到者为准；待真实吞吐压测后调整
- 引擎提供的位点确认只有一个入口，没有单独的"检查点"通知，因此提交时机由连接器的微批策略决定
- 对象存储的访问凭据沿用引擎现有的文件存储配置方式
- 版本 3 的表在首发里与版本 2 采用相同的写入方式；版本 3 特有的列默认值、行血缘等能力首发不启用
- 已核实的环境与源码事实、抽象接口设计、源码引用路径见文末"设计契约"附录

## 待确认事项

| # | 事项 | 当前取定 | 状态 |
| --- | --- | --- | --- |
| O-1 | 版本 1 表是否额外加排序辅助列 | 默认开启 | 见 FR-006 |
| O-2 | 版本 1 重放过滤前提验证与降级决策 | 已验证不普遍成立；V1 增量降级为"至少一次"（精确相等与纯整数标量位点过滤，不透明位点告警放行），V2/V3 保持 Exactly-Once | 已关闭（用户确认，见 FR-016 & research.md R-6） |
| O-3 | 新建表的默认格式版本 | 2 | 已按假设处理 |
| O-4 | 微批默认参数 | 5000 条 / 10 秒 | 已按假设处理，待压测

## 范围之外

- Iceberg 源端（读表、读增量）
- 基于 Flink 的运行形态
- 版本 1 表的"重写文件"式更新
- 由源端结构变更驱动的目标表字段级同步（加列、改宽类型、改名）与分区演进
- 表维护：快照过期、小文件合并、孤儿文件清理、删除方式转换
- 纯目录和 Hive Metastore 以外的目录实现（Glue、REST、Nessie、JDBC）
- 分支与标签写入、行血缘

---

# 设计契约（附录）

> 以下为实现阶段的依据：已核实的事实、抽象接口、各格式版本的写入方式、提交编排，以及带行号的源码引用。
> 附录内的章节号（§2 起）沿用编号，便于交叉引用。Iceberg 行号均取自源码标签 `apache-iceberg-1.12.0`。

### 2. 已核实的事实（设计依据）

以下事实均已对照环境或源码确认，是后续条款的前提。

| # | 事实 | 依据 |
| --- | --- | --- |
| F1 | `iceberg-core:1.12.0` 的 class 文件主版本号是 61，即 **要求 Java 17** | 下载 jar 后读取 class 头 `cafe babe 0000 003d` |
| F2 | 引擎 API `tapdata-pdk-api:2.0.11-SNAPSHOT` 的 class 也是 Java 17；仓库里 `kafka-enhanced-connector`、`kafka-avro-connector`、`postgres-connector` 已用 `<java.version>17</java.version>` | `javap` / 各模块 `pom.xml` |
| F3 | 引擎**没有**"checkpoint 回调"接口。目标端的位点确认只有一个入口：`TapConnectionContext.getFlushOffsetCallback()`，类型 `Consumer<Object>`，载荷为 `TapCallbackOffset` | `javap` PDK API；`PaimonService` 的用法 |
| F4 | 引擎给连接器的持久化只有 `TapConnectorContext.getStateMap()` / `getGlobalStateMap()`（`KVMap<Object>`），没有事务性"状态 + 位点"原子提交原语 | `javap`；`PaimonCommitStateStore` 类注释 |
| F5 | Iceberg 的 UPSERT（equality delete）只支持 format version ≥ 2；分区表做 UPSERT 时，分区字段的来源列必须包含在 equality fields 中 | Iceberg 1.12.0 `flink-writes.md` |
| F6 | Flink committer 的恢复模型：每个 checkpoint 的文件清单存入状态；快照摘要里记录 `flink.job-id`、`flink.operator-id`、`flink.max-committed-checkpoint-id`；恢复时从表快照里找出上次提交的最大 checkpointId，只提交比它大的 | Iceberg 1.12.0 `flink/v1.20/.../sink/IcebergFilesCommitter.java` |
| F7 | Flink committer 提交带 delete 文件的批次时，**每个 checkpoint 单独一次 `RowDelta`**，不合并多个 checkpoint；原因是一个批次的 equality delete 必须能作用于前一批次的数据 | 同上 `commitDeltaTxn` |
| F8 | Iceberg 属性默认值：`write.format.default=parquet`、`write.target-file-size-bytes=512MB`、`write.upsert.enabled=false`、`write.distribution-mode=none`、`write.object-storage.enabled=false`、`write.metadata.delete-after-commit.enabled=false` | Iceberg 1.12.0 `TableProperties.java` |
| F9 | Paimon 连接器的现成做法：微批（按条数/时间间隔触发）→ 写文件 → 提交 → 成功后才按序调用位点回调；控制事件与 CDC 数据不在同一个批次混提 | `PaimonService`、`PaimonMicroBatchCoordinator` |

#### 2.1 与最初设想的两处差异

1. **"跟随引擎 checkpoint"在引擎里的实际形态。** 引擎不会在 checkpoint 时通知连接器。能做到的是 F9 的顺序：一批数据先在 Iceberg 里提交成功，连接器再调用位点回调，引擎才持久化并推进位点。因此 Spec 里的"Exactly-Once"定义为：**Iceberg 提交成功之前，任何位点都不能被确认；位点确认之后，重启恢复不得丢失数据**。提交触发点由连接器自己的微批策略决定（§9.2）。
2. **Java 17。** 本模块必须以 Java 17 编译，且只能部署在 JDK 17 及以上的引擎上；`connectors/pom.xml` 的默认 `java.version` 是 8，本模块要在自己的 `pom.xml` 里覆盖。

### 3. 术语

| 术语 | 含义 |
| --- | --- |
| 物理表 | Catalog 里的一个 `TableIdentifier`（namespace + table） |
| 提交者 ID（commit user） | 每个同步任务随机生成、写入 `stateMap` 后不再变化的字符串，等价于 Flink 的 `flink.job-id` |
| 提交序号（commit seq） | 每张物理表单调递增的整数，每次成功的 Iceberg 提交对应一个，等价于 Flink 的 checkpointId |
| 批次（batch） | 一次 `writeRecord` 调用传入的一批同表、同阶段（初始同步或 CDC）的事件 |
| 微批（micro-batch） | 若干批次累积后触发的一次提交单元 |
| 位点保留（reservation） | 微批中每条事件携带的 `TapCallbackOffset`，提交成功后按原顺序逐个回调 |
| 标记列 | V1 表里由连接器自动加上的、记录操作类型的列 |

### 4. 架构

```mermaid
flowchart LR
    E[Tapdata 引擎] -->|writeRecord / createTable / ...| C[IcebergConnector]
    C --> S[IcebergService\n按物理表加锁、批次校验]
    S --> R[TableResolver\n加载表、判定格式版本、建表与加列]
    R --> CP[CatalogProvider\nHadoop / Hive / 预留]
    S --> M[RowMapper\nTapRecordEvent → GenericRecord]
    S --> W[WriteStrategy\n按格式版本与阶段选择：追加写 / equality delete]
    W --> CORE[iceberg-core\nFileAppender / EqualityDeleteWriter]
    W -->|文件清单| CC[CommitCoordinator]
    CC -->|newAppend / newRowDelta + 摘要属性| CORE
    CC -->|成功| OC[位点回调 flushOffsetCallback]
    CC <--> ST[CommitStateStore\nstateMap]
```

| 组件 | 职责 | 对应的 Flink 参考实现 |
| --- | --- | --- |
| `IcebergConnector` | 注册能力、连接测试、建表/删表/清表、生命周期 | `FlinkIcebergSink` 的入口配置部分 |
| `IcebergService` | 每表一把锁；批次准入校验；微批决策；提交与位点回调的编排 | `IcebergStreamWriter` + `notifyCheckpointComplete` 的调用方 |
| `CatalogProvider` | 把连接配置变成 `org.apache.iceberg.catalog.Catalog`；枚举、建库、建表、删表 | 无（Flink 用 `CatalogLoader`） |
| `TableResolver` | 加载表并缓存；读取 format version；建表；V1 加标记列 | `FlinkSink.Builder#tableLoader` |
| `RowMapper` | Tap 类型 → Iceberg 类型；事件 → `GenericRecord` | `RowDataWriter` 前的转换 |
| `WriteStrategy` 及实现 | 一个物理表在任一时刻有一个；按分区开文件；按格式版本与阶段决定只写 data 文件还是同时写 equality delete 文件（§4.6） | `BaseDeltaTaskWriter`、`BaseTaskWriter`、`UnpartitionedWriter` |
| `CommitCoordinator` / `CommitPlanner` / `TableCommitter` | 把一批写完的文件组织成一次原子提交；写入快照摘要属性；异常到提交状态的映射；启动恢复（§4.7） | `IcebergFilesCommitter`、`SinkUtil` |
| `CommitStateStore` | 提交者 ID、各表下一个提交序号、各源 lane 已提交位点的读写与校验（§4.8） | `PaimonCommitStateStore` 的同构设计 |

**移植范围**：只移植 `IcebergFilesCommitter` 的**提交编排思想**（F6、F7 及 §9），不复制其 Flink 状态后端、算子生命周期相关代码。写入文件部分直接使用 `iceberg-core` 的公开 API。

#### 4.1 依赖的 Iceberg 模块与可用类

1.12.0 里与本设计相关的类分在三个模块，可见性不同，决定了哪些能直接用、哪些要移植：

| 类 | 模块 | 可见性（已用 `javap` 与 1.12.0 源码核对） | 本设计的用法 |
| --- | --- | --- | --- |
| `org.apache.iceberg.Table`、`AppendFiles`、`RowDelta`、`DeleteFiles`、`SnapshotUpdate`、`PartitionSpec`、`Schema`、`catalog.Catalog`、`catalog.SupportsNamespaces`、`data.Record` | `iceberg-api` | public | 直接使用 |
| `io.TaskWriter<T>`、`io.WriteResult`、`io.BaseTaskWriter<T>`、`io.UnpartitionedWriter<T>`、`io.PartitionedFanoutWriter<T>`、`io.OutputFileFactory`、`io.FileWriterFactory<T>`、`data.GenericRecord`、`TableUtil`、`SnapshotProducer`、`CachingCatalog`、`hadoop.HadoopCatalog` | `iceberg-core` | public（注意：`CachingCatalog` **未实现** `SupportsNamespaces` 和 `Closeable`） | 直接使用；`CachingCatalog` 须与原始 Catalog 一并封装在 `CatalogHandle` 中 |
| `BaseTaskWriter.BaseEqualityDeltaWriter` | `iceberg-core` | **protected 内部类**，只能通过 `BaseTaskWriter` 的子类使用 | 在连接器的 delta 写入器里继承 |
| `data.GenericFileWriterFactory`（`FileWriterFactory<Record>` 实现）及其 `public Builder(Table)`、`data.InternalRecordWrapper` | `iceberg-data` | public（注意：`GenericFileWriterFactory.builderFor(Table)` 是 **package-private**，须用 `new GenericFileWriterFactory.Builder(table)`） | 直接使用；`InternalRecordWrapper` 用于把 `Record` 包装成内部表示的 `StructLike` |
| `flink.sink.BaseDeltaTaskWriter`、`UnpartitionedDeltaWriter`、`PartitionedDeltaWriter`、`RowDataTaskWriterFactory`、`IcebergFilesCommitter` | `iceberg-flink` | package-private 或 Flink 算子 | **不引入依赖**，按源码移植其逻辑 |

`RowDataTaskWriterFactory` 是泛型的 `TaskWriter<RowData>` 工厂，`FileWriterFactory<RowData>` 是构造参数。把行类型从 `RowData` 换成 `org.apache.iceberg.data.Record`（运行期实例为 `GenericRecord`）、`RowDataWrapper` 换成 `InternalRecordWrapper`、文件写入器工厂换成 `GenericFileWriterFactory`（实现 `FileWriterFactory<Record>`），其余结构原样成立，这就是 §4.6 两个写入策略的实现依据。

#### 4.2 包结构与分层

```text
io.tapdata.connector.iceberg
├─ IcebergConnector              引擎入口，只做能力注册与参数转交
├─ config/       IcebergConfig, IcebergWriteOptions, TableSettings
├─ catalog/      CatalogProvider, CatalogProviderFactory, CatalogConfig,
│                CatalogHandle, HadoopCatalogProvider, HiveCatalogProvider
├─ table/        TableResolver, TableHandle
├─ schema/       TapTypeMapper, TapSchemaMapper, OperationMarkerColumn
├─ record/       RowMapper（TapRecordEvent → Record / GenericRecord）
├─ write/        WriteStrategy, WriteStrategyFactory, WriteEnvelope, Op,
│                AppendOnlyStrategy, EqualityDeltaStrategy,
│                RecordAppendTaskWriter, RecordDeltaTaskWriter
├─ commit/       CommitCoordinator, CommitPlanner, TableCommitter,
│                CommitUnit, CommitOutcome, CommitStatus,
│                CommitStateStore, MicroBatchCoordinator, OffsetReplayFilter
├─ service/      IcebergService（编排），StopController
└─ exception/    IcebergErrorCode, IcebergConnectorException
```

依赖方向只允许自上而下：`service → commit / write / table / schema / record / catalog / config → exception`。`write` 与 `commit` 之间只通过 `WriteResult` 和 `CommitUnit` 两个数据对象耦合；`commit` 不知道行类型，`write` 不知道位点。

#### 4.3 Catalog 层

```java
/** 封装 CachingCatalog 与底层原始 Catalog（提供 SupportsNamespaces 与 Closeable）。 */
public interface CatalogHandle extends Closeable {
    /** 经 CachingCatalog.wrap 包装的表目录视图，用于 loadTable / buildTable / dropTable。 */
    Catalog catalog();

    /** 底层原始 Catalog 的命名空间视图（CachingCatalog 本身未实现 SupportsNamespaces）。 */
    SupportsNamespaces namespaces();

    /** 关闭底层原始 Catalog（释放 Hive Metastore 客户端 / FileSystem 等资源）。 */
    @Override
    void close() throws IOException;
}

public interface CatalogProvider {
    /** "hadoop" 或 "hive"，对应连接配置 catalogType。 */
    String type();

    /** 每次调用返回新的 CatalogHandle；实现负责文件系统初始化与凭据装配。 */
    CatalogHandle create(CatalogConfig config);

    /** 连接测试：加载 Catalog 并列出根 namespace，失败抛出带错误码的异常。 */
    void testConnection(CatalogConfig config);
}

public final class CatalogProviderFactory {
    public static CatalogProvider create(String catalogType);   // 未知类型 → ICEBERG_CATALOG_TYPE_UNSUPPORTED
}
```

约定：

- 连接器内部只面向 `CatalogHandle`（底层即 `org.apache.iceberg.catalog.Catalog` 与 `SupportsNamespaces`）编程；Hive 的锁与重试封装在 `HiveCatalogProvider` 内部，不外露。
- `CatalogHandle.catalog()` 用 `CachingCatalog.wrap(rawCatalog)` 包装以缓存表元数据，减少对 Metastore 的请求；由于 Iceberg 1.12.0 的 `CachingCatalog` 既未实现 `SupportsNamespaces` 也未实现 `Closeable`，命名空间操作与资源关闭均委托给底层 `rawCatalog`。缓存实例只在 `TableResolver` 内部持有，提交前必须 `table.refresh()`。
- 所有 `CatalogHandle` 资源（Hive Metastore 客户端等）在 `onStop` 里由 `CatalogHandle.close()` 释放。

| 实现 | 对应 Iceberg 类 | 提交的原子性来源 |
| --- | --- | --- |
| `HadoopCatalogProvider` | `org.apache.iceberg.hadoop.HadoopCatalog`（`iceberg-core` 自带） | `HadoopTableOperations.commit`：写新的 `metadata.json` 后 rename `version-hint.text`（对象存储上仅支持单写者，见 §10.2） |
| `HiveCatalogProvider` | `org.apache.iceberg.hive.HiveCatalog`（`iceberg-hive-metastore`） | `HiveTableOperations.commit`：Hive 锁 + AlterTable 替换 metadata_location |

#### 4.4 表与 schema 层

```java
public final class TableHandle {
    TableIdentifier id();
    Table table();              // 已 refresh 的当前表对象
    int formatVersion();        // TableUtil.formatVersion(table)
    Schema schema();
    PartitionSpec spec();
    Set<String> identifierFields();     // schema.identifierFieldNames()
}

public interface TableResolver {
    TableHandle load(TableIdentifier id);                      // 不存在 → ICEBERG_TABLE_NOT_FOUND
    TableHandle create(TableIdentifier id, TableSettings s);   // 见 §11.1
    void drop(TableIdentifier id, boolean purge);
    void ensureOperationMarker(TableHandle table);              // 仅 V1，见 §8（同时补缺失的标记列与启用时的排序辅助列）
}
```

| 职责 | 用到的 Iceberg API |
| --- | --- |
| 判定格式版本 | `TableUtil.formatVersion(Table)` |
| 建表 | `catalogHandle.namespaces().createNamespace(...)`（如不存在）+ `catalogHandle.catalog().buildTable(id, schema).withPartitionSpec(spec).withProperties(map).withLocation(loc).create()` |
| V1 补系统列 | 在单次 `table.updateSchema()` 中对缺失的 `_tapdata_op`（`Types.StringType.get()`）与启用时缺失的 `_tapdata_op_ts`（`Types.LongType.get()`）调用 `addColumn(...)` 并 `commit()` |
| 表属性读取 | `table.properties()`，取默认值用 `PropertyUtil.propertyAs*` |

`TapTypeMapper`（Tap 类型 → Iceberg `Type`）与 `TapSchemaMapper`（`TapTable` → `Schema`，维护列 ID 与 `identifier-field-ids`）是纯函数，不持有状态。建表时 `TapSchemaMapper` 必须将主键列标为 `required`（满足 Iceberg `Schema.validateIdentifierField` 约束），非主键列标为 `optional`，且拒绝浮点型或复合嵌套类型作为主键（`ICEBERG_PRIMARY_KEY_INVALID`）。

#### 4.5 行映射

```java
public interface RowMapper {
    /** 按表当前的写 schema 生成一行；镜像缺失抛 ICEBERG_IMAGE_MISSING，越界抛 ICEBERG_VALUE_OUT_OF_RANGE。 */
    Record toRecord(TapTable source, TableHandle target, Map<String, Object> image);

    /** 只含主键列的行（按 deleteSchema），作为 equality delete 的键；主键列缺失或为 null 抛 ICEBERG_IMAGE_MISSING / ICEBERG_PRIMARY_KEY_INVALID。 */
    Record toKeyRecord(TableHandle target, Schema deleteSchema, Map<String, Object> image);
}
```

运行期行实例为 `GenericRecord`（实现了 `Record`），可直接交给 `GenericFileWriterFactory`（`FileWriterFactory<Record>`）生成的 Parquet 写入器。**重要**：`GenericRecord` 内部存放 `LocalDate`、`LocalTime`、`LocalDateTime`、`OffsetDateTime`、`byte[]` 等 Java 类型，而 `PartitionKey.partition(StructLike)` 与 `BaseEqualityDeltaWriter` 的 `StructLikeMap` 要求 Iceberg 内部表示（如 `int` 天数、`long` 微秒/纳秒、`ByteBuffer`），因此传给 `PartitionKey` 或 `asStructLike` / `asStructLikeKey` 前**必须**用 `org.apache.iceberg.data.InternalRecordWrapper` 包装，否则日期/时间/定长字节列会在运行时抛 `ClassCastException`。

#### 4.6 写入方式：`WriteStrategy`

写入方式由**格式版本**和**同步阶段**共同决定，每种组合对应一个策略对象。

```java
public enum Op { INSERT, UPDATE, DELETE }

/** 交给策略的一条待写记录。位点等信息不进入本层。 */
public final class WriteEnvelope {
    Op op;
    Record row;               // INSERT/UPDATE 与 V1 DELETE 必填；V2/V3 DELETE 可为 null（此时 key 必填）
    Record key;               // 主键投影（deleteSchema）；V2/V3 增量阶段必填，纯追加模式可为 null
}

public interface WriteStrategy extends Closeable {
    void write(WriteEnvelope e) throws IOException;

    /** 关闭所有打开的文件并返回本批写出的文件清单。调用后策略对象不可再用。 */
    WriteResult complete() throws IOException;

    /** 丢弃本批所有未完成与已写出的文件，用于提交前失败。 */
    void abort() throws IOException;

    /** 已写入尚未 complete 的记录数，供微批计数。 */
    long pendingRecords();
}

public final class WriteStrategyFactory {
    public static WriteStrategy create(TableHandle table, SyncStage stage, long commitSeq, TableSettings settings) {
        if (table.formatVersion() == 1 || stage == SyncStage.INITIAL_SYNC) {
            return new AppendOnlyStrategy(table, stage, commitSeq, settings);   // §4.6.1
        }
        return new EqualityDeltaStrategy(table, commitSeq, settings);           // §4.6.2
    }
}
```

| 格式版本 | 阶段 | 策略 | 底层写入器 |
| --- | --- | --- | --- |
| V1 | 任意 | `AppendOnlyStrategy`（带标记列及启用时的排序辅助列） | `RecordAppendTaskWriter` |
| V2 / V3 | 初始同步 | `AppendOnlyStrategy`（不带标记列） | `RecordAppendTaskWriter` |
| V2 / V3 | CDC | `EqualityDeltaStrategy` | `RecordDeltaTaskWriter` |

#### 4.6.1 `AppendOnlyStrategy` → `RecordAppendTaskWriter`

只写 data 文件，所有 `Op` 都当作追加一行（修改主键且携带 `before` 镜像的更新由上层 `IcebergService` 拆为 `DELETE(before)` + `INSERT(after)` 两个 `WriteEnvelope`）：

| `Op` | 行为 |
| --- | --- |
| `INSERT` | 写 `row`；V1 时标记列 = `I`，排序辅助列（若开启）写入 `(commitSeq << 24) \| (rowIndex & 0xFFFFFFL)` |
| `UPDATE` | 写 `row`；V1 时标记列 = `U`，排序辅助列同上 |
| `DELETE` | 写 `row`（完整 before 镜像）；V1 时标记列 = `D`，排序辅助列同上 |

`RecordAppendTaskWriter` 是对 `iceberg-core` 两个公开写入器的薄封装，泛型参数为 `org.apache.iceberg.data.Record`（匹配 `FileWriterFactory<Record>`），结构与 `RowDataTaskWriterFactory.create()` 的纯追加分支一致：

- 无分区表 → `new UnpartitionedWriter<Record>(spec, format, fileWriterFactory, outputFileFactory, io, targetFileSize)`
- 分区表 → 继承 `PartitionedFanoutWriter<Record>`，实现 `PartitionKey partition(Record row)` 时**必须**先经 `InternalRecordWrapper` 包装后再调 `partitionKey.partition(wrapper.wrap(row))`

`fileWriterFactory` 使用公开构造器 `new GenericFileWriterFactory.Builder(table).dataFileFormat(format).dataSchema(schema).writerProperties(map).build()`（注意：`GenericFileWriterFactory.builderFor(table)` 为 package-private，不可在包外调用），不设置 equality 相关参数。`outputFileFactory` 通过 `OutputFileFactory.builderFor(table, 0, commitSeq).operationId(commitUser).format(format).build()` 构造。

#### 4.6.2 `EqualityDeltaStrategy` → `RecordDeltaTaskWriter`

写 data 文件 + equality delete 文件。行为逐条对应 `BaseDeltaTaskWriter.write()` 在 **upsert 模式**下的分支（修改主键且携带 `before` 镜像的更新由上层拆为 `DELETE(oldKey)` + `INSERT(newRow, newKey)`）：

| `Op` | 调用 | 语义 |
| --- | --- | --- |
| `INSERT` | `deleteKey(key)` 然后 `write(row)` | 删除更早批次里同主键的行，再写入新行 |
| `UPDATE` | `deleteKey(key)` 然后 `write(row)` | 同上 |
| `DELETE` | `deleteKey(key)` | 只写主键的删除（不需要非主键列） |

三个要点，都来自 Iceberg 源码：

1. **INSERT 也要先 `deleteKey`。** 这是 Flink 的 upsert 模式语义（`FlinkSink.Builder#upsert` 的注释：所有 INSERT/UPDATE_AFTER 都被当作 UPSERT）。否则"删除后又插入同一主键"会留下两行。
2. **删除文件只写主键列。** upsert 模式下 equality delete 的行 schema 是 `TypeUtil.select(schema, equalityFieldIds)`，因为新行的非主键列可能与旧行不同，删除键必须只依赖主键（`RowDataTaskWriterFactory` 第 134–149 行的注释）。`GenericFileWriterFactory` 须同时设置 `equalityFieldIds(...)` 与 `equalityDeleteRowSchema(deleteSchema)`。
3. **同一提交内的同主键去重由 `BaseEqualityDeltaWriter` 完成。** 它维护 `insertedRowMap`，再次写入同键时，对先前写入的那一行发出位置删除（`BaseTaskWriter` 第 228–243 行）。所以连接器**不做**批内去重；这是对上一版 Spec §7.2 的更正。

`RecordDeltaTaskWriter` 的结构移植自 Flink 的 `BaseDeltaTaskWriter` + `UnpartitionedDeltaWriter` / `PartitionedDeltaWriter`，行类型换成 `org.apache.iceberg.data.Record`：

- 继承 `BaseTaskWriter<Record>`，构造时按格式版本传 `useDv = (formatVersion >= 3)`（Iceberg 1.12.0 `MergingSnapshotProducer` 禁止 V3 表写入 V2 格式的 Parquet 位置删除文件，因此 V3 表的同提交内去重位置删除通过 `dvFileWriter()` 写 Puffin DV，跨提交 upsert 仍统一写 equality delete；`close()` 时须调用 `super.close()` 以刷出 DV 文件）。
- 持有两个 `InternalRecordWrapper`：`rowWrapper = new InternalRecordWrapper(schema.asStruct())` 与 `keyWrapper = new InternalRecordWrapper(deleteSchema.asStruct())`。
- 内部定义 `RecordDeltaWriter extends BaseEqualityDeltaWriter`：`asStructLike(Record data)` 返回 `rowWrapper.wrap(data)`，`asStructLikeKey(Record key)` 返回 `keyWrapper.wrap(key)`。
- 无分区表：单个 `RecordDeltaWriter`，分区参数传 `null`。
- 分区表：`Map<PartitionKey, RecordDeltaWriter>`，使用 `new PartitionKey(spec, deleteSchema)` 并通过 `keyWrapper.wrap(key)` 计算分区键路由（因 §7.3 保证所有分区源列均属于主键列，按 `deleteSchema` 路由可统一覆盖 `INSERT`/`UPDATE` 以及仅含主键列的 `DELETE`）。

#### 4.7 提交层

```java
/** 一次待提交的单元：一张表、一个序号、一批文件、对应表提交世代与排障位点文本。 */
public final class CommitUnit {
    TableHandle table;
    long seq;
    WriteResult files;                   // dataFiles() / deleteFiles()
    CommitTarget commitTarget;           // 对应 MicroBatchCoordinator.captureCommitTarget(tableKey)
    String lastOffsetText;               // 可选，写入 tapdata.source-offset 供排障
    CommitTrigger trigger;               // SIZE / TIME / FINAL / DDL
}

public enum CommitStatus { COMMITTED, FAILED, OUTCOME_UNKNOWN }

public final class CommitOutcome {
    CommitStatus status;
    long snapshotId;                     // 仅 COMMITTED
    Throwable cause;                     // 仅 FAILED / OUTCOME_UNKNOWN
}

public interface CommitPlanner {
    /**
     * 把文件清单组织成一次 Iceberg 表操作，并设置快照摘要属性。
     * 不执行提交。
     */
    SnapshotUpdate<?> plan(TableHandle table, CommitUnit unit);
}

public interface TableCommitter {
    CommitOutcome commit(TableHandle table, CommitUnit unit);

    /** 启动时恢复该表的起始提交序号，见 §9.4 R2。 */
    long recover(TableHandle table, long seqFromState);

    /** 根据状态中登记的 pending 文件清单清理未生效批次的残留文件，见 §9.4 R3。 */
    int cleanupPending(TableHandle table, long startingSeq, PendingCommitFiles pending);
}
```

`CommitPlanner` 的实现是 `IcebergFilesCommitter.commitDeltaTxn()` 的直译，只去掉 `scanManifestsWith(workerPool)`（单进程，不需要线程池）：

| 条件 | 返回的操作 | Iceberg API |
| --- | --- | --- |
| `files.deleteFiles()` 为空 | `table.newAppend()`，对每个 `DataFile` 调 `appendFile` | `Table.newAppend()`、`AppendFiles.appendFile(DataFile)` |
| 存在 delete 文件 | `table.newRowDelta()`，对每个 `DataFile` 调 `addRows`，对每个 `DeleteFile` 调 `addDeletes` | `Table.newRowDelta()`、`RowDelta.addRows`、`RowDelta.addDeletes` |

两种情况下都**不调用** `validateFromSnapshot`、`validateNoConflictingDataFiles`、`validateDeletedFiles`。理由与 Flink committer 的注释一致：equality delete 作用于所有更早序号的数据，重试只会把删除推后，不影响正确性；随提交一起写入的位置删除只作用于同一次提交新增的数据文件，不存在被并发移除的可能。

摘要属性通过 `SnapshotUpdate.set(key, value)` 写入，自定义属性若与 Iceberg 内部属性重名会被内部属性覆盖，所以连接器的属性统一加 `tapdata.` 前缀。

`TableCommitter.commit()` 的调用链是 `plan(...)` → `operation.commit()`（受 `commitTimeoutMs` 限时控制），并按抛出的异常映射状态：

| 异常 | `CommitStatus` | 连接器错误码 |
| --- | --- | --- |
| `org.apache.iceberg.exceptions.CommitStateUnknownException` | `OUTCOME_UNKNOWN` | `ICEBERG_COMMIT_OUTCOME_UNKNOWN` |
| `CommitFailedException`、`ValidationException`、`AlreadyExistsException`、`NoSuchTableException` | `FAILED` | `ICEBERG_COMMIT_FAILED` |
| `IOException` / `RuntimeIOException`（写 manifest 或上传失败） | `FAILED` | `ICEBERG_COMMIT_FAILED` |
| 连接器自己的等待超时（超过 `commitTimeoutMs`） | `OUTCOME_UNKNOWN` | `ICEBERG_COMMIT_OUTCOME_UNKNOWN` |

乐观并发重试由 `SnapshotProducer.commit()` 内部的 `Tasks` 完成，只对 `CommitFailedException` 重试，次数与等待由表属性 `commit.retry.num-retries`（默认 4）和 `commit.retry.total-timeout-ms`（默认 30 分钟）控制。连接器**不**再包一层重试。

`operation.commit()` 失败时 Iceberg 会自动清理本次尝试写的 manifest 与 manifest list，但**不删除数据文件和删除文件**。连接器在调用 `operation.commit()` 之前将本批所有数据文件与删除文件路径登记到 `CommitStateStore` 的 `pending` 清单中：明确 `FAILED` 时即时清理并清除 `pending`；`OUTCOME_UNKNOWN` 时保留 `pending` 供重启后 R3 判定（§9.4 R3），绝不依赖全表遍历对象存储。

`CommitCoordinator` 编排单表的一次提交（表锁内提交与状态更新，释放表锁与协调器锁后按序执行就绪回调）：

```text
commit(table, unit):
  1  stateStore.savePending(table, unit.seq, allFilePaths(unit.files))
  2  table.table().refresh()
  3  outcome = tableCommitter.commit(table, unit)
  4  COMMITTED       → stateStore.markCommitted(table, unit.seq) 并清除 pending
                     → microBatchCoordinator.markCommitted(unit.commitTarget) 取出各 sourceLane 就绪回调
                     → （释放表锁/协调器锁后）串行逐个调用 flushOffsetCallback（V1 在回调前写已提交位点）→ 返回
     FAILED          → 删除 unit.files 中已写出的文件，删除成功则清除 pending（删除失败则保留 pending 交由 R3），不推进位点，抛 ICEBERG_COMMIT_FAILED（粘性失败）
     OUTCOME_UNKNOWN → 不删除文件、保留 pending、不推进位点，抛 ICEBERG_COMMIT_OUTCOME_UNKNOWN（粘性失败）
```

#### 4.8 状态层

```java
public interface CommitStateStore {
    /** 任务级：提交者 ID，首次生成后不变。 */
    String commitUser();

    /** 表级：下一个提交序号。 */
    long nextSeq(TableIdentifier table);
    void markCommitted(TableIdentifier table, long committedSeq);

    /** 表级：待提交文件清单（FR-015，用于 FAILED / 重启 R3 清理，无需列举对象存储）。 */
    PendingCommitFiles pendingFiles(TableIdentifier table);
    void savePending(TableIdentifier table, long seq, List<String> filePaths);
    void clearPending(TableIdentifier table);

    /** 源 lane 级：已提交位点（仅 V1 重放过滤使用，见 §9.4）。 */
    Object committedOffset(String sourceLane);
    void markOffsetCommitted(String sourceLane, Object offset);
}
```

`stateMap` 里的键：

| 键 | 值 | 写入时机 |
| --- | --- | --- |
| `iceberg.commit-user` | JSON：`{version, commitUser}` | 任务首次启动，`putIfAbsent` |
| `iceberg.table.<namespace>.<table>.seq` | JSON：`{version, nextSeq}` | 每次提交成功后、位点回调前；启动恢复 R2 发现更大快照序号时同步 |
| `iceberg.table.<namespace>.<table>.pending` | JSON：`{version, seq, files}` | `complete()` 后、`commit()` 前写入；`COMMITTED` 或 `FAILED` 删文件后清除；`OUTCOME_UNKNOWN` 保留 |
| `iceberg.lane.<lane>.offset` | JSON：`{version, offset}` 或位点序列化形式 | 每次提交成功后、位点回调前（仅 V1） |

设计沿用本仓库 `PaimonCommitStateStore` 的做法：带 `version` 字段、读后校验、`save` 时检查提交者 ID 未变且序号没有倒退，异常或不一致一律抛 `ICEBERG_STATE_CORRUPTED`。

#### 4.9 微批层

```java
public interface MicroBatchCoordinator {
    /** 登记一批 CDC 事件及其涉及的 sourceLane 集合，更新各表世代并返回是否触发提交。 */
    Decision acceptCdc(String tableKey, int recordCount, Set<String> sourceLanes, long nowMs);

    /** 登记一批带位点的 CDC 事件对应的回调保留项（按 sourceLane 有序入队，绑定当前未决表世代栅栏）。 */
    void reserveCdcOffset(String sourceLane, TapCallbackOffset offset);

    /** 登记一批初始同步事件（初始同步只按条数触发，不参与位点栅栏）。 */
    void acceptInitial(String tableKey, int recordCount);

    /**
     * 登记一条不产生数据文件的控制事件位点（心跳等）。
     * 若该 sourceLane 当前无任何未提交表数据，立即返回可执行的 CallbackReservation；
     * 否则排入该 sourceLane 的有序等待队列，待前置表全部提交后释放，返回 null。
     */
    CallbackReservation registerControl(String sourceLane, TapCallbackOffset offset);

    /** 捕获当前表的提交世代快照（提交前调用）。 */
    CommitTarget captureCommitTarget(String tableKey);

    /** 标记目标世代已提交，推进各 sourceLane 栅栏并返回当前已全部就绪的有序回调列表。 */
    List<CallbackReservation> markCommitted(CommitTarget target);

    boolean shouldCommit(String tableKey, long nowMs);   // 供调度线程轮询
}
```

接口形状与多表共享 `sourceLane` 位点栅栏模型对齐 `PaimonMicroBatchCoordinator`：无论单表还是多表共享同一 `sourceLane`，也无论数据事件还是心跳控制事件，任何位点都必须等待该 `sourceLane` 之前涉及的所有表全部提交成功后才按到达顺序释放。

#### 4.10 V1 重放过滤

```java
public interface OffsetReplayFilter {
    /** true 表示该位点的事件已被提交过，应丢弃其数据但保留其位点。 */
    boolean alreadyCommitted(String sourceLane, Object offset);
}
```

只在格式版本为 1 且阶段为 CDC 时启用。其正确性依赖 O-2 的验证结果。

#### 4.11 写入与提交的调用时序

```mermaid
sequenceDiagram
    participant E as 引擎
    participant S as IcebergService
    participant B as MicroBatchCoordinator
    participant W as WriteStrategy
    participant C as CommitCoordinator
    participant T as iceberg-core Table
    participant ST as CommitStateStore
    participant O as 位点回调

    E->>S: writeRecord(events)
    S->>B: acceptCdc(...) & reserveCdcOffset(...)
    loop 每条事件
        S->>W: write(envelope)
    end
    alt 触发提交
        W-->>S: WriteResult（complete 关闭文件）
        S->>B: captureCommitTarget(table)
        S->>C: commit(table, unit)
        C->>ST: savePending(table, seq, files)
        C->>T: refresh / newAppend 或 newRowDelta / set / commit
        T-->>C: 成功或异常
        C->>ST: markCommitted(table, seq) & clearPending
        C->>B: markCommitted(commitTarget)
        B-->>C: readyCallbacks（按 sourceLane 栅栏释放）
        loop 释放锁后按顺序
            C->>O: accept(offset)
        end
    end
    S-->>E: WriteListResult
```

与 Flink 的对应关系：

| Flink | 本连接器 |
| --- | --- |
| `IcebergStreamWriter.prepareSnapshotPreBarrier(checkpointId)`：flush 当前写入器并新建 | 微批触发时 `complete()` 当前策略并新建 |
| `IcebergFilesCommitter.snapshotState`：把文件清单写入算子状态 | 无对应。文件清单只存在于内存，不跨重启保存 |
| `IcebergFilesCommitter.notifyCheckpointComplete`：`commitUpToCheckpoint` | `CommitCoordinator.commit` |
| 恢复：从状态取回未提交文件再提交 | 恢复：由引擎按位点重放，重新生成文件（§9.4） |

第三、四行是本设计与 Flink 的**本质差异**：Flink 靠算子状态保住未提交文件，所以不需要重放；Tapdata 引擎靠位点重放，所以 V1 需要重放过滤，V2/V3 靠 upsert 幂等。

### 5. 引擎能力注册

```text
连接能力       onStart / onStop / connectionTest / tableCount / discoverSchema
目标写入/表管理 writeRecord, createTableV2, dropTable, clearTable,
               processControlFunction, afterInitialSync
索引忽略       createIndex（接受并忽略 TapCreateIndexEvent）
字段 DDL 拦截   newField, dropField, alterFieldName, alterFieldAttributes
               （显式拦截并记录粘性失败，抛 ICEBERG_DDL_UNSUPPORTED，绝不静默忽略）
spec.json 声明 configOptions.capabilities 必须包含 { "id": "flush_offset_callback" }
```

- 不注册任何读能力（`batchRead`、`streamRead`、`queryByAdvanceFilter` 等）。
- 不支持任何字段级 schema 演进（见正文「范围之外」）；注册上述字段 DDL 回调仅用于确保引擎将对应事件派发到连接器以触发显式失败（FR-024），避免引擎静默跳过。
- `discoverSchema` 只用于引擎为"目标端已有表"建模，不是数据读取。

### 6. 事件处理规则

| 事件 | 处理 |
| --- | --- |
| `TapInsertRecordEvent` | 取 after 镜像写一行 |
| `TapUpdateRecordEvent` | 主键未变更：V2/V3 取 after 镜像写一行 + 一次按主键删除，V1 取 after 镜像写一行并标记 `U`。若携带 before 镜像且主键值变更：V2/V3 拆为按旧主键删除 + 按新主键写入；V1 拆为旧主键 `D`（before 镜像）+ 新主键 `I`（after 镜像）两行 |
| `TapDeleteRecordEvent` | V2/V3：从 before 镜像提取全部主键列写一次 equality delete；V1：取完整 before 镜像写一行，标记 `D` |
| `TapCreateTableEvent` | 建库（如需）+ 建表（§11.1） |
| `TapDropTableEvent` | 删表。删之前必须先完成该表所有未决提交（§9.5），删后清理该表缓存与提交状态 |
| `TapClearTableEvent` | 先完成该表未决提交，再清空表数据，保留 schema、分区规格、表属性和格式版本（§11.3） |
| `TapCreateIndexEvent` | 接受并忽略，返回成功，不建任何对象 |
| 字段级及其他不支持的 DDL 事件（`TapNewFieldEvent`、`TapDropFieldEvent`、`TapAlterFieldNameEvent`、`TapAlterFieldAttributesEvent` 等） | **任务进入粘性失败**，错误码 `ICEBERG_DDL_UNSUPPORTED`，不做静默忽略 |

**批次准入校验**（任一不满足即整批失败，不写入任何数据，记为粘性失败）：

1. 一个批次只能属于同一张物理表（否则 `ICEBERG_BATCH_INVALID`）。
2. 一个批次不能同时含初始同步事件和 CDC 事件，且 `syncStage` 必须为 `INITIAL_SYNC` 或 `CDC`（以 `TapRecordEvent` info 里的 `INFO_KEY_SYNC_STAGE` 判定，否则 `ICEBERG_BATCH_INVALID`）。
3. CDC 事件 `info` 必须携带非空 `nodeIds`（`nodeIds[0]` 为 `sourceLane`）；若携带 `streamOffset`，则 `sourceTime` 必须为 `Long` 且 `flushOffsetCallback` 已绑定；CDC 阶段心跳控制事件必须同时携带 `nodeIds`、`streamOffset`、`Long sourceTime` 且已绑定回调；任一缺失抛 `ICEBERG_OFFSET_MISSING`。
4. 镜像完整：`TapUpdateRecordEvent` 必须有 after 镜像；V1 的 `TapDeleteRecordEvent` 必须有完整 before 镜像；V2/V3 的 `TapDeleteRecordEvent` 的 before 镜像必须包含全部主键列；缺失抛 `ICEBERG_IMAGE_MISSING`。
5. 主键：取目标表 `identifier-field-ids`；没有则取连接配置里该表的主键字段列表；都没有抛 `ICEBERG_PRIMARY_KEY_MISSING`，若主键列为浮点型或复合嵌套类型抛 `ICEBERG_PRIMARY_KEY_INVALID`。初始同步阶段同样校验主键（用于建表登记 `identifier-field-ids` 及在启动期提前拦截缺主键，见 FR-025）。
6. 写入 schema 与目标表 schema 兼容（`TypeUtil.validateWriteSchema`，不兼容抛 `ICEBERG_BATCH_INVALID`）。

### 7. 按格式版本的写入语义

判定依据是 `TableUtil.formatVersion(table)`，即目标表**当前**的 format version。连接器不升级、不降级任何已存在表的格式版本。

| | V1 | V2 | V3 |
| --- | --- | --- | --- |
| INSERT（CDC 阶段） | 追加 data 文件，标记 `I` | 写主键的 equality delete + 写 after 行到 data 文件 | 同 V2 |
| UPDATE | 主键未变更：追加 after 镜像一行，标记 `U`；携带 before 且主键变更：拆为旧主键 `D` + 新主键 `I` 两行 | 主键未变更：写主键 equality delete + 写 after 行；携带 before 且主键变更：写旧主键 equality delete + 新主键 upsert | 同 V2 |
| DELETE | 追加完整 before 镜像一行，标记 `D` | 只写主键的 equality delete（before 镜像只需含主键列） | 同 V2 |
| INSERT（初始同步） | 同 CDC 的 INSERT | 只追加 data 文件，不写 equality delete | 同 V2 |
| 同一主键的多个版本是否共存 | 是（设计如此，下游合并） | 否（表内只剩最新） | 否 |
| 提交 API | `table.newAppend()` | 有 delete 文件时 `table.newRowDelta()`，否则 `newAppend()` | 同 V2 |
| 是否重写已有数据文件 | 否 | 否（merge-on-read） | 否（merge-on-read） |
| 策略类 | `AppendOnlyStrategy` | `EqualityDeltaStrategy` | `EqualityDeltaStrategy` |

> 目标表格式版本为 4 或更高时，连接器拒绝写入：`ICEBERG_FORMAT_VERSION_UNSUPPORTED`。Iceberg 1.12.0 的 `TableMetadata` 已经为格式版本 4 预留了常量，本 Spec 只承诺 1、2、3。

#### 7.1 V2/V3 的删除方式：跨提交 equality delete，V3 同提交去重使用 deletion vector

流式写入下，跨提交删除必须走 **equality delete**（位置删除或 deletion vector 需要知道历史数据文件的行号，会退化为重写文件）。同一提交内的同主键去重则由 `iceberg-core` 的 `BaseEqualityDeltaWriter` 自动写出：V2 表产出 Parquet 位置删除文件，V3 表按 Iceberg 1.12.0 格式规范自动产出 Puffin Deletion Vector（`useDv = formatVersion >= 3`）。因此本 Spec 规定：

- 第一版 V2 与 V3 跨提交**统一使用 equality delete**（merge-on-read），V3 同提交内同主键去重使用 Puffin DV；表的 `write.delete.mode` 等行级操作属性与本连接器无关，连接器不读取也不修改它们。
- 对 V3 表，格式版本带来的收益是：同提交去重产出 Puffin DV、新列可带默认值、时间戳可保留纳秒精度、未来可启用 row lineage。连接器对这些能力的取舍见 §7.4。
- "将历史 equality delete 压缩为 deletion vector"列入后续（§20 F-2）。

#### 7.2 同一提交内的同主键去重：由 `iceberg-core` 负责，连接器不做

equality delete 只作用于**更早序号**的数据。如果只依赖 equality delete，同一个提交里同一主键的两条数据会同时留下。Iceberg 对此的处理在 `BaseTaskWriter.BaseEqualityDeltaWriter.write()`：写入器用 `insertedRowMap` 记录本提交内每个主键已写到哪个文件的第几行，同键再次写入时，对先前那一行补一条**位置删除**；`delete(key)` 与 `deleteKey(key)` 同样先查这张表，命中就写位置删除而不是 equality delete。这些位置删除和它们作用的数据文件在同一次提交里，所以不需要任何冲突校验。

由此得出三条结论：

- **正确性**：由 `iceberg-core` 保证，连接器只要使用 `BaseEqualityDeltaWriter` 的子类即可获得，与 Flink 行为一致。
- **连接器不做批内去重。**（上一版 Spec 要求在提交前按主键去重，属于多余且会改变位点处理，已删除。）
- **写放大**：一个提交内同一主键有 N 条事件，就会写 N 行数据、N 个主键删除和最多 N−1 个位置删除。事件重复率高的场景应调小 `microBatchMaxRecords` 和 `commitIntervalMs`；提交前的预聚合列为后续项（§20 F-7）。

#### 7.3 分区表做 upsert 的限制

F5：equality fields 必须包含分区字段的来源列。等价的说法是：**一条 UPDATE 事件如果改变了分区字段的值，旧分区里的旧行不会被删除。** 本 Spec 规定：

- 版本 2、3 的分区表，分区字段的全部来源列必须是主键的子集，任务启动/建表预检时校验，不满足则失败：`ICEBERG_PARTITION_UPSERT_UNSUPPORTED`（版本 1 为纯追加写，不受此限制）。
- 不做非主键分区变更的跨分区双删补偿（若更新事件修改了同时也是分区列的主键值且携带 `before` 镜像，由 §6 的主键变更拆分按旧主键删除旧分区、按新主键写入新分区）。

#### 7.4 V3 表的附加行为

| 能力 | 第一版 |
| --- | --- |
| 新建 V3 表 | 支持，由 `defaultFormatVersion` 决定 |
| 列默认值（V3 才生效） | 不主动设置 |
| `timestamp_ns` / `timestamptz_ns`（`Types.TimestampNanoType`） | 连接器新建表统一使用微秒级 `timestamp` / `timestamptz`（纳秒截断）；写入已有 V3 表时，若目标列已是 `TimestampNanoType`，则按纳秒写入（Iceberg 1.12.0 的 `InternalRecordWrapper` 与 Parquet 写入器均已原生支持） |
| row lineage | 连接器不主动读写 row lineage 元数据列（Iceberg 1.12.0 内核对 V3 表自动维护的行 ID 等由 `iceberg-core` 处理） |
| 默认值填充行为差异 | 完全由 `iceberg-core` 处理，连接器不介入 |

### 8. V1 表的操作类型标记列

V1 表没有行级删除，UPDATE/DELETE 全部转成追加记录，所以必须有标记列供下游区分。

| 项 | 规定 |
| --- | --- |
| 列名 | 可配置 `v1OperationField`，默认 `_tapdata_op` |
| 类型 | `string`，可选（`required = false`，以兼容已有数据文件） |
| 取值 | `I` = 插入的行（初始同步阶段统一写 `I`；主键变更拆分出的新主键行也写 `I`）；`U` = 主键未变更的更新行；`D` = 被删除的行（取完整 before 镜像） |
| 何时加列 | 连接器新建 V1 表时自动加；写入已存在的 V1 表而表中缺失该列（或缺失启用时的排序辅助列）时，自动执行一次"加可选列"的 `updateSchema().commit()` |
| 冲突 | 源表已有同名字段，或 `v1OperationField` 与 `v1OperationOrderField` 同名时任务启动即失败：`ICEBERG_OPERATION_FIELD_CONFLICT`；用户可改名避开 |
| 能否关闭 | 标记列不能关闭；排序辅助列可通过将 `v1OperationOrderField` 设为空串关闭 |

**下游读取约定**（写进连接器文档）：V1 表里同一主键会有多行，查询时需按主键取最新一条：

```sql
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY <主键> ORDER BY _tapdata_op_ts DESC) AS rn
  FROM t
) WHERE rn = 1 AND _tapdata_op <> 'D';
```

> **待确认（O-1）**：上面的 `_tapdata_op_ts` 是我额外提议的**排序辅助列**（`long`，可选 `required = false`，编码为 `(commitSeq << 24) | (rowIndex & 0xFFFFFFL)`，其中单微批行数上限为 `1 << 24 = 16,777,216`，借由按 R2 跨重启单调恢复的 `commitSeq` 保证跨微批、跨重启严格单调递增）。只有 `_tapdata_op` 而没有顺序信息时，下游无法判断两条记录哪条更新，删除标记也就无法可靠应用。默认开启，可改名或设为空串关闭；是否接受这个附加列需要你确认。

### 9. 提交与 Exactly-Once

#### 9.1 不变量

1. **先提交，后回调**：一个位点（含心跳控制事件位点）的回调只能在该位点所属 `sourceLane` 在此之前进入的所有表的 Iceberg 提交全部成功之后发出。
2. **回调有序**：位点回调按各 `sourceLane` 事件到达顺序串行逐个发出，不并发、不乱序，且在释放表锁与协调器锁后执行。
3. **提交幂等可判定**：每次提交都在快照摘要里写入提交者 ID 和提交序号（从 1 开始），重启后可据此判断某次提交是否已经生效。
4. **失败不确认**：提交失败或结果未知时，该微批涉及的位点都不回调，任务进入粘性失败并交给引擎重试。
5. **不静默丢事件**：任何没有写出数据的事件（V1 重放过滤丢弃的、不产生文件的控制事件）都必须进入对应 `sourceLane` 的位点保留队列。

#### 9.2 微批策略

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `microBatchMaxRecords` | 5000 | 单表累计事件数达到即提交（上限 `1 << 24`，保证 V1 `_tapdata_op_ts` 编码不溢出） |
| `commitIntervalMs` | 10000 | 单表有未提交数据且距上次提交达到该时长即提交（由后台调度线程触发） |
| `commitTimeoutMs` | 60000 | 单次 `commit()` 的等待上限，超时按结果未知处理 |

- 不产生数据的控制事件（心跳等）不触发 Iceberg 提交，但必须经过 `MicroBatchCoordinator.registerControl(sourceLane, offset)`：仅当该 `sourceLane` 当前没有任何未提交表数据时立即回调；否则排入该 `sourceLane` 的有序队列，待前置所有相关表提交成功后才回调，绝不越过未提交数据提前推进位点。
- 没有数据的表不产生空快照。
- 触发提交的线程（`writeRecord` 调用线程或调度线程）通过每表一把锁串行化；同一次提交只由一个线程执行。

#### 9.3 一次提交的步骤

对物理表 T，提交序号 `seq = nextSeq(T)`：

1. 取表锁；关闭 T 的打开文件写入器，得到 data 文件清单和 delete 文件清单（文件名经 `OutputFileFactory.builderFor(table, 0, seq).operationId(commitUser)` 生成，便于排障），并调用 `MicroBatchCoordinator.captureCommitTarget(T)` 捕获本表世代快照。
2. 将本批待提交的全部 data/delete 文件路径及 `seq` 持久化到 `CommitStateStore` 的 `iceberg.table.<ns>.<table>.pending`（用于失败或重启后的 R3 清理）。
3. `table.refresh()`；由 `CommitPlanner.plan()`（§4.7）组织操作：无 delete 文件 → `table.newAppend()` 并逐个 `appendFile`；有 → `table.newRowDelta()` 并逐个 `addRows` / `addDeletes`。不调用任何 `validate*`。
4. 设置快照摘要属性：
   - `tapdata.job-id` = 提交者 ID
   - `tapdata.commit-seq` = `seq`
   - `tapdata.source-offset` = 本微批最后一条带位点事件的字符串形式（只用于排障，不用于恢复判定）
5. `operation.commit()`（受 `commitTimeoutMs` 限时控制）。乐观并发重试在 Iceberg 内部完成，连接器不重试。抛出的异常按 §4.7 映射为 `FAILED` 或 `OUTCOME_UNKNOWN`。
6. 按提交结果收尾：
   - `COMMITTED`：`CommitStateStore` 记录 T 的"下一个 seq = seq + 1"并清除 `pending`；清除写缓冲；调用 `MicroBatchCoordinator.markCommitted(commitTarget)` 获取各 `sourceLane` 已就绪的回调列表；**释放表锁与协调器锁后**，串行逐个回调（V1 表在回调前写该 `sourceLane` 的已提交位点）。
   - `FAILED`：即时通过 `table.io().deleteFile(path)` 删除 `pending` 中登记的文件，删除成功后清除 `pending`（若删除失败则保留 `pending` 留给下次启动 R3 清理），不推进位点，记录粘性失败并抛 `ICEBERG_COMMIT_FAILED`。
   - `OUTCOME_UNKNOWN`：**不删除文件、保留 `pending`、不推进位点**，记录粘性失败并抛 `ICEBERG_COMMIT_OUTCOME_UNKNOWN`，交由重启后的 R2+R3 判定该批是否已生效。

第 3 步遵循 F7：**一个微批一次提交，不把多个微批合并成一次提交。**

#### 9.4 重启恢复

任务重启时，对每张物理表按顺序执行：

| 步骤 | 动作 |
| --- | --- |
| R1 | 从 `stateMap` 读提交者 ID；不存在则生成并 `putIfAbsent` |
| R2 | 从 `stateMap` 读该表已记录的下一个 seq（缺省为 1）；再沿快照父链扫描表中 `tapdata.job-id` 等于本提交者 ID 的最新快照，取 `tapdata.commit-seq + 1`；两者取大作为恢复后的 `startingSeq`（若快照侧更大则同步写回 `stateMap`） |
| R3 | 读取 `stateMap` 中该表的 `pending` 记录（`{seq, files}`）：若 `pending.seq < startingSeq`，说明该次提交已在 Iceberg 生效，**不得删除文件**，直接清除 `pending`；若 `pending.seq >= startingSeq`，说明该次提交未生效，逐一调用 `table.io().deleteFile(path)` 删除清单中的文件（忽略不存在的文件）后清除 `pending`。全程无需列举对象存储目录，也不影响其他提交者的文件 |
| R4 | 清空所有写缓冲，重新加载表元数据 |

"提交成功但状态没写上"（第 5 步成功、第 6 步前崩溃）由 R2 修复（同时 R3 因 `pending.seq < startingSeq` 不会误删已生效文件）。"状态写上但回调没发完"会由引擎从旧位点重放，处理方式按格式版本不同：

- **V2/V3**：重放的事件按主键覆盖，结果幂等，无需额外处理。
- **V1**：由于引擎透传的源位点跨源连接器无统一全序（O-2 已验证），V1 增量承诺**至少一次（At-Least-Once）**。`CommitStateStore` 仍为每个源 lane 记录"已提交位点"（在提交成功后、发出回调前写入）：当重放位点与已提交位点精确相等、或两者均为严格整数标量且重放位点不大于已提交位点时丢弃该事件（位点仍进入保留队列）；对不透明源位点（如 MySQL binlog map、MongoDB resumeToken）记录 `iceberg_replay_filter_bypassed` 告警并放行，绝不误丢数据，下游按 `_tapdata_op_ts DESC` 合并视图仍幂等。

> **O-2 结论（2026-12-13 已关闭）**：对照 `../tapdata` 源码与 Failsafe IT（`OffsetComparabilityIT`、`StateDurabilityIT`）验证：前提 1 不普遍成立；前提 2 在默认持久化外置存储 `writeDelaySeconds == 0`（write-through）下成立，在 `memory` 或 write-behind 配置下不成立。用户已确认 V1 增量按 FR-016 降级为 At-Least-Once，V2/V3 保持 Exactly-Once。

#### 9.5 失败分类

| 情形 | 处理 |
| --- | --- |
| 写文件失败（磁盘、网络、权限） | 调用 `WriteStrategy.abort()` 丢弃本微批未完成与已写出的文件，任务失败：`ICEBERG_WRITE_FAILED` |
| `commit()` 抛出 `CommitStateUnknownException` | 任务失败：`ICEBERG_COMMIT_OUTCOME_UNKNOWN`。**不重试、不删文件、保留 `pending`、不回调位点**，由重启后的 R2+R3 判定是否已生效 |
| `commit()` 抛出 `CommitFailedException` 等明确拒绝，或 Iceberg 内部重试耗尽 | 删除本批已写出的文件并清除 `pending`（删除失败则留给 R3），任务失败：`ICEBERG_COMMIT_FAILED`，保留脱敏后的原始异常信息 |
| 连接器等待 `commit()` 超过 `commitTimeoutMs`（此时 Iceberg 的调用仍在进行） | 任务失败：`ICEBERG_COMMIT_OUTCOME_UNKNOWN`，按结果未知处理（不删文件、保留 `pending`、不重试） |
| 位点回调抛异常 | 任务失败：`ICEBERG_OFFSET_CALLBACK_FAILED`。数据已提交，重放后按 §9.4 处理 |
| 粘性失败 | 上述任一失败发生后，该任务后续所有 `writeRecord` / `processControl` / DDL 直接抛出同一原因，不再接收新数据 |

一旦有事件进入写缓冲，之后的任何异常都视为粘性失败（与 Paimon 连接器一致），避免缓冲里残留半批数据后继续写入。

#### 9.6 停止

`onStop` 时：停止接收新事件 → 对每张有未提交数据的表执行一次最终提交（§9.3）→ 关闭所有打开的写入器、`CatalogHandle` 与文件系统客户端。最终提交失败时任务停止失败，`pending` 留给下次启动的 R3 清理。停止有总超时 `stopTimeoutSeconds`（默认 180），不可重置，超时即失败返回。

### 10. Catalog 层

#### 10.1 抽象

```text
CatalogProvider
  CatalogHandle create(CatalogConfig config)
  void          testConnection(CatalogConfig config)
  String        type()            // "hadoop" | "hive"
```

- `type` 来自连接配置 `catalogType`。未知取值在连接测试与启动阶段失败：`ICEBERG_CATALOG_TYPE_UNSUPPORTED`。
- 新增 Catalog 只需新增一个 `CatalogProvider` 实现并在工厂里注册，不改动服务、写入、提交代码。
- 连接器内部只面向 `CatalogHandle`（底层即 `org.apache.iceberg.catalog.Catalog`、`SupportsNamespaces` 与 `Closeable`）；Hive 的锁、重试等差异封装在 Provider 内部。

#### 10.2 Hadoop Catalog

| 配置 | 必填 | 说明 |
| --- | --- | --- |
| `warehouse` | 是 | 仓库根路径。`file:`、`hdfs:`、`s3a:`、`s3n:`、`oss:`、`cosn:` 等 URI scheme |
| 文件系统实现 | 否 | 按 scheme 自动加载；S3 用 `hadoop-aws` 的 `s3a`，与 Paimon 连接器现有做法一致 |
| 对象存储凭据 | 视情况 | access key / secret / endpoint / region，支持从引擎的文件存储配置引用 |

- 仓库路径指向对象存储时，连接器**新建**的表自动带上 `write.object-storage.enabled=true`；已存在的表不改属性。
- 元数据目录 `write.metadata.path` 不允许与数据目录分离（Hadoop Catalog 的原子提交依赖同文件系统的 rename）。
- **已知限制（对象存储单写者）**：`HadoopCatalog` 依赖底层文件系统支持原子 rename；在 S3 / OSS / COS 等对象存储上 rename 并非原子操作，因此对象存储上的 `HadoopCatalog` **仅支持单写者**（同一时刻仅允许一个同步任务写同一张表），多写者并发需使用 `HiveCatalog`（或后续 REST/JDBC/Glue Catalog）。该限制须写入连接器文档（§18 R-7）。

#### 10.3 Hive Catalog

| 配置 | 必填 | 说明 |
| --- | --- | --- |
| `hiveMetastoreUris` | 是 | Thrift URI，逗号分隔 |
| `warehouse` | 是 | 表位置根路径 |
| `hiveLockEnabled` | 否 | 默认 `true`，Metastore 不支持锁时置 `false` |

- 依赖 `iceberg-hive-metastore`。Hive Metastore 版本兼容范围随 `iceberg-hive-metastore` 的传递依赖而定，本 Spec 不另行承诺。
- 建库时如 Metastore 中不存在对应 database，通过 `CatalogHandle.namespaces().createNamespace(...)` 自动创建。

#### 10.4 表与文件系统配置的隔离

Hadoop 版本随 Iceberg 1.12.0 的传递依赖引入（其构建基线是 Hadoop 3.4.3）。Paimon 连接器用的是 3.3.6。两个连接器是各自独立打包的模块，不共享类路径；是否真的类加载隔离取决于引擎的连接器加载器，需在实现阶段验证（§18 R-3）。

### 11. 建表、删表、清表

#### 11.1 建表

| 项 | 规则 |
| --- | --- |
| 格式版本 | 新表通过表属性 `format-version`（`TableProperties.FORMAT_VERSION`）设为 `defaultFormatVersion`（默认 `2`，可选 `1`/`2`/`3`） |
| schema | 来自 `TapTable`，按 §13 映射；主键列标为 `required`，非主键列标为 `optional`；V1 表追加标记列及启用时的排序辅助列（§8） |
| 主键 | 写入表 `Schema` 的 `identifier-field-ids`（须为非浮点基本类型且 `required`）。Iceberg 的主键只用于标识，不做唯一性约束 |
| 分区 | 默认不分区；可按表配置分区字段及变换（`identity`、`years`、`months`、`days`、`hours`、`bucket(n, col)`、`truncate(n, col)`） |
| 表属性 | 连接器新建的表默认带 `write.metadata.delete-after-commit.enabled=true`、`write.metadata.previous-versions-max=100`（流式写入每个微批一次提交，否则 `metadata.json` 版本无限增长）；对象存储仓库同时默认带 `write.object-storage.enabled=true`；用户可在连接配置里追加或覆盖其他表属性 |
| 表已存在 | 不修改已存在表的 schema、分区、属性、格式版本，直接写入。例外只有 §8 的 V1 补系统列 |
| 位置 | 默认在 warehouse 下的 `namespace/table`；可按表覆盖 |

> **待确认（O-3）**：新表默认格式版本我取了 `2`，理由是下游引擎对 V3 的读取支持还不普遍。如果你希望新建表默认就用 V3，改这个默认值即可。

#### 11.2 删表

先完成该表所有未决提交，再调用 `catalogHandle.catalog().dropTable(id, true)` 删除表及表位置下的数据与元数据文件，随后清理该表在连接器内的缓存与状态。表不存在时视为成功。

#### 11.3 清表

保留 schema、分区规格、表属性、格式版本，删除全部数据：

- 先在表锁内完成该表的未决提交；
- **全格式版本（V1 / V2 / V3，分区表与非分区表）统一使用 `table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()).commit()`**。`StreamingDelete` 在元数据层面直接移除所有匹配的数据文件（不生成行级删除文件），因此在 V1、V2、V3 上均合法有效。（注：Iceberg `DeleteFiles` 不存在 `deleteFromTable()` 方法；且空的 `newReplacePartitions()` 在分区表上不删除任何分区，故不采用。）

清表是一次性维护操作，不走微批，不产生位点回调。清表与该表的未决提交按表锁串行。

### 12. 初始同步与 CDC 的衔接

| 阶段 | 写入方式 | 位点 |
| --- | --- | --- |
| 初始同步 | 只追加 data 文件，不写 equality delete（即使目标是 V2/V3 表） | 不回调；由 `afterInitialSync` 统一处理 |
| CDC | 按 §7 | 提交成功后回调 |

- 初始同步的数据只追加，性能远高于逐条 upsert；表内主键唯一性由"源表本身唯一"保证。
- `afterInitialSync(table)`：对该表执行一次最终提交（trigger = `FINAL`），然后切换为 CDC 模式。切换后写入策略由 `AppendOnlyStrategy` 换成 `EqualityDeltaStrategy`（V1 表不变）。
- 切换前已存在的主键冲突（例如目标表里本来就有数据）不处理：初始同步是追加，不覆盖已有行。这是已知限制，写入连接器文档。

### 13. 类型映射

Tap 类型 → Iceberg 类型。未列出的 Tap 类型默认映射为 `string`（JSON 文本）。

| Tap 类型 | Iceberg 类型 | 说明 |
| --- | --- | --- |
| JavaBoolean / BIT | `boolean` | |
| TINYINT / SMALLINT / INTEGER | `int` | 有符号溢出时该事件失败：`ICEBERG_VALUE_OUT_OF_RANGE` |
| BIGINT / BIGINT UNSIGNED 超范围 | `long` / `decimal(20,0)` | 超 long 范围时用 decimal |
| FLOAT / DOUBLE | `float` / `double` | NaN 写入为 null；不可作为主键列 |
| DECIMAL / NUMBER | `decimal(p, s)` | 超过 38 位精度时失败：`ICEBERG_VALUE_OUT_OF_RANGE` |
| CHAR / VARCHAR / TEXT / JSON / XML | `string` | |
| BINARY / VARBINARY / BLOB | `binary` | |
| DATE | `date` | 零日期写入 null |
| TIME | `time` | 超出当日 `[00:00:00, 24:00:00)`（如 MySQL 负时长/跨天 TIME）时失败：`ICEBERG_VALUE_OUT_OF_RANGE` |
| DATETIME / TIMESTAMP（无时区） | `timestamp`（已有 V3 纳秒列保留 `timestamp_ns`） | 新建表统一微秒精度（纳秒截断） |
| TIMESTAMP（有时区）/ TIMESTAMPTZ | `timestamptz`（已有 V3 纳秒列保留 `timestamptz_ns`） | 新建表统一微秒精度（纳秒截断） |
| ARRAY / MAP / ROW（结构化） | `list` / `map` / `struct` | 元素类型递归映射；无法映射时降级为 `string`（JSON 文本）；不可作为主键列 |
| 其他（几何、区间、自定义） | `string` | 原始值的文本形式 |

- 精度丢失（新建表时纳秒 → 微秒）是有损转换，写入连接器文档。
- 类型映射规则集中在一个类里（`TapTypeMapper`），并有逐类型的单元测试矩阵；不允许在写入路径上散落转换逻辑。`IcebergConnector` 注册 codec 时不得盲目把 `TapArrayValue`/`TapMapValue` 全部序列化为 JSON 字符串，以便目标列为 `list`/`map`/`struct` 时保留结构化值。

### 14. 配置项

**能力声明（`spec.json` `configOptions.capabilities`）**：必须包含 `{ "id": "flush_offset_callback" }`。

**连接级**

| 键 | 必填 | 默认 | 说明 |
| --- | --- | --- | --- |
| `catalogType` | 是 | `hadoop` | `hadoop` 或 `hive` |
| `warehouse` | 是 | — | 仓库根路径 |
| `hiveMetastoreUris` | Hive 时必填 | — | Thrift URI，逗号分隔；缺失报 `ICEBERG_CONFIG_INVALID` |
| `hiveLockEnabled` | 否 | `true` | |
| 对象存储凭据相关 | 视情况 | — | access key、secret、endpoint、region（日志与异常消息严禁泄露） |

**节点级**

| 键 | 默认 | 说明 |
| --- | --- | --- |
| `defaultFormatVersion` | `2` | 新建表的格式版本，`1`/`2`/`3` |
| `v1OperationField` | `_tapdata_op` | V1 标记列名（非空） |
| `v1OperationOrderField` | `_tapdata_op_ts` | V1 排序辅助列名，空串表示关闭（取决于 O-1）；开启时不可与 `v1OperationField` 同名 |
| `microBatchMaxRecords` | `5000` | 单表微批最大事件数（正整数，上限 `1 << 24`） |
| `commitIntervalMs` | `10000` | 提交时间间隔（正整数） |
| `commitTimeoutMs` | `60000` | 单次提交等待上限（正整数） |
| `stopTimeoutSeconds` | `180` | 停止时的总预算（正整数） |
| `tableProperties` | 空 | 追加到新建表的表属性（JSON 对象） |
| `parquetCompressionCodec` | `zstd` | 写入时临时覆盖 `write.parquet.compression-codec`，不改表属性 |

**表级（按物理表覆盖）**

| 键 | 说明 |
| --- | --- |
| `primaryKeys` | 该表的主键字段列表；不填则用表的 `identifier-field-ids` |
| `partitionSpec` | 分区字段与变换列表 |
| `location` | 覆盖该表的位置 |

所有必填项、枚举项与数值配置在连接测试或任务启动时校验：数值项必须为正整数（拒绝 0、负数、溢出及超上限），非法配置统一抛 `ICEBERG_CONFIG_INVALID`（目录类型不支持抛 `ICEBERG_CATALOG_TYPE_UNSUPPORTED`）。

### 15. 错误码

| 错误码 | 含义 |
| --- | --- |
| `ICEBERG_CATALOG_TYPE_UNSUPPORTED` | 未知 Catalog 类型 |
| `ICEBERG_CONFIG_INVALID` | 必填配置缺失、数值非正整数/超上限或枚举取值非法 |
| `ICEBERG_CATALOG_UNAVAILABLE` | 无法连接 Catalog 或文件系统 |
| `ICEBERG_JAVA_VERSION_UNSUPPORTED` | 运行环境 Java 版本低于 17 |
| `ICEBERG_TABLE_NOT_FOUND` | 目标表不存在且不允许自动建表 |
| `ICEBERG_FORMAT_VERSION_UNSUPPORTED` | 目标表格式版本不是 1/2/3 |
| `ICEBERG_PRIMARY_KEY_MISSING` | 找不到主键 |
| `ICEBERG_PRIMARY_KEY_INVALID` | 主键列类型不合法（浮点型、复合嵌套类型）或主键值为空 |
| `ICEBERG_PARTITION_UPSERT_UNSUPPORTED` | 版本 2/3 分区表的分区来源列不是主键子集 |
| `ICEBERG_OPERATION_FIELD_CONFLICT` | V1 标记列或排序辅助列与源字段同名，或两列互相同名 |
| `ICEBERG_DDL_UNSUPPORTED` | 收到不支持的 DDL 事件 |
| `ICEBERG_BATCH_INVALID` | 批次跨表、混杂同步阶段或写入 schema 与表不兼容 |
| `ICEBERG_OFFSET_MISSING` | CDC 事件缺 `nodeIds`、未绑定位点回调或 CDC 心跳缺位点/时间戳 |
| `ICEBERG_IMAGE_MISSING` | 更新/删除事件缺少必需的镜像 |
| `ICEBERG_VALUE_OUT_OF_RANGE` | 数值溢出目标类型、Decimal 精度超 38 位或 TIME 超出当日 24 小时范围 |
| `ICEBERG_WRITE_FAILED` | 写数据文件或删除文件失败 |
| `ICEBERG_COMMIT_FAILED` | 提交被明确拒绝 |
| `ICEBERG_COMMIT_OUTCOME_UNKNOWN` | 提交结果未知（含等待超时） |
| `ICEBERG_OFFSET_CALLBACK_FAILED` | 位点回调失败 |
| `ICEBERG_STATE_CORRUPTED` | 连接器状态无法解析、版本不匹配、提交者变化或序号倒退 |

### 16. 可观测性

通过引擎 `Log` 输出结构化事件，字段固定，便于采集；所有日志与异常消息必须对对象存储密钥等凭据脱敏（FR-026）：

| 事件 | 字段 |
| --- | --- |
| `iceberg_commit` | table、formatVersion、seq、dataFiles、deleteFiles、records、bytes、durationMs、trigger（`size`/`time`/`final`/`ddl`） |
| `iceberg_commit_failure` | table、seq、errorCode、message（脱敏） |
| `iceberg_recover` | table、startSeq、removedFiles |
| `iceberg_write_rejected` | table、errorCode、batchSize |

### 17. 验收与测试

#### 17.1 验收标准

| # | 场景 | 通过条件 |
| --- | --- | --- |
| A1 | 初始同步 100 万行到 V1/V2/V3 表 | 行数一致，无重复主键 |
| A2 | CDC 混合事件（同主键多次增改删、含主键变更）写入 V2/V3 | 表内每个主键恰好 0 或 1 行，值为最后一条事件的结果 |
| A3 | 同上写入 V1 | 主键未变更时事件数 = 写入行数（带 before 的主键变更拆为 2 行），按 §8 文档的查询能得到与源表一致的结果 |
| A4 | 提交成功后、位点回调前强制杀进程，再重启 | V2/V3 无重复无丢失；V1 标量位点无重复无丢失，不透明位点告警放行（At-Least-Once，按 §8 合并查询结果无丢失且与源表一致） |
| A5 | 提交过程中断网后再重启 | 任务恢复，无重复提交，无残留文件（R3 基于 `pending` 清单清理生效） |
| A6 | S3（或 MinIO）上的 Hadoop Catalog 全流程 | 与 HDFS 结果一致（单写者） |
| A7 | Hive Catalog 建库、建表、写入、删表 | Metastore 中表元数据正确 |
| A8 | 用 Spark / Trino 读取三个版本的表 | 读到的数据与 A2/A3 的期望一致 |
| A9 | 任务运行中执行 stop | 最终提交完成，无位点丢失 |
| A10 | 不支持的 DDL、缺主键、非法主键类型、分区列不在主键内 | 任务按指定错误码失败，且没有写入半批数据 |

#### 17.2 测试分层

- **单元测试**：类型映射矩阵；两种写入策略的分派（含 `InternalRecordWrapper` 日期/时间分区与同提交内同主键去重的读回验证）；多表共享 `sourceLane` 位点保留顺序与心跳栅栏；微批决策；`CommitPlanner` 的操作选择与异常映射；提交状态读写与 `pending` 清理；日志脱敏。全部用内存 Catalog（`iceberg-core` 自带 `InMemoryCatalog`）+ 本地临时目录，不依赖集群。
- **集成测试**：MinIO + Hadoop Catalog；本地 Hive Metastore；覆盖 A4、A5、A6、A7。
- **端到端验收**：在引擎里跑真实同步任务，覆盖 A1–A10。

### 18. 风险

| # | 风险 | 应对 |
| --- | --- | --- |
| R-1 | V1 重放过滤的位点可比较性未验证 | O-2：实现前先做引擎重启验证；不成立则 V1 只能承诺 At-Least-Once，需书面确认 |
| R-2 | `stateMap` 无事务性刷盘，"已提交位点"与 `pending` 清单可能在崩溃后丢失 | 同 O-2；与 Paimon 连接器已记录的限制同源 |
| R-3 | Hadoop 3.4.x（Iceberg）与引擎类路径上的其他 Hadoop 版本冲突 | 实现第一步先做依赖树与类加载验证 |
| R-4 | equality delete 的 merge-on-read 会随删除文件增多而拖慢下游读取 | 文档明确说明；小文件合并与 delete 转换列入 F-2 |
| R-5 | Hive Metastore 锁竞争导致提交延迟 | 可关锁；提交超时后按结果未知处理 |
| R-6 | 引擎只能部署在 JDK 17+ | 连接测试与启动阶段检查 JVM 版本，低于 17 报 `ICEBERG_JAVA_VERSION_UNSUPPORTED` |
| R-7 | `HadoopCatalog` 依赖文件系统原子 rename，在 S3/OSS/COS 上不支持多写者并发 | 明确限定对象存储上的 `HadoopCatalog` 为单写者并写入文档；多写者场景使用 `HiveCatalog`（或后续 REST/JDBC/Glue Catalog） |

### 19. 待确认事项

见正文「待确认事项」与 FR-006、FR-016。

### 20. 后续版本

| # | 事项 |
| --- | --- |
| F-1 | 连接器 DDL 事件驱动的 schema 演进（加列、加宽类型、改名）与分区演进 |
| F-2 | 表维护：小文件合并、快照过期、孤儿清理、equality delete 转 deletion vector（V3） |
| F-3 | Glue、REST、Nessie、JDBC Catalog |
| F-4 | ORC / Avro 数据文件 |
| F-5 | 分区来源列不在主键内时的 upsert（跨分区删除补偿） |
| F-6 | branch / tag 写入、row lineage |
| F-7 | V2/V3 提交前按主键预聚合，降低高频更新场景的写放大 |

### 21. 实现任务拆分（概要）

> 权威、可执行的细粒度任务清单（T001–T077）见 `specs/001-iceberg-connector/tasks.md`；下表为按依赖顺序排列的里程碑概要。

| # | 任务 | 产出 | 验证 |
| --- | --- | --- | --- |
| T1 | 建模块：`pom.xml`（Java 17、shade、Iceberg 1.12.0 依赖）、`spec.json`（含 `flush_offset_callback`）、入口连接器类、在 `connectors/pom.xml` 注册 | 可构建的空模块 | `mvn -pl connectors/iceberg-connector -am package` 通过；依赖树检查（R-3） |
| T2 | `CatalogProvider` + `CatalogHandle` + Hadoop 实现 + 文件系统初始化（含 S3） | 连接测试、建库 | MinIO 与本地目录的连接测试 |
| T3 | 类型映射 `TapTypeMapper`、`TapSchemaMapper`、`RowMapper` | 类型映射矩阵 | 单元测试全覆盖 |
| T4 | `TableResolver`：建表、V1 标记列与排序列、格式版本判定 | 建表与加列 | 三个版本建表的单元测试（内存 Catalog） |
| T5 | `AppendOnlyStrategy` + `RecordAppendTaskWriter` | 初始同步到 V1/V2/V3 表 | 读回行数一致 |
| T6 | `CommitCoordinator` + `CommitStateStore` + `MicroBatchCoordinator`：提交、多表位点栅栏回调、恢复 R1–R4（`pending` 清理） | Exactly-Once 主路径 | A4、A5 |
| T7 | `EqualityDeltaStrategy` + `RecordDeltaTaskWriter`（移植 `BaseDeltaTaskWriter`，使用 `InternalRecordWrapper`） | CDC upsert | A2 |
| T8 | Hive Catalog Provider（封装 `CatalogHandle`） | Hive 支持 | A7 |
| T9 | 停止流程与超时 | `onStop` | A9 |
| T10 | 可观测性、凭据脱敏、错误码、文档（`resources/docs`） | 交付文档 | 日志字段齐全且无凭据泄露 |
| T11 | 端到端验收 | 验收报告 | A1–A10 |

T5 与 T7 都依赖 T4 和 T6 的接口，可并行开发；T2 与 T8 是同一接口的两个实现，可并行。

### 22. 源码引用索引

所有 Iceberg 行号均取自 tag **`apache-iceberg-1.12.0`**。浏览方式：`https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/<路径>#L<起>-L<止>`。

#### 22.1 Iceberg：提交编排（移植对象）

| 路径 | 行号 | 内容 | 本 Spec 对应 |
| --- | --- | --- | --- |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/IcebergFilesCommitter.java` | 72–79 | 快照摘要属性名 `flink.job-id`、`flink.operator-id`、`flink.max-committed-checkpoint-id` | §9.3 的 `tapdata.*` 属性 |
| 同上 | 143–203 | `initializeState`：恢复时从表快照取最大已提交 checkpointId，再提交状态里比它大的部分 | §9.4 R2 |
| 同上 | 228–243 | `notifyCheckpointComplete`：序号大于已提交的最大值才提交，保证序号单调 | §9.1 不变量 3 |
| 同上 | 253–281 | `commitUpToCheckpoint`：收集不大于目标序号的待提交文件，提交后清空 | — |
| 同上 | 284–314 | `commitPendingResult`：连续空提交计数，无文件时跳过提交 | §9.2 "没有数据不产生空快照" |
| 同上 | 329–368 | `commitDeltaTxn`：无 delete 文件用 `newAppend`；有则每个 checkpoint 单独一次 `RowDelta`，并说明为什么不做行级校验 | §4.7 `CommitPlanner`、F7 |
| 同上 | 370–396 | `commitOperation`：`set` 属性 → `commit()` | §9.3 第 4、5 步 |
| 同上 | 415–420 | `endInput`：有界输入结束时的最终提交 | §9.6 停止时的最终提交 |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/IcebergStreamWriter.java` | 65–69 | `prepareSnapshotPreBarrier`：flush 当前写入器后新建 | §4.11 微批触发时 `complete()` |
| 同上 | 85–94 | `endInput`：用 `Long.MAX_VALUE` 作为最终序号 | — |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/SinkUtil.java` | 83–104 | `getMaxCommittedCheckpointId`：沿快照父链回溯，找同 job-id 的最大已提交序号 | §9.4 R2、`TableCommitter.recover` |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/FlinkManifestUtil.java` | 98–135 | `writeCompletedFiles`：把一批文件写成 DeltaManifest 以便存入算子状态 | **不移植**：本连接器不跨重启保存用于提交的 manifest，仅在 `stateMap` 记录 `pending` 文件路径供 R3 清理 |

#### 22.2 Iceberg：写入方式（移植对象）

| 路径 | 行号 | 内容 | 本 Spec 对应 |
| --- | --- | --- | --- |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/RowDataTaskWriterFactory.java` | 126–161 | 按"是否配置 equality 字段、是否 upsert"构造三种文件写入器工厂；upsert 模式下删除文件的行 schema 只选主键列 | §4.6.2 要点 2 |
| 同上 | 185–244 | `create()`：纯追加选 `UnpartitionedWriter` / `PartitionedFanoutWriter`；带删除选 `UnpartitionedDeltaWriter` / `PartitionedDeltaWriter` | §4.6 两个写入器的结构 |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/BaseDeltaTaskWriter.java` | 51–72 | 构造：`deleteSchema = TypeUtil.select(schema, equalityFieldIds)`，主键投影 | `RecordDeltaTaskWriter` 构造 |
| 同上 | 80–111 | `write()`：按行类型分派；upsert 模式下 INSERT/UPDATE_AFTER 先 `deleteKey` 再写，DELETE 用 `deleteKey` | §4.6.2 的分派表 |
| 同上 | 113–127 | `RowDataDeltaWriter extends BaseEqualityDeltaWriter`：只需提供 `asStructLike` 与 `asStructLikeKey` | `RecordDeltaWriter` |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/UnpartitionedDeltaWriter.java` | 30–72 | 无分区：单个 delta 写入器，分区参数为 `null` | §4.6.2 |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/PartitionedDeltaWriter.java` | 37–100 | 分区：`Map<PartitionKey, RowDataDeltaWriter>` 按行路由（`route` 在 71–84 行） | §4.6.2（本连接器按 `deleteSchema` 路由） |
| `flink/v1.20/flink/src/main/java/org/apache/iceberg/flink/sink/FlinkSink.java` | 560–576 | upsert 模式的前置校验：不能与 overwrite 同开；equality 字段非空；每个分区字段的来源列必须在 equality 字段中 | §7.3 |
| 同上 | 735、751 | `TypeUtil.validateWriteSchema`：写 schema 必须与表 schema 兼容 | §6 批次准入校验第 6 项 |

#### 22.3 Iceberg：`iceberg-core` / `iceberg-data` 中直接使用的类

| 路径 | 行号 | 内容 | 本 Spec 对应 |
| --- | --- | --- | --- |
| `core/src/main/java/org/apache/iceberg/io/TaskWriter.java` | 全文（64 行） | `write` / `abort` / `complete(): WriteResult` | §4.6 `WriteStrategy` 的方法形状 |
| `core/src/main/java/org/apache/iceberg/io/WriteResult.java` | 全文（148 行） | `dataFiles()`、`deleteFiles()`、`referencedDataFiles()` | `CommitUnit.files` |
| `core/src/main/java/org/apache/iceberg/io/BaseTaskWriter.java` | 97–115、135–146 | 构造（含 `useDv`）与 `abort()`（删除本写入器已写出的文件） | `RecordDeltaTaskWriter`、`WriteStrategy.abort()` |
| 同上 | 179–353 | `BaseEqualityDeltaWriter`（protected 内部类）：`write` 228–243（同键补位置删除）、`delete` 291–295、`deleteKey` 303–307 | §7.2 |
| 同上 | 471–545 | `RollingFileWriter`、`RollingEqDeleteWriter`：按目标文件大小滚动 | — |
| `core/src/main/java/org/apache/iceberg/io/UnpartitionedWriter.java` | 25、52 | 无分区纯追加写入器（`UnpartitionedWriter<Record>`） | `RecordAppendTaskWriter` |
| `core/src/main/java/org/apache/iceberg/io/PartitionedFanoutWriter.java` | 28、59–63 | 分区纯追加写入器（`PartitionedFanoutWriter<Record>`），抽象方法 `partition(T row)` | `RecordAppendTaskWriter` |
| `core/src/main/java/org/apache/iceberg/io/OutputFileFactory.java` | 89、106–119 | `builderFor(table, partitionId, taskId)`；`operationId(commitUser)` 生成带提交者 ID 与序号的文件名 | §4.6.1、§9.3 |
| `data/src/main/java/org/apache/iceberg/data/GenericFileWriterFactory.java` | 59、78、93–150 | **公开构造器 `new GenericFileWriterFactory.Builder(table)`**（第 78 行；第 59 行 `builderFor` 为 package-private，不可调用）；实现 `FileWriterFactory<Record>`；两组 equality 参数须同时设置 | §4.6.1、§4.6.2 的 `fileWriterFactory` |
| `data/src/main/java/org/apache/iceberg/data/InternalRecordWrapper.java` | 33–89 | 将 `GenericRecord` 转为 Iceberg 内部表示的 `StructLike`（处理 `LocalDate`/`LocalTime`/`LocalDateTime`/`OffsetDateTime`/`TimestampNano`/定长 `byte[]`） | §4.5、§4.6.1、§4.6.2 |
| `core/src/main/java/org/apache/iceberg/data/GenericRecord.java` | 50、106–116 | `create(Schema)`、`getField`、`setField` | §4.5 |
| `core/src/main/java/org/apache/iceberg/TableUtil.java` | 27、64 | `formatVersion(Table)`、`supportsRowLineage(Table)` | `TableHandle.formatVersion()` |
| `api/src/main/java/org/apache/iceberg/Schema.java` | 163–204 | `validateIdentifierField`：主键列必须为 `required`、基本类型且非 `float`/`double` | §4.4、§11.1、`TapSchemaMapper` |

#### 22.4 Iceberg：表 API 与提交语义

| 路径 | 行号 | 内容 | 本 Spec 对应 |
| --- | --- | --- | --- |
| `api/src/main/java/org/apache/iceberg/Table.java` | 42、145、174、188、203 | `refresh`、`properties`、`snapshots`、`updateSchema`、`updateProperties` | §4.4 |
| 同上 | 224、270、289 | `newAppend`、`newRowDelta`、`newDelete` | §4.7、§11.3 |
| `api/src/main/java/org/apache/iceberg/AppendFiles.java` | 37、59 | `appendFile(DataFile)`、`appendManifest(ManifestFile)` | 只用 `appendFile` |
| `api/src/main/java/org/apache/iceberg/RowDelta.java` | 39、47 | `addRows(DataFile)`、`addDeletes(DeleteFile)` | `CommitPlanner` |
| 同上 | 80、104、117、147、163 | `validateFromSnapshot`、`validateDataFilesExist`、`validateDeletedFiles`、`validateNoConflictingDataFiles/DeleteFiles` | 明确**不调用**，理由见 §4.7 |
| `api/src/main/java/org/apache/iceberg/DeleteFiles.java` | 34、75 | `deleteFromRowFilter(Expression)`（全版本清表统一使用 `Expressions.alwaysTrue()`；不存在 `deleteFromTable`） | §11.3 |
| `core/src/main/java/org/apache/iceberg/SnapshotProducer.java` | 484–560 | `commit()`：`Tasks` 重试循环、只对 `CommitFailedException` 重试、原样抛出 `CommitStateUnknownException`、失败时 `cleanAll` | §4.7 异常映射、§9.5 |
| 同上 | 540、610–615 | 失败路径 `cleanAll` → `cleanUncommitted(空集)`：只清 manifest，不清数据文件 | §4.7 末段、§9.4 R3 |
| `core/src/main/java/org/apache/iceberg/TableProperties.java` | 89–99 | `commit.retry.num-retries`（默认 4）、`commit.retry.total-timeout-ms`（默认 30 分钟） | §4.7 |
| 同上 | 326–333 | `write.metadata.previous-versions-max`（默认 100）、`write.metadata.delete-after-commit.enabled`（默认 false） | §11.1 表属性 |
| `core/src/main/java/org/apache/iceberg/TableMetadata.java` | 57–61 | 默认格式版本 2；row lineage 最低 V3；已出现 V4 常量 | §11.1、§7 |
| `api/src/main/java/org/apache/iceberg/exceptions/CommitStateUnknownException.java` | 全文 | 提交结果未知 | `OUTCOME_UNKNOWN` |

#### 22.5 Iceberg：Catalog

| 路径 | 行号 | 内容 | 本 Spec 对应 |
| --- | --- | --- | --- |
| `core/src/main/java/org/apache/iceberg/CachingCatalog.java` | 46–58 | 仅实现 `Catalog`，**未实现** `SupportsNamespaces` 与 `Closeable` | §4.3 `CatalogHandle` |
| `core/src/main/java/org/apache/iceberg/hadoop/HadoopCatalog.java` | 76–103、230、249、280、382 | 原子 rename 前提注释、`initialize`、创建 `HadoopTableOperations`、`dropTable(purge)`、`createNamespace`、`close` | `HadoopCatalogProvider`、§10.2 |
| `core/src/main/java/org/apache/iceberg/hadoop/HadoopTableOperations.java` | 131 起 | `commit`：写临时文件后 rename，第 379 行是 rename 结果判定 | §4.3 原子性来源 |
| `hive-metastore/src/main/java/org/apache/iceberg/hive/HiveCatalog.java` | 81、108、243、529、744、877 | `initialize`、`dropTable`、`createNamespace`、创建 `HiveTableOperations`、`close` | `HiveCatalogProvider` |
| `hive-metastore/src/main/java/org/apache/iceberg/hive/HiveTableOperations.java` | 254–407 | `commit`：先取 Hive 锁，再 AlterTable；分别抛 `CommitFailedException` 与 `CommitStateUnknownException` | `HiveCatalogProvider`、§4.7 |

#### 22.6 本仓库（Tapdata 引擎用法与既有模式）

路径相对 `connectors/paimon-plus-connector/src/main/java/io/tapdata/connector/paimon/`。

| 路径 | 行号 | 内容 | 本 Spec 对应 |
| --- | --- | --- | --- |
| `PaimonConnector.java` | 200–206 | 目标能力注册：`writeRecord`、`createTableV2`、`clearTable`、`processControl`、`afterInitialSync` | §5 |
| 同上 | 511、662 | `afterInitialSync`、`processControl` 的入口形态 | §12、§6 |
| `service/PaimonService.java` | 1107 起 | `writeRecords`：取表锁 → 批次校验 → 写入 → 判定是否提交 | `IcebergService` |
| 同上 | 1541–1580 | `executeCallbacks`：提交成功后按保留顺序逐个调用位点回调，回调失败记为粘性失败 | §9.1、§9.3 第 5 步 |
| 同上 | 1613 | `recordStickyFailure` | §9.5 |
| `commit/PaimonCommitStateStore.java` | 61–110 | `bind`：`putIfAbsent` 取提交者 ID，与表内同用户最新快照对账后取大 | §4.8、§9.4 R1/R2 |
| 同上 | 112 起 | `save`：校验提交者未变、序号未倒退，写后读回核对 | §4.8 |
| `commit/PaimonMicroBatchCoordinator.java` | 27、42、50、242 | 微批协调器：`acceptInitial`、`acceptCdc`、`registerHeartbeat` | §4.9 |
| `schema/PaimonRowKindField.java` | 全文 | 把操作类型写入配置的 rowkind 字段 | §8 标记列的同类做法 |

#### 22.7 官方文档

| 文档 | 地址 | 用到的内容 |
| --- | --- | --- |
| Flink Writes | `https://iceberg.apache.org/docs/latest/flink-writes/` | upsert 只支持 V2；分区字段来源列必须在 equality 字段中；流式作业依赖快照摘要记录已提交 checkpoint |
| Reliability | `https://iceberg.apache.org/docs/latest/reliability/` | 快照、原子提交、乐观并发与重试校验 |
| Evolution | `https://iceberg.apache.org/docs/latest/evolution/` | schema 更新是纯元数据操作、列以 ID 追踪 |
