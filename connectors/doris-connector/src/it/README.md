# Doris 目标写入集成测试

`DorisConnectorIT` 继承共享的 `ConnectorIT`。用例通过 PDK 注册的函数操作真实 Doris，用独立 JDBC 连接核对结果。Maven Failsafe 在 `verify` 阶段执行。普通 `test` 不会运行这些用例。

## 运行

使用 JDK 17、Maven、可解析的 `io.tapdata:tapdata-connector-it:1.0-SNAPSHOT` 和专用 Doris 测试库。账号需要在该库内建表、查询、导入、清空和删表。每个用例使用随机表名，清理范围仅限本次创建的表。默认连接配置见 [doris-connection.json](resources/config/doris-connection.json)。可用 `CONNECTOR_IT_HOST`、`CONNECTOR_IT_PORT`、`CONNECTOR_IT_DATABASE`、`CONNECTOR_IT_USER`、`CONNECTOR_IT_PASSWORD`、`CONNECTOR_IT_DORISHTTP` 覆盖。请通过运行环境覆盖测试库凭据。

在本机启动一次性测试库的示例如下。等待 `SHOW BACKENDS` 返回在线节点后再执行 Maven。容器内 BE 的重定向地址可能无法从宿主机访问，示例直接使用映射的 BE 端口。连接远程测试库时可填写测试进程能访问的 FE 地址及端口，须确保重定向到的 BE 同样可达。

```bash
docker run -d --rm --name tap-doris-it -p 127.0.0.1:19030:9030 \
  -p 127.0.0.1:18040:8040 apache/doris:all-in-one-4.1.5
docker exec tap-doris-it mysql -uroot -h127.0.0.1 -P9030 \
  -e 'CREATE DATABASE IF NOT EXISTS tap_doris_it; SHOW BACKENDS;'
export CONNECTOR_IT_PORT=19030 CONNECTOR_IT_DORISHTTP=127.0.0.1:18040
```

从 `tapdata-connectors` 仓库根目录运行。与 MySQL 相同，显式设置 `-DskipITs=false` 启用 IT。下方命令限制上游依赖模块的单元测试选择，保留 Doris 自身的回归测试。报告位于 `connectors/doris-connector/target/failsafe-reports/`。

```bash
mvn -pl connectors/doris-connector -am verify -DskipITs=false -Djacoco.skip=true \
  '-Dtest=Doris*Test*,BenchTest,DiscoverSchemaTest,ConnectionTestTest,MessageSerializerTest*,StreamLoadRedirectTest,RecordStreamInterruptTest,HttpUtilTest,TemporalPrecisionTest' \
  -Dsurefire.failIfNoSpecifiedTests=false -DfailIfNoTests=false -Dit.test=DorisConnectorIT
```

单独验证串行异步合批时，将最后一个参数换成 `-Dit.test=DorisConnectorIT#should_batch_490_serial_calls_and_confirm_only_after_the_last_table`。使用上面的一次性容器时，测试完成后执行 `docker stop tap-doris-it`。

## 热点主键与部分更新

使用 `-Dit.test=DorisConnectorIT#should_plan_hot_keys_preserving_nulls_omissions_and_offsets` 单独运行。内存和磁盘模式各写 10 个主键，每个键依次更新 c1、c2、c2。网关应收到 3 次请求，最终只确认位置 30。独立查询校验最后一次 c2 的值（包括显式 NULL）和未传列 keep_v。

在真实任务里，按任务、表和时间窗口对照 `DorisAsyncWriter` 的两条日志。记录 `partsBeforeCompact`、`partsAfterCompact` 和完成日志中的 `loads`。前两项统计规划前后的分片，最后一项包含因 BE 大小限制被拒绝的请求和重新拆分后的请求。`columnChanges` 仍统计原始字段集合切换次数。可用 Doris 中相同表和时段的事务记录交叉核对成功提交数。

单表热点回归使用 220 个独立主键，每键插入一次后更新 24 次。在同一窗口、主键可验证、各请求未超容量时，5,500 条事件应按同键顺序分成 25 次请求。停机造数后从原断点启动，先等待窗口完成再核对最终值。再次停启且不造数时检查是否有额外提交。

带重复插入的回归用例是 `DorisConnectorIT#should_schedule_repeated_inserts_in_order_before_acknowledging`。三个键分别写入 5、7、5 条事件，中间的键在第一次更新后再次插入。网关逐请求核对每个键的历史，并在第 7 次请求转发前验证断点尚未确认。放行后核对最终值、保留列和唯一回调。

同一窗口的 `greedyLoads` 是第一轮调度的预计请求数，`savedLoads` 是第二轮减少的请求数。第二轮仅在有机会减少请求时运行。它按每个主键尚未执行的事件数选择下一组列，只从每个键取出当前首条事件。候选方案无法减少请求时保留第一轮结果。对比不同负载时，应区分预计请求数、实际尝试次数和成功提交数。

### 删除与同键重插

`should_batch_deletes_and_reinsert_only_after_the_delete_is_visible` 在磁盘和内存模式下各写入 24 个主键，每个键按插入、更新、删除、重插、更新的顺序写入，偶数键最后再删除。132 条事件应产生 6 次请求。第 4 次请求转发前，独立查询必须查不到这组键，且断点尚未确认。完成后仅保留 12 个奇数键，逐个校验重插值、更新值和唯一断点回调。

`should_replay_unconfirmed_deletes_after_stopping_before_reinsert` 使用完整删除前镜像。在删除已提交、重插仍被阻塞时停止写入端，验证没有提前确认断点。新实例重放同一窗口后，核对 10 个主键及显式空值。

使用真实同步任务做对照时，先检查处理节点是否把删除改写为更新。若使用逻辑删除，需另行核对删除标记。逻辑删除的请求数只能反映更新事件的合批效果。

### 如何解读合批诊断

按表和窗口读取异步规划及写入完成日志。指标只统计本窗口，日志不包含主键值或字段名。

| 指标 | 口径 |
|---|---|
| `distinctKeys` | 窗口内不同主键的数量 |
| `maxEventsPerKey` | 单个主键最多收到多少条事件 |
| `maxEventsPerKeyAndColumns` | 按写入字段集合首次出现的顺序，列出每组中单个主键的最大事件数。只展示前 16 组，后续组仍计入下限 |
| `lowerBoundLoads` | 各组最大值之和。同一个请求使用一组列，每个主键最多出现一次。列的先后依赖和容量约束可能使下限无法达到 |
| `actualLoads` | 与原有 `loads` 相同，统计完成窗口中实际向 Stream Load 提交的次数，包括因 BE 大小限制被拒绝的请求 |
| `optimizationGap` | 实际次数减去下限。差值为 0 表示已达下限，正值不代表一定能省下这些请求 |
| `planGap` | 规划请求数 `partsAfterCompact` 减去下限 |
| `extraAttempts` | 实际次数减去规划请求数，反映按 BE 大小限制重新切分产生的额外请求 |

例如某窗口包含 100 个主键，最长主键有 39 条事件，两组列分别为 `[2,38]`。下限为 40 次，若计划和实际都为 40 次，三个差值均为 0。未能验证主键、窗口包含不同写入结构或写入模式不支持按主键调度时，无法可靠计算的数值显示为 `-1`，分组明细显示为 `NA`。单行且可提取主键时可直接得出下限 1，无需查询表结构。

## E-235 实库回归

普通 IT 会验证内存和磁盘下的 VARCHAR 单主键合批及冲突顺序。真实 E-235 用例仅在显式开启时运行，要求上述独立单 BE 容器、直连本机 BE、空闲测试库及手动 Compaction 权限。请单独运行，避免低版本上限影响其他用例。以下命令仅用于新建的专用容器。

```bash
export CONNECTOR_IT_HOST=127.0.0.1 CONNECTOR_IT_DATABASE=tap_doris_it
export CONNECTOR_IT_PORT=19030 CONNECTOR_IT_DORISHTTP=127.0.0.1:18040
export CONNECTOR_IT_USER=root CONNECTOR_IT_PASSWORD=''
curl -fsS -X POST 'http://127.0.0.1:18040/api/update_config?max_tablet_version_num=6'
DORIS_IT_E235=true mvn -pl connectors/doris-connector -am verify -DskipITs=false -Djacoco.skip=true \
  -Dtest=DorisImportTest,DorisAsyncWriterTest -Dsurefire.failIfNoSpecifiedTests=false \
  -DfailIfNoTests=false '-Dit.test=DorisConnectorIT#should_*version_limit*'
docker stop tap-doris-it
```

用例分别使用内存和磁盘缓存，只对测试表关闭自动合并。同一主键的三个更新中，第一个成功，第二个因版本超限被拒绝。检查连接器只发出两次请求，写入和后续心跳都抛出同一个 `DorisTabletVersionLimitException`，并且不确认断点。随后触发该 Tablet 的累计合并，重建目标实例并按原顺序重放三个更新，核对 Unique Key 表的最终值、未修改列和断点。

单元测试通过本地 HTTP 服务模拟响应。`pdkRetryWarningIncludesTabletVersionLimitAndOriginalResponse` 检查 PDK 重试告警是否同时包含具体异常类型和完整的 Doris 响应。`publishTimeoutConfirmsOffsetWithoutResending` 检查 Doris 明确返回 `Publish Timeout` 后，连接器正常确认断点且不重发。网络读取超时不属于该状态。

这里由用例模拟从上一个已确认断点恢复。引擎实际重试仍需验证失败心跳不会推进持久化断点，并且恢复覆盖全部未确认数据。重复调用已失败的异步写入实例会继续抛错。重放可能再次提交已成功的分片，追加写入或累加聚合需要单独验证幂等性。

## 覆盖范围

| 场景 | 核验内容 |
|---|---|
| 共享目标用例 | 插入、更新、删除、清空和删表。共享框架中其余测试由 TargetCases 排除 |
| 异步串行写入 | 49 表轮转 10 次，每次只交付一行带 CDC 信息的完整更新。暂停末表时必须有 490 次接收通知、49 次请求和零断点回调。放行后仅确认位置 490，逐列核对全部行 |
| 上传期间继续收数 | 阻塞 A 表首个请求，验证 B 表已独立发出请求，下一窗口可接收。放行后依次确认 3 和 4，核对 A 表同键跨列更新的最终值。 |
| 登记前阻塞 | 先让位置 200 的表写入并查到实值，位置 100 的表延后交付。没有有序分派证明时不得单凭已到达数据确认。收到控制位置 200 且早表导入成功后才确认 |
| 异步失败和停止 | 阻塞 PUT 后分别删表使 Doris 拒绝导入、停止连接器。两种情况均要求零确认。失败后继续写入或提交控制位置必须抛错 |
| 49 表部分更新 | 每张表一次调用，10 个不同 BIGINT 主键交替更新 c1、c2。每表恰好两次导入、一次结果通知，逐行核对传入列、未传列和保留字段 |
| 同步兼容路径 | `should_measure_serial_and_overlapping_full_rows_on_49_tables` 使用无阶段标记的事件，先串行轮转 490 次，再用 10 个线程分别按表同步、独立推进。每轮逐行对账，报告实际请求数及耗时 |
| 异步进程异常退出 | 子进程按 10 次调用写入，网关拦住合并后的请求时强制结束子进程。确认没有收到断点，随后新实例重放，核对 10 个键与唯一的目标请求。 |
| 合并请求异常 | 观察到多行 JSON 后再拒绝请求、关停连接器或强杀独立写入 JVM。停止和强杀后重新投递，核对全部 10 个键及列值 |
| 重复键和单行调用 | 同键的 c1、c2、c1 保持顺序并发出三次请求。十次单行调用分别导入 |
| 超限单行 | 在 1 KiB 预算下，12,000 字符的大行和前后两条小行分别导入，逐行检查内容 |
| 第二组拒绝 | 首组可见后暂停第二组，确认调用尚未返回。删除测试表后放行，检查真实 Doris 拒绝且无成功结果 |
| 停止和强杀 | 第二组暂停时分别停止连接器、强杀独立写入 JVM。新连接器重放完整调用，核对两组和未更新列 |

`StreamLoadGate` 只计数、暂停和重定向 PUT。每次成功都需要真实 Doris 的响应，数据由独立 JDBC 连接核对。IT 直接调用 PDK，使用显式控制事件验证回调时机。同步兼容用例遇到任何断点回调都会失败。强杀独立 JVM 的用例由测试程序重放未完成的调用。真实 TM 验收另行核对引擎分派、已保存断点和恢复续读位置。
