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

用例只对自己的单 Tablet 表关闭自动合并。首个分片成功后，第二个分片因版本超限被拒绝。恢复用例检查两次退避和请求体，触发该 Tablet 的累计合并，再核对同键写入顺序、并行表请求次数和唯一断点。另两例保持拒绝，分别检查重试耗尽时保留原始错误、停止后取消重试，均不得回调断点。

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
