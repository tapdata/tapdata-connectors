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

测试结束后执行 `docker stop tap-doris-it`。若还要运行下方版本超限用例，请先完成普通 IT，再单独调低临时实例的版本上限。

## 写入与断点

引擎提供 `flush_offset_callback` 时，同一目标的所有引擎线程按表共享跨批次缓存。同一张表按序提交，不同表可以由不同引擎线程同时提交。大小达到 `flushSizeMB` 时由写入线程同步提交，等待达到 `flushTimeoutSeconds` 时由该目标共用的定时线程同步提交。一次刷新直接执行 Stream Load，连接器没有单独的上传线程池。默认使用临时文件，`asyncCacheMode=memory` 可改用内存。每分钟限流由同一目标的所有表共享。

- 写入结果统计缓存接收的事件数。心跳位点覆盖的所有批次都成功后，连接器才回调该位点。DDL 前和正常停止时会刷新剩余数据。
- 定时刷新失败时保留原始异常和未完成的请求，后续 `writeRecord` 抛出该异常。定时器和引擎使用相同的重试判断。可重试时，定时线程下一周期从失败请求继续，成功后清除对应异常。引擎按任务配置重试被拒绝的写入调用。不可重试时，取消该窗口的定时任务，保留未确认的断点，DDL 和停止时也不重发。
- 没有断点回调时走同步写入，每次调用等待全部请求返回。可重叠的同表单行请求仍可合批，各调用方共同等待结果。
- 两条路径共用 Doris 合批逻辑。可验证主键的 JSON 部分更新允许独立键合批，同键操作按原序提交。`keepLastSameColumnUpdate` 默认关闭，开启后仅对列集合相同、通过物理主键和更新语义校验的纯 UPDATE 批次生效。

`StreamLoadGate` 记录、阻塞或转发请求，成功响应来自实际 Doris。测试通过独立 JDBC 连接核对最终数据。

| 场景 | 核验内容 |
|---|---|
| 热点键 | 每键依次写 c1、c2、c2，10 个键共 3 个请求。核对显式 NULL、未传列及最后值 |
| 删除与重插 | 24 个键共 132 个事件，6 次请求。第 4 次请求发出前确认上一轮删除已生效，最终保留 12 个奇数键 |
| 重复插入 | 3 个键分别写 5、7、5 条事件，逐请求核对每个键的历史和最终值 |
| 49 表并发 | 先串行轮转，再由 10 个线程写带 CDC 标记的事件。分别测试独立表对象和共享表对象，核对实际请求数与数据 |
| 部分失败和进程退出 | 第二组暂停时检查尚未成功返回。验证拒绝、停止、进程退出后重放，核对两组及保留列 |

## E-235 实库回归

仅对专用本机单 BE 实例执行。该用例需要手动 Compaction 权限。

```bash
export CONNECTOR_IT_HOST=127.0.0.1 CONNECTOR_IT_DATABASE=tap_doris_it
export CONNECTOR_IT_PORT=19030 CONNECTOR_IT_DORISHTTP=127.0.0.1:18040
export CONNECTOR_IT_USER=root CONNECTOR_IT_PASSWORD=''
curl -fsS -X POST 'http://127.0.0.1:18040/api/update_config?max_tablet_version_num=6'
DORIS_IT_E235=true mvn -pl connectors/doris-connector -am verify -DskipITs=false -Djacoco.skip=true \
  -Dtest=DorisImportTest,DorisSynchronousWriteTest -Dsurefire.failIfNoSpecifiedTests=false \
  -DfailIfNoTests=false '-Dit.test=DorisConnectorIT#should_*version_limit*'
docker stop tap-doris-it
```


两条用例都对同一主键依次更新三次。第一条成功，第二条遇到 E-235。

- 同步路径检查异常中的版本信息，触发累计合并后重放整个调用，核对最终列值。
- 定时路径在第三次 PUT 到达时阻塞请求，验证请求体与第二次一致且尚未回调断点。触发累计合并后放行，检查最后一次更新和断点回调。

端到端验证还应在引擎任务日志中核对 `TARGET_WRITE_RECORD` 的重试次数、异常堆栈及成功记录，并比对失败前后、恢复后的源端位点。单元测试 `pdkRetryWarningIncludesTabletVersionLimitAndOriginalResponse` 验证日志内容，`publishTimeoutSucceedsWithoutResending` 验证 Publish Timeout 保持原有成功语义。
