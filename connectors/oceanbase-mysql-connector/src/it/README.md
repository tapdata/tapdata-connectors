# OceanBase MySQL source DDL integration tests

`OceanbaseConnectorIT` enables the shared composite ADD, ADD → DML → DROP → DML, and ADD → rename → DROP followed by DML regressions. The composite case checks both new-field events and a subsequent row containing both added fields; the interleaving case inserts without waiting for CDC between DDL steps and verifies delivery order and field values.

The native reader advances its private decoding schema from ordered DDL events, so these tests do not require the engine to refresh the shared table map.

Use JDK 17 and the shared framework containing the source DDL hooks (tapdata-it PR #16/#17). Connection settings come from `src/it/resources/config/oceanbase-mysql-connection.json`, explicit `connector.it.*` overrides, or a DBForge lease. Native CDC requires a compatible libobcdc/server pair and reachable observer SQL/RPC endpoints. See [the source DDL test matrix](../../../source-ddl-it-support/README.md) for the targeted command.

## OceanBase MySQL regression runs

Run from the connector directory with JDK 17. Select the exact assembled delivery JAR with
`-Dob.mysql.jar` to exercise the connection-test manifest and both bundled architectures.
The package test is disabled when that property is absent. The other local cases use
a loopback gRPC server, helper subprocesses, the Maven runtime resources and the ordered CDC reader.

```sh
mvn test-compile failsafe:integration-test failsafe:verify -DskipITs=false -DskipTests=false \
  -Dit.test=OceanbaseTransportIT,OceanbaseNativeReaderLifecycleIT,OceanbaseCommentedDdlIT,OceanbasePackageIT \
  -Dob.mysql.jar=/absolute/path/to/connector.jar
```

Use an isolated OceanBase MySQL test database with native CDC enabled and full row images.
The following cases create temporary tables, check both partition read entry points, and
verify CDC values and schema changes using the connector callback. Use a non-UTC database
timezone to exercise the historical DATETIME offset error.

```sh
mvn test-compile failsafe:integration-test failsafe:verify -DskipITs=false -DskipTests=false \
  '-Dit.test=OceanbaseConnectorIT#should_stream_utf8_binary_empty_null_and_datetime+should_capture_commented_ddl_and_following_insert+should_propagate_partition_consumer_failure_to_batch_caller+should_decode_rows_after_commented_mixed_alter_in_source_order'
```
