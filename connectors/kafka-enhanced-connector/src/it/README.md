# Kafka Enhanced connector integration coverage

Updated: 2026-12-11

`src/it` drives the **real kafka_enhanced connector** against a real Kafka cluster. It runs the same
entry points the engine uses (`KafkaEnhancedCoreConnector#init` + `ConnectorFunctions`) instead of
calling internals, so serialization, deserialization, offset handling and DDL paths are all exercised
end to end.

The suite has three parts:

- **General capability coverage** (`io.tapdata.it.kafka`): connection/topic lifecycle, schema
  discovery, full read, incremental read, offsets, writes, schema modes, field DDL, transactions,
  filtering and error handling.
- **Attunity numeric-rule coverage** (`io.tapdata.it.numberrule.AttunityNumberRuleIT`): the existing
  TAP-13399 cases.
- **Registry-based AVRO DDL coverage** (`io.tapdata.it.ddl.KafkaEnhancedDdlIT`): schema evolution
  through a real Schema Registry.

## Test suite at a glance

| Class | Tests | Scope |
|---|---:|---|
| `KafkaEnhancedConnectionIT` | 12 | connectionTest, errorHandle, getTableNames, tableCount, discoverSchema, createTableV2, dropTable, alterTableTTL |
| `KafkaEnhancedReadIT` | 16 | batchCount, batchRead (all offsets forms), streamRead, heartbeat, resume, multi-topic/partition, timestampToStreamOffset, queryByAdvanceFilter, ORIGINAL metadata, large field |
| `KafkaEnhancedWriteIT` | 12 | writeRecord counts, key/partition, null/omitted fields, TapDate/TapTime/TapDateTime, splitUpdatePk, combinePushTopic, acks/compression, event timestamp, invalid topic, unsupported event |
| `KafkaEnhancedSchemaModeIT` | 5 | STANDARD round-trip, CANAL / DEBEZIUM / FLINK_CDC wire format, ORIGINAL round-trip |
| `KafkaEnhancedTopicDdlIT` | 2 | all four field DDL events through the target DDL functions and back through streamRead; DDL/DML order |
| `KafkaEnhancedTransactionIT` | 3 | commit, rollback, transaction spanning multiple writeRecord batches |
| `AttunityNumberRuleIT` | 15 | existing numeric-rule matrix, boundary, key, error and restart cases |
| `KafkaEnhancedDdlIT` | 2 | AVRO composite ADD and ADD → DML → DROP → DML through Schema Registry |
| **Total** | **67** | 65 require only Kafka and 2 also require Schema Registry |

## Fixed scope: registered capability → test

The scope follows `KafkaEnhancedCoreConnector#registerCapabilities` rather than feature guesses.

| Registered function / behavior | Covered by |
|---|---|
| `connectionTest` (host/port + cluster + DDL capabilities) | `KafkaEnhancedConnectionIT#should_pass_connection_test_and_report_ddl_capabilities`, `should_fail_connection_test_for_unreachable_broker` |
| `errorHandle` (retry + re-init hook) | `KafkaEnhancedConnectionIT#should_request_retry_on_error` |
| `getTableNames`, `tableCount` | `KafkaEnhancedConnectionIT#should_list_topics_in_batches_and_skip_internal_topics` |
| `discoverSchema` | `should_discover_schema_from_standard_json_messages`, `..._standard_messages`, `..._original_topic_metadata_schema`, `should_discover_schema_of_empty_topic_without_error`, `should_discover_multiple_topics_in_one_call` |
| `createTableV2` | `should_create_topic_with_configured_partitions_and_reuse_it` |
| `dropTable` | `should_drop_topic_and_ignore_unknown_topic` |
| `alterTableTTL` | `should_alter_topic_retention_and_reset_to_infinite` |
| `writeRecord` INSERT/UPDATE/DELETE + counts | `KafkaEnhancedWriteIT#should_write_insert_update_delete_and_report_counts` |
| key and partition routing | `should_write_key_and_partition_from_primary_key`, `should_write_without_key_when_table_has_no_primary_key` |
| null vs missing semantics | `should_preserve_explicit_null_and_omit_missing_fields` |
| TapValue codecs (date/time/datetime) | `should_write_tap_date_time_values` |
| `splitUpdatePk` | `should_split_primary_key_update_into_delete_and_insert`, `should_keep_update_message_when_split_disabled` |
| `combinePushTopic` placeholders | `should_write_with_combined_topic_placeholders` |
| acks/compression/idempotence config | `should_apply_acks_and_compression_configuration` |
| event time → record timestamp | `should_preserve_event_time_as_record_timestamp` |
| write error propagation | `should_reject_unsupported_event_type`, `should_reject_invalid_topic_name` |
| `batchCount` | `KafkaEnhancedReadIT#should_batch_count_and_read_all_inserted_rows`, `should_batch_read_empty_topic`, `should_batch_read_across_multiple_partitions` |
| `batchRead` (null / `KafkaTopicOffset` / `List<Long>` / timestamp offsets) | `should_batch_count_and_read_all_inserted_rows`, `should_batch_read_resume_from_partition_offset`, `should_batch_read_accept_legacy_list_offset`, `should_batch_read_from_timestamp_offset` |
| `streamRead` (heartbeat, incremental, resume) | `should_stream_read_incremental_with_heartbeat_and_offset`, `should_stream_read_from_saved_offset_without_duplicates` |
| `streamRead` multi-topic and `Map` offset | `should_stream_read_multiple_topics_at_independent_offsets`, `should_stream_read_accept_map_offset` |
| `streamRead` invalid offset | `should_reject_null_and_malformed_stream_offset` |
| `timestampToStreamOffset` | `should_timestamp_to_stream_offset_skip_old_messages` |
| `queryByAdvanceFilter` | `should_query_original_mode_by_advance_filter`, `should_report_unsupported_advance_filter_in_standard_json_mode` |
| ORIGINAL metadata source | `should_read_original_mode_record_metadata` |
| large field | `should_read_large_message` |
| transaction begin/commit/rollback | `KafkaEnhancedTransactionIT` (all three tests) |
| field DDL (`newField` / `alterName` / `alterAttrs` / `dropField` + `processDDL`) | `KafkaEnhancedTopicDdlIT` (both tests) |
| schema modes | `KafkaEnhancedSchemaModeIT` (all five tests) |

## Acceptance categories mapped from the MySQL suite

| # | MySQL category | Kafka Enhanced equivalent |
|---|---|---|
| 1 | Basic full source | discoverSchema + batchCount/batchRead (ConnectionIT/ReadIT) |
| 2 | Basic incremental source | streamRead, heartbeat, saved offset, timestamp offset |
| 3 | TPCC full source | N/A for Kafka; replaced by multi-partition/multi-topic full read |
| 4 | TPCC incremental source | N/A for Kafka; replaced by multi-topic stream offsets |
| 5 | Basic target | writeRecord INSERT/UPDATE/DELETE, counts, key, partition |
| 6 | TPCC target | N/A for Kafka; replaced by CANAL/DEBEZIUM/FLINK_CDC wire formats |
| 7 | Source and target DDL | `KafkaEnhancedTopicDdlIT` (STANDARD, no registry) + existing `KafkaEnhancedDdlIT` (registry) |
| 8 | Offset reset/resume | `KafkaTopicOffset`, `List<Long>`, timestamp and Map offsets |
| 9 | Full types source | ORIGINAL metadata columns, date/time text contract |
| 10 | Full types target | TapValue mapping, null/missing, 800 000-char field |
| 11 | Transactions | commit / rollback / multi-batch commit |
| 12 | Large fields | 800 000-char field round-trip |

## Infrastructure

Broker resolution order (first configured wins), shared with `AttunityNumberRuleIT`:

1. `-Dconnector.it.kafka.brokers=host:port`
2. environment variable `CONNECTOR_IT_KAFKA_BROKERS`
3. DBForge lease (`-Dconnector.it.dbforge.*`), same convention as the Kafka DDL IT
4. `src/it/resources/config/kafka-connection.json` → `clusterURI`

`src/it/java` and `src/it/resources` are wired through `build-helper-maven-plugin`; failsafe is
enabled with `-DskipITs=false`. `src/it/resources/config/kafka-connection.json` currently points at
`localhost:19092` and `http://127.0.0.1:19081`. The AVRO tests use those defaults when no explicit
endpoint or DBForge lease is configured.

Every general test creates a unique topic (`tap_kafka_it_*`), a real connector instance, and deletes
the topic in `close()`. `AttunityNumberRuleIT` keeps its `tap_number_rule_it_*` prefix. Topics are
created with the harness partition/replica settings (default 1 partition/1 replica; multi-partition
tests pass `partitions(3)`).

### Test harness settings (`KafkaEnhancedITSupport.Options`)

| Option | Meaning |
|---|---|
| `schemaMode` | connection + node `schemaMode` (`STANDARD_JSON`, `STANDARD`, `ORIGINAL`, `CANAL`, `DEBEZIUM`, `FLINK_CDC`) |
| `numberOutputRule` | node `numberOutputRule` (Attunity rule) |
| `keySerialization`, `valueSerialization` | ORIGINAL mode serializer names (`String`, `Binary`, `JsonObject`, …) |
| `acksType`, `compressionType` | producer config |
| `partitions`, `replicas` | topic creation and partition routing |
| `nodeConfig(...)`, `connectionConfig(...)` | arbitrary node/connection extras, including `extParams` |
| `batchMaxDelay`, `maxConcurrentSize` | read batching/concurrency |
| `keepTopicOnClose`, `extraTopics`, `createTopic` | lifecycle control for offset/resume and DDL tests |

## Running

The `-am` flag builds `kafka-enhanced-core` and `source-ddl-it-support` in the reactor. The Maven
examples use offline mode (`-o`) and assume dependencies are cached locally.

### Run all 67 tests

From the repository root, start the dedicated single-node Kafka and Schema Registry and wait for
both health checks. The test stack listens on `127.0.0.1:19092` and `127.0.0.1:19081`.

```bash
docker compose -f connectors/kafka-enhanced-connector/src/it/docker-compose.yml up -d --wait

mvn -o -pl connectors/kafka-enhanced-connector -am verify \
  -DskipITs=false -Djacoco.skip=true
```

Failsafe discovers all eight `*IT` classes when `-Dit.test` is omitted. In IntelliJ IDEA, run
`src/it/java` as JUnit after the same Compose stack is healthy. The JUnit run can use the bundled
connection settings without any Maven `-D` flags.

For an existing cluster, pass `-Dconnector.it.kafka.brokers` and `-Dconnector.it.kafka.registry`
with its endpoints. A single-node broker needs the
transaction-state replication factor and minimum ISR set to `1` for the transaction cases.
Use `docker compose -f connectors/kafka-enhanced-connector/src/it/docker-compose.yml down --volumes`
to remove the local stack and its test data after testing.

### Run selected tests

Run the general suite (no Schema Registry required):

```bash
mvn -o -pl connectors/kafka-enhanced-connector -am verify \
  -DskipITs=false -Djacoco.skip=true \
  -Dconnector.it.kafka.brokers=localhost:29092 \
  -DfailIfNoTests=false \
  -Dit.test='KafkaEnhancedConnectionIT,KafkaEnhancedReadIT,KafkaEnhancedWriteIT,KafkaEnhancedSchemaModeIT,KafkaEnhancedTopicDdlIT,KafkaEnhancedTransactionIT'
```

Run the existing Attunity suite:

```bash
mvn -o -pl connectors/kafka-enhanced-connector -am verify \
  -DskipITs=false -Djacoco.skip=true \
  -Dconnector.it.kafka.brokers=localhost:29092 \
  -DfailIfNoTests=false -Dit.test=AttunityNumberRuleIT
```

Run all 65 broker-only cases in one JVM:

```bash
mvn -o -pl connectors/kafka-enhanced-connector -am verify \
  -DskipITs=false -Djacoco.skip=true \
  -Dconnector.it.kafka.brokers=localhost:29092 \
  -DfailIfNoTests=false \
  -Dit.test='AttunityNumberRuleIT,KafkaEnhancedConnectionIT,KafkaEnhancedReadIT,KafkaEnhancedWriteIT,KafkaEnhancedSchemaModeIT,KafkaEnhancedTopicDdlIT,KafkaEnhancedTransactionIT'
```

Registry-based DDL suite (needs `CONNECTOR_IT_KAFKA_REGISTRY` or a DBForge Kafka lease):

```bash
mvn -o -pl connectors/kafka-enhanced-connector -am verify -DskipITs=false \
  -Djacoco.skip=true -DfailIfNoTests=false \
  -Dconnector.it.kafka.brokers=... -Dconnector.it.kafka.registry=... \
  -Dit.test=KafkaEnhancedDdlIT
```

The AVRO cases require a reachable Schema Registry. When running against the Compose stack, the
bundled broker and Registry settings are sufficient.

## Lab result

The full-suite command ran on 2026-12-14 against the Kafka and Schema Registry 7.5.3 stack above.

```text
Tests run: 67, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

The 2026-12-11 broker-only run against `localhost:29092` passed all 65 selected tests.

## Known limitations observed by this suite

These are connector behaviors the ITs deliberately do **not** paper over:

1. **STANDARD_JSON target field DDL fails.** `StandardJsonSchemaMode#fromTapDDLEvent` returns a
   `byte[]` payload, but the STANDARD_JSON producer uses `StringSerializer`, so `processDDL` throws
   `SerializationException: Can't convert value of class [B ...`. `KafkaEnhancedTopicDdlIT` therefore
   uses `schemaMode=STANDARD` (where the DDL path is bidirectional); the registry-based
   `KafkaEnhancedDdlIT` covers AVRO DDL. This is a real limitation, not a test workaround.
2. **`TapYearValue` serialization is not valid JSON.** `TapYearValueSerializer` writes an `int` via
   `JSONWriter#write(int)`, which was observed to emit a single Unicode character instead of the year.
   Year values are therefore excluded from the TapValue test.
3. **Binary fields are emitted as `x'0AFF00'`** (an invalid JSON string) — the same known issue as
   KI-003 in `doc/attunity/08-known-issues.md`; the suite does not assert binary read-back.
4. **CANAL / DEBEZIUM / FLINK_CDC are target-only.** Their `toTapEvent` intentionally throws
   `UnsupportedOperationException`; the suite verifies their wire shapes only. They are still useful
   as Kafka producers for those ecosystems.
5. **STANDARD_JSON discovery exposes the envelope.** Discovered fields are
   `op, opTs, after, after.id, after.name, after.amount, table, ts`, not only the business columns.
   The test pins this observed behavior; if discovery is changed to unwrap `after`, update the test.
6. **`getTableNames` batches can be one item larger than `batchSize`.** Observed with `batchSize=1`
   returning a 2-topic batch (off-by-one flush condition). The test asserts complete, duplicate-free
   delivery rather than an exact batch size.
7. **Transactions require broker transaction support.** The lab broker is configured with
   `transaction.state.log.replication.factor=1`/`min.isr=1`; a cluster missing these settings cannot
   run `KafkaEnhancedTransactionIT`.

## Attunity numeric-rule coverage (existing, unchanged)

`AttunityNumberRuleIT` exercises **target `writeRecord` → Kafka → source `batchRead`** and asserts raw
bytes where the numeric text itself is the contract.

| # | Test | What is verified |
|---|---|---|
| 1 | `should_round_trip_attunity_numeric_matrix` | 20 rows: `DECIMAL(19,0)`/`MONEY`/`DECIMAL(18,5)`/`DECIMAL(38,18)` come back as fixed-point strings; `DOUBLE`/`BIGINT` stay numbers; no scientific notation |
| 2 | `should_keep_default_numeric_output_for_existing_tasks` | `DEFAULT` rule keeps numeric JSON types |
| 3 | `should_preserve_integer_boundaries` | 2^53+1, `BIGINT MAX`, `INT MIN` bit-exact |
| 4 | `should_preserve_key_and_partition_for_decimal_primary_key` | body becomes a string while the key stays the original JSON value |
| 5 | `should_reject_unconvertible_rows_and_continue` | rounding-required row rejected, sibling row stored |
| 6 | `should_round_trip_insert_update_delete` | INSERT/UPDATE/DELETE before/after follow the same rule |
| 7 | `should_keep_history_when_switching_rule` | historical messages are not rewritten |
| 8 | `should_keep_same_value_different_types` | `BIGINT 42` / `DECIMAL 42` / `VARCHAR "0042"` |
| 9 | `should_handle_extreme_and_negative_decimals` | negatives, zero, `DECIMAL(38,38)`, money boundaries |
| 10 | `should_keep_bit_and_float_semantics` | BIT stays boolean; REAL/FLOAT text follows the rule |
| 11 | `should_reject_all_unconvertible_cases` | all four rejection reasons, nothing written, no business value in errors |
| 12 | `should_handle_cross_table_same_field_name` | same field name follows each table's model |
| 13 | `should_keep_envelope_structure_between_modes` | envelope/key/partition unchanged between DEFAULT and ATTUNITY |
| 14 | `should_keep_rule_stable_after_restart` | a restarted connector produces the same output |
| 15 | `should_expose_rule_record` | `[attunity-number-rule]` log line carries task/table/field/action |

Its infrastructure is unchanged: `KafkaItSupport` owns broker resolution and topic lifecycle; the new
suite reuses `KafkaItSupport#brokers()` and `releaseLease()` so both parts share one configuration
source.

## Notes

- The suite drives `ConnectorFunctions#getWriteRecordFunction`, `getBatchReadFunction`,
  `getStreamReadFunction`, `getTimestampToStreamOffsetFunction`, `getCreateTableV2Function`,
  `getDropTableFunction`, `getAlterTableTTLFunction`, the four field-DDL functions,
  `getQueryByAdvanceFilterFunction` and the three transaction functions.
- Raw-byte consumption uses the Kafka clients directly only to assert the wire format; every
  read-back assertion goes through the connector.
- DBForge leases are released by `@AfterAll` in every new test class, matching
  `AttunityNumberRuleIT`.
- `src/it/README.md` (this file) and `doc/attunity/` share the same rule: operational configuration
  and real results stay in the repository; no hand-written expected bytes are used as a substitute
  for a real broker run.
