# Kafka Enhanced connector integration coverage

Updated: 2026-12-10

`AttunityNumberRuleIT` invokes the connector API against a real Kafka cluster. Unlike unit tests it
exercises the full path **target `writeRecord` → Kafka → source `batchRead`** (write serialization and
read deserialization), and separately asserts raw message bytes where the numeric text itself is the
contract (no JSON/JS normalization in between).

## Infrastructure

Broker resolution order (any one is enough):

1. `-Dconnector.it.kafka.brokers=host:port`
2. environment variable `CONNECTOR_IT_KAFKA_BROKERS`
3. DBForge lease (`-Dconnector.it.dbforge.endpoint...`), same convention as the Kafka DDL IT
4. `src/it/resources/config/kafka-connection.json` → `clusterURI`

Run only this suite:

```bash
mvn -o -pl connectors/kafka-enhanced-connector -am verify -DskipITs=false \
    -Dit.test=AttunityNumberRuleIT -DfailIfNoTests=false \
    -Dconnector.it.kafka.brokers=localhost:19092
```

Each test creates a unique topic, writes through the connector, reads back through the connector,
then deletes the topic. The rule-switch case keeps the topic to prove historical messages are not
rewritten.

## Coverage

| # | Category | Test | What is verified |
|---|---|---|---|
| 1 | Target full types | `should_round_trip_attunity_numeric_matrix` | 20 rows: `DECIMAL(19,0)`/`MONEY`/`DECIMAL(18,5)`/`DECIMAL(38,18)` come back as fixed-point strings; `DOUBLE` and `BIGINT` stay numbers; raw bytes contain no scientific notation |
| 2 | Basic target / regression | `should_keep_default_numeric_output_for_existing_tasks` | With `DEFAULT` rule the same columns come back as numbers (existing task behavior unchanged) |
| 3 | Boundary values | `should_preserve_integer_boundaries` | `2^53+1`, `BIGINT MAX`, `INT MIN` round-trip bit-exact; raw text matches digit-for-digit |
| 4 | Key and routing | `should_preserve_key_and_partition_for_decimal_primary_key` | Body `order_no` is `"42"` while the message key stays `{"order_no":42}`; partition routing unchanged |
| 5 | Error handling | `should_reject_unconvertible_rows_and_continue` | Rounding-required row is rejected into `WriteListResult.errorMap`; sibling row is stored; error text carries no business value |
| 6 | DML mirror | `should_round_trip_insert_update_delete` | INSERT/UPDATE/DELETE `before`/`after` all follow the same numeric rule after read-back |
| 7 | Rule switch | `should_keep_history_when_switching_rule` | Historical message keeps numeric form after switching to `ATTUNITY`; the new message is a string |
| 8 | Same value, different types | `should_keep_same_value_different_types` | `BIGINT 42`, `DECIMAL(19,0) 42` and `VARCHAR '0042'` in one batch come back as `42`, `"42"`, `"0042"` |
| 9 | Extremes and negatives | `should_handle_extreme_and_negative_decimals` | Negative/zero values, `DECIMAL(38,38)`, `MONEY`/`SMALLMONEY` boundaries |
| 10 | BIT and floats | `should_keep_bit_and_float_semantics` | BIT stays boolean; REAL writes `1.1` (not `1.100000023841858`); FLOAT keeps double semantics |
| 11 | All rejection reasons | `should_reject_all_unconvertible_cases` | `metadata_missing` / `type_conflict` / `rounding_required` / `precision_overflow` all rejected, nothing written, `task=` present, no business values |
| 12 | Cross-table same field | `should_handle_cross_table_same_field_name` | `amount` is a string in a DECIMAL table and a number in a BIGINT table |
| 13 | Envelope stability | `should_keep_envelope_structure_between_modes` | DEFAULT vs ATTUNITY messages have identical envelope/field sets; only the numeric JSON type differs |
| 14 | Rule record | `should_expose_rule_record` | `[attunity-number-rule]` log line carries `task=`, `table`, `field`, `action=STRING` |

## Notes

- The suite drives `ConnectorFunctions#getWriteRecordFunction` / `getBatchReadFunction` after
  `KafkaEnhancedCoreConnector#init`, i.e. the same entry points the engine uses.
- `src/it/java` and `src/it/resources` are wired through `build-helper-maven-plugin`; failsafe is
  enabled with `-DskipITs=false`.
- The module also contains the pre-existing `KafkaEnhancedDdlIT`, which additionally requires
  `CONNECTOR_IT_KAFKA_REGISTRY`; select this suite explicitly with `-Dit.test` when only the numeric
  rule is under test.
