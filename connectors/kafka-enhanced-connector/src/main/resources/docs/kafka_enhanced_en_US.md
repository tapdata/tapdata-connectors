# Kafka Enhanced Connector

## Numeric output rule (Attunity compatible)

The option **Numeric output rule** is available on a target node when the structural mode is
*Standard JSON structure*.

- **Default rule**: existing output, numeric values are JSON numbers.
- **Attunity compatible**: follows the Qlik Replicate (Attunity) JSON convention.

### Type mapping

| Source type | JSON type | Requirement |
|---|---|---|
| TINYINT / SMALLINT / INT / BIGINT | number | keep integer text, no float conversion |
| DECIMAL(p,s) / NUMERIC(p,s) | string | keep source scale and trailing zeros, no scientific notation, no implicit rounding |
| MONEY / SMALLMONEY | string | (19,4) and (10,4) respectively |
| REAL / FLOAT | number | Attunity declared precision: REAL 7 digits, FLOAT 14 significant digits, unquoted |
| BIT | boolean | unchanged |
| text / date / binary | unchanged | numeric-looking text stays a string (`"0042"`) |
| explicit NULL | `null` | never the string `"null"` |
| columns missing from the event | absent | never filled with null |

### Compatibility impact

- Downstream consumers must parse decimal/money fields as strings.
- Only messages written after the switch are affected; historical messages are not rewritten and a
  topic may temporarily contain both shapes.
- Tasks without the option and all other structural modes keep the previous behavior.

### Switching and rollback

1. Copy the task to an isolated topic and validate with the real consumer;
2. Stop the task, change **Numeric output rule**, save and resume;
3. Record the switch offset for reconciliation;
4. Rollback: switch back to *Default rule* and resume.

### Error handling

A record is rejected (and routed into the existing write error flow) when the source metadata is
missing, the value type conflicts with the column model, rounding would be required, or the value
overflows the declared precision. The error message contains task, table, field, source type,
precision, scale and reason, but **no business values**.

A rule record is emitted per table/model version:

```
[attunity-number-rule] task=... {"table":"orders","model":"...","rules":[{"field":"amount","pureDataType":"money","precision":19,"scale":4,"action":"STRING"}]}
```
