# Attunity golden corpus

本目录存放"以真实 Qlik Replicate 采集、并被冻结为回归基准"的数值语料。
**不要在未标注来源的情况下手写语料**——语料必须来自真实采集，否则回归失去意义。

## 文件

| 文件 | 说明 |
|---|---|
| `meta.json` | 采集元数据（必填） |
| `*.jsonl` | 每个 case 一行，由真实采集转换而来 |

### meta.json

```json
{
  "qlik_version": "2023.11.0.123",
  "message_format": "JSON",
  "source": "SQL Server 2019 (mcr.microsoft.com/mssql/server:2019-latest)",
  "captured_at": "2026-12-xxTxx:xx:xxZ",
  "task_export_sha256": "…",
  "ddl_script": "orders_numeric_matrix.sql",
  "dml_script": "orders_numeric_matrix_data.sql"
}
```

### case 行格式

```json
{
  "case": "decimal_19_0_value_42",
  "operation": "INSERT",
  "fields": [
    {"name": "quantity", "pureDataType": "decimal", "precision": 19, "scale": 0}
  ],
  "source": {"quantity": "42"},
  "expected": {
    "quantity": {"type": "string", "text": "42"}
  }
}
```

- `fields`：参与该 case 的列模型（用于构造 `TapTable`）。`pureDataType/precision/scale`
  与生产链路一致；整数/浮点列同样列出。
- `source`：源端值。定点/货币用十进制字符串表示（保留源 scale），整数用十进制文本，
  浮点用 Java `Double.toString` 形式，null 用 JSON null。
- `expected`：Attunity 实际输出的 JSON 形态：
  - `type`：`number` / `string` / `null` / `boolean`
  - `text`：该字段在消息体中的**原始文本**（字符串含引号内的内容；数字为字面量）

## 生成流程

1. 在真实 Qlik Replicate 环境按 `doc/attunity/05-attunity-verification.md` 跑矩阵表；
2. `python3 src/it/tools/capture_kafka.py --brokers … --topic …-attunity --out attunity.jsonl`
3. 将采集结果转换为 case（保留原始类型与文本，见上）；
4. 放入本目录，`meta.json` 记录版本与脚本哈希；
5. 后续由 `AttunityGoldenCorpusIT` 回放：构造 `TapTable` → `writeRecord` → 断言每个字段的
   `type` 与 `text`，无需再连 Attunity。

## 注意

- 语料只覆盖业务字段（`data`/`beforeData`），不包含 headers 时间戳等易变字段；
- `DECIMAL(38,38)`、`2^53+1`、负零、极小值等边界必须来自真实输出，不能按文档推断；
- Qlik 版本升级后重新采集并更新 `meta.json`，旧语料保留在版本化子目录中。
