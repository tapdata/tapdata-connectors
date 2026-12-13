# Apache Iceberg Target Connector

Tapdata target connector for **Apache Iceberg 1.12.0**, supporting initial sync and continuous CDC writes to **Format Version 1, 2, and 3** tables.

## Requirements

- **Java 17 or higher** (startup and connection test fail with `ICEBERG_JAVA_VERSION_UNSUPPORTED` on Java < 17).
- Target catalog reachable from the Tapdata Engine (`hadoop` FileSystem/HDFS/S3A or `hive` Metastore).

## Configuration

### Connection Configuration

| Field | Required | Default | Description |
| --- | --- | --- | --- |
| `catalogType` | Yes | `hadoop` | `hadoop` (FileSystem / Object Storage) or `hive` (Hive Metastore). |
| `warehouse` | Yes | — | Warehouse URI (`file://`, `hdfs://`, `s3a://`, `s3n://`, `s3://`). |
| `namespace` | No | `default` | Default Iceberg namespace / database. |
| `hiveMetastoreUris` | When `hive` | — | Comma-separated Hive Metastore Thrift URIs (e.g., `thrift://host:9083`). |
| `hiveLockEnabled` | No | `true` | Set to `false` if the Metastore does not support Hive locks. |
| `accessKey` / `secretKey` | Optional | — | Object storage credentials (always redacted from logs and errors). |
| `endpoint` / `region` / `pathStyleAccess` | Optional | `pathStyleAccess=true` | Object storage endpoint, region, and path-style access toggle (`true` for MinIO, `false` for AWS S3 virtual-hosted URLs). |

### Node Configuration

| Field | Default | Description |
| --- | --- | --- |
| `defaultFormatVersion` | `2` | Format version (`1`, `2`, or `3`) for newly created tables. Existing tables keep their current version. |
| `v1OperationField` | `_tapdata_op` | Operation marker column (`I` / `U` / `D`) appended to V1 tables. |
| `v1OperationOrderField` | `_tapdata_op_ts` | Monotonic ordering column (`BIGINT`, `(commitSeq << 24) | rowIndex`) for V1 tables. Empty string disables it. |
| `microBatchMaxRecords` | `5000` | Maximum records per micro-batch commit (`1 .. 16777216`). |
| `commitIntervalMs` | `10000` | Maximum time interval (ms) between commits. |
| `commitTimeoutMs` | `60000` | Upper bound (ms) to wait for a single Iceberg commit. |
| `stopTimeoutSeconds` | `180` | Total non-resettable timeout budget (seconds) for final commit & resource close on stop. |
| `parquetCompressionCodec` | `zstd` | Parquet compression codec (`zstd`, `snappy`, `gzip`, `lz4`, `uncompressed`). |
| `tableProperties` | `{}` | Additional Iceberg table properties applied when creating new tables. |

### Table-Level Configuration

| Field | Description |
| --- | --- |
| `primaryKeys` | Explicit primary key columns (takes precedence over target table identifier fields; falls back to target table and source table PKs when empty). |
| `partitionSpec` | Partition field specs (`identity`, `years`, `months`, `days`, `hours`, `bucket`, `truncate`). |
| `location` | Custom storage location for newly created tables. |

## Write Modes by Format Version

- **V2 & V3**: Initial sync appends Parquet data files. CDC performs primary-key upserts using Equality Delete files (V2) and Puffin Deletion Vectors for same-commit deduplication (V3).
- **V1**: Because Iceberg V1 does not support row-level delete files, all CDC operations (`I`/`U`/`D`) are written as append-only rows tagged with `_tapdata_op` and `_tapdata_op_ts`.

### Reading Latest State from a V1 Table

```sql
WITH ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY id
      ORDER BY _tapdata_op_ts DESC
    ) AS rn
  FROM my_catalog.my_db.my_v1_table
)
SELECT *
FROM ranked
WHERE rn = 1 AND _tapdata_op <> 'D';
```

Replace `id` with your table's primary key column(s), and `_tapdata_op` / `_tapdata_op_ts` if customized.

## Known Limitations

1. **Initial sync does not overwrite existing primary keys**: Initial sync uses pure append writes. Clear or drop the target table before re-running an initial sync to avoid duplicate rows.
2. **Timestamp nanosecond precision**: Newly created tables map timestamps to microsecond precision (`timestamp` / `timestamptz`), truncating sub-microsecond nanoseconds. Pre-existing V3 tables with `timestamp_ns` / `timestamptz_ns` columns preserve full nanosecond precision.
3. **Primary-key updates without `before` image**: If a source `UPDATE` changes primary-key column values without providing a `before` image, the connector cannot delete the old primary-key row (V2/V3) or emit a `D` row for the old key (V1).
4. **Single-writer restriction for `HadoopCatalog` on object storage**: `HadoopCatalog` relies on atomic rename and does not guarantee multi-writer safety on S3 / OSS / COS. Use `HadoopCatalog` on object storage with a single writer only, or use `HiveCatalog` for concurrent writers.
5. **Java 17+ required**: Apache Iceberg 1.12.0 requires JDK 17 or newer.
6. **Unsupported schema-change DDL**: Column-level DDL events (add/drop/rename/alter column) fail the task immediately with `ICEBERG_DDL_UNSUPPORTED`. `CREATE TABLE`, `DROP TABLE`, `CLEAR TABLE`, and `CREATE INDEX` (ignored) are supported.
7. **Partitioned V2/V3 upsert constraint**: For partitioned V2/V3 tables, all partition source columns must be part of the primary key; otherwise task startup fails with `ICEBERG_PARTITION_UPSERT_UNSUPPORTED`.
8. **Format Version 1 CDC delivery is At-Least-Once**: V2 and V3 tables provide end-to-end Exactly-Once via idempotent primary-key upserts. Because V1 tables are append-only and Tapdata source `streamOffset` payloads (e.g., MySQL binlog maps, PostgreSQL offsets, MongoDB resume tokens) do not share a universal total order, V1 replay filtering only suppresses exact-equal or strictly comparable integer scalar offsets; non-comparable opaque offsets emit an `iceberg_replay_filter_bypassed` warning and pass through so no data is ever falsely dropped. The downstream `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY _tapdata_op_ts DESC)` query naturally deduplicates any replayed rows.
