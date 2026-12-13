# Apache Iceberg Target Connector

Tapdata target connector for **Apache Iceberg 1.12.0**, supporting initial sync and continuous CDC writes to **Format Version 1, 2, and 3** tables.

> **Scope Notice**: This connector is currently **write-only (target-only)**. It does not support reading from Iceberg or acting as a CDC source. Please review the Implemented Features, Not Implemented / Limitations, and Operational Caveats below before production rollout.

## Requirements

- **Java 17 or higher** (startup and connection test fail with `ICEBERG_JAVA_VERSION_UNSUPPORTED` on Java < 17).
- Target catalog reachable from the Tapdata Engine (`hadoop` FileSystem/HDFS/S3A or `hive` Metastore).

---

## Implemented Features

| Area | Implemented Capability | Details |
| --- | --- | --- |
| **Connection & Discovery** | `connectionTest`, `tableCount`, `discoverSchema` | Validates Java 17+, configuration validity, and catalog connectivity; returns an empty table list when the default namespace directory does not exist yet. |
| **Table Format Versions** | **Format V1 / V2 / V3** | Preserves the format version of pre-existing tables; newly created tables use `defaultFormatVersion` (default `2`). |
| **Initial Sync** | Append-only Parquet writes for V1 / V2 / V3 | Writes data files only (zero delete files), commits in micro-batches (`microBatchMaxRecords`), and flushes on `afterInitialSync`. |
| **Continuous CDC** | V2 / V3 primary-key upserts; V1 append + op markers | V2 uses Equality Deletes across commits and Parquet Position Deletes for same-commit dedup; V3 uses Equality Deletes across commits and **Puffin Deletion Vectors** for same-commit dedup; V1 converts all operations to appends tagged with `_tapdata_op` (`I`/`U`/`D`) and monotonic `_tapdata_op_ts`. |
| **Primary-Key Updates** | Automatic split when `before` image is present | Splits PK-modifying updates into old-key delete + new-key insert (V2/V3) or ordered `D` + `I` appends (V1). |
| **Catalogs & Storage** | `HadoopCatalog`, `HiveCatalog`; `file://`, `hdfs://`, `s3a://`, `s3n://`, `s3://` | Supports S3A credentials, custom endpoint (e.g., MinIO), region, and `pathStyleAccess`; HiveCatalog honors `hiveLockEnabled` via `iceberg.engine.hive.lock-enabled` and `engine.hive.lock-enabled`. |
| **Micro-Batch & Timed Commit** | Record count (`microBatchMaxRecords`) + background timer (`commitIntervalMs`) | Background daemon scheduler flushes low-traffic tables on schedule and releases queued Heartbeat offset callbacks on the same `sourceLane`. |
| **Delivery & Recovery** | V2/V3 end-to-end **Exactly-Once**; V1 **At-Least-Once** | Per-`sourceLane` multi-table offset barrier via `flush_offset_callback`; recovers max `tapdata.commit-seq` along the snapshot parent chain and cleans uncommitted `pending` files; timed-out/unknown commits never blindly retry or delete files. |
| **Table Lifecycle** | Auto-create namespace/table, `clearTable`, `dropTable` (with purge), no-op `createIndex` | Supports custom PKs, partition specs (`identity`/`years`/`months`/`days`/`hours`/`bucket`/`truncate`), table properties, and custom location; new tables cap retained metadata versions at 100. |
| **Type Mapping & Admission** | Primitives, `DECIMAL(1..38)`, `BIGINT UNSIGNED`, `YEAR`, `UUID`, temporal/timezone types, V3 `TIMESTAMP_NANO`, `BINARY`/`FIXED`, `LIST`/`MAP`/`STRUCT` | Pre-write validation checks source-to-target schema compatibility, PK types, and V2/V3 partition-PK constraints before writing any row. |
| **Stop Control & Observability** | Non-resettable `stopTimeoutSeconds` budget, structured logging, credential redaction | Emits structured events for commits, failures, recovery, rejections, and V1 replay-filter bypass; redacts AK/SK, URI userinfo credentials, and secret keys from logs and errors. |

---

## Not Implemented (Feature Limitations)

The following capabilities are **not implemented** in this version:

| Area | Not Implemented | Current Behavior & Guidance |
| --- | --- | --- |
| **Read / Source Capabilities** | Batch read, stream/CDC read from Iceberg, filter queries | Write-only connector; query tables using Spark, Flink, Trino, StarRocks, etc. |
| **Column-Level Schema Evolution (DDL)** | Add/drop/rename column, alter column type/attributes, partition evolution | Column-level DDL events immediately enter **sticky failure** with `ICEBERG_DDL_UNSUPPORTED` (never silently dropped); evolve the target table manually and restart the task. |
| **Additional Catalogs** | REST Catalog, AWS Glue, Project Nessie, JDBC Catalog, Polaris | Only `hadoop` and `hive` are supported; other `catalogType` values fail with `ICEBERG_CATALOG_TYPE_UNSUPPORTED`. |
| **Unbundled Object Store Schemes** | Aliyun `oss://`, Tencent `cosn://`, GCS `gs://`, Azure `abfs://`/`abfss://` | Rejected during configuration validation with `ICEBERG_CONFIG_INVALID` because their Hadoop FileSystem implementations are not bundled. |
| **Other File Formats** | ORC and Avro data files | **Parquet** only (`zstd`, `snappy`, `gzip`, `lz4`, `uncompressed`). |
| **Table Maintenance** | Compaction, snapshot expiration, orphan file cleanup, rewriting equality deletes into V3 DVs | The connector only writes data/deletes and caps metadata files; run external maintenance jobs (Spark/Flink/Amoro) for long-running CDC tables. |
| **Keyless Tables & Non-PK Partition Upserts** | Tables without a primary key; V2/V3 upserts when partition source columns are outside the PK | Missing PK fails with `ICEBERG_PRIMARY_KEY_MISSING`; V2/V3 partition columns outside PK fail with `ICEBERG_PARTITION_UPSERT_UNSUPPORTED` (V1 append-only tables are exempt). |
| **Advanced Iceberg Features** | Format Version 4+, Branch/Tag writes, V3 Row Lineage, `VARIANT`/`GEOMETRY`/`GEOGRAPHY` columns, pre-commit PK deduplication | V4+ fails with `ICEBERG_FORMAT_VERSION_UNSUPPORTED`; unsupported column types fail pre-write with `ICEBERG_VALUE_OUT_OF_RANGE`. |
| **External Cluster Verification** | Live MinIO, Hive Metastore, and full Tapdata Engine throughput benchmarks | Verified locally on JDK 17 with full unit tests against Iceberg 1.12.0 (including Parquet/DV readback); verify live MinIO, HMS locking, and non-UTC `DATETIME` behavior in your target environment before production cutover. |

---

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
| `v1OperationOrderField` | `_tapdata_op_ts` | Monotonic ordering column (`BIGINT`, `(commitSeq << 24) \| rowIndex`) for V1 tables. Empty string disables it. |
| `microBatchMaxRecords` | `5000` | Maximum records per micro-batch commit (`1 .. 16777216`). |
| `commitIntervalMs` | `10000` | Maximum time interval (ms) between commits, enforced by a background scheduler thread. |
| `commitTimeoutMs` | `60000` | Upper bound (ms) to wait for a single Iceberg commit. |
| `stopTimeoutSeconds` | `180` | Total non-resettable timeout budget (seconds) for final commit & resource close on stop. |
| `parquetCompressionCodec` | `zstd` | Parquet compression codec (`zstd`, `snappy`, `gzip`, `lz4`, `uncompressed`). |
| `tableProperties` | `[]` | Additional Iceberg table properties applied when creating new tables (key-value list or JSON object). |

### Table-Level Configuration

| Field | Description |
| --- | --- |
| `primaryKeys` | Explicit primary key columns (takes precedence over target table identifier fields; falls back to target table and source table PKs when empty). |
| `partitionSpec` | Partition field specs (`identity`, `years`, `months`, `days`, `hours`, `bucket`, `truncate`). |
| `location` | Custom storage location for newly created tables. |

---

## Write Modes by Format Version

- **V2 & V3**: Initial sync appends Parquet data files. CDC performs primary-key upserts using Equality Delete files across commits, Parquet Position Deletes for same-commit deduplication on V2, and Puffin Deletion Vectors for same-commit deduplication on V3.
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

---

## Operational Caveats & Known Limitations

1. **Schedule external table maintenance (especially for V2/V3 CDC)**: Merge-on-read Equality Deletes and frequent micro-batches accumulate small files and delete files that degrade query latency over time. Run periodic compaction, snapshot expiration, and orphan cleanup via Spark, Flink, or Apache Amoro.
2. **Initial sync does not overwrite existing primary keys**: Initial sync uses pure append writes. Clear or drop the target table before re-running an initial sync to avoid duplicate rows.
3. **Strict pre-write schema compatibility check**: Before writing to an existing table, the connector checks source-to-target column type compatibility (allowing Iceberg promotions such as `INT -> LONG`, `FLOAT -> DOUBLE`). Incompatible types (e.g., source `VARCHAR` into target `INT`) or missing required columns fail pre-write with `ICEBERG_BATCH_INVALID`.
4. **Primary-key updates without `before` image**: If a source `UPDATE` modifies primary-key columns without providing a `before` image, the connector cannot delete the old primary-key row (V2/V3) or emit a `D` row for the old key (V1). Enable full before-images on the source (e.g., MySQL `binlog_row_image=FULL`, PostgreSQL `REPLICA IDENTITY FULL`).
5. **Single-writer restriction for `HadoopCatalog` on object storage**: `HadoopCatalog` relies on atomic rename and does not guarantee multi-writer safety on S3. Use `HadoopCatalog` on object storage with a single writer only, or use `HiveCatalog` for concurrent writers.
6. **AWS S3 vs. MinIO `pathStyleAccess` default**: `pathStyleAccess` defaults to `true` for MinIO and self-hosted S3-compatible stores; set it to `false` for AWS S3 virtual-hosted endpoints.
7. **Timestamp precision and non-UTC timezones**: Newly created tables map timestamps to microsecond precision (`timestamp` / `timestamptz`), truncating sub-microsecond nanoseconds; pre-existing V3 `timestamp_ns` / `timestamptz_ns` columns preserve nanoseconds. Validate timezone-less `DATETIME` columns end-to-end when deploying engines in non-UTC timezones.
8. **Partitioned V2/V3 upsert constraint**: For partitioned V2/V3 tables, all partition source columns must be part of the primary key; otherwise writes fail with `ICEBERG_PARTITION_UPSERT_UNSUPPORTED`.
9. **Format Version 1 CDC delivery is At-Least-Once**: V2/V3 tables provide end-to-end Exactly-Once via idempotent primary-key upserts. Because V1 tables are append-only and Tapdata source `streamOffset` payloads do not share a universal total order, V1 replay filtering only suppresses exact-equal or strictly comparable integer scalar offsets; opaque offsets emit `iceberg_replay_filter_bypassed` and pass through so no data is falsely dropped. The window-function query above deduplicates replayed rows.
10. **Sticky failure on unsupported DDL or write/commit errors**: After any unsupported column-level DDL or write/commit error, the connector enters sticky failure and rejects all subsequent writes until the issue is resolved and the task is restarted.
11. **Java 17+ required**: Apache Iceberg 1.12.0 requires JDK 17 or newer.
