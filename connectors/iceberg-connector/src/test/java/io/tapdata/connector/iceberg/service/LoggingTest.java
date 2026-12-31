package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.commit.CommitOutcome;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.CommitUnit;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.config.TableSettings;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.schema.TapSchemaMapper;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoggingTest {

    private static final String ACCESS_KEY = "AKIA_LIVE_SECRET_KEY_12345";
    private static final String SECRET_KEY = "TOP_SECRET_S3_TOKEN_98765";

    private static final class CapturingLog implements Log {
        final List<String> lines = new CopyOnWriteArrayList<>();

        private String format(String msg, Object... params) {
            if (msg == null) {
                return "";
            }
            if (params == null || params.length == 0) {
                return msg;
            }
            StringBuilder sb = new StringBuilder();
            int paramIdx = 0;
            int idx = 0;
            while (idx < msg.length()) {
                int brace = msg.indexOf("{}", idx);
                if (brace < 0 || paramIdx >= params.length) {
                    sb.append(msg.substring(idx));
                    break;
                }
                sb.append(msg, idx, brace).append(params[paramIdx++]);
                idx = brace + 2;
            }
            return sb.toString();
        }

        @Override
        public void debug(String message, Object... params) {
            lines.add("DEBUG " + format(message, params));
        }

        @Override
        public void info(String message, Object... params) {
            lines.add("INFO " + format(message, params));
        }

        @Override
        public void trace(String message, Object... params) {
            lines.add("TRACE " + format(message, params));
        }

        @Override
        public void warn(String message, Object... params) {
            lines.add("WARN " + format(message, params));
        }

        @Override
        public void error(String message, Object... params) {
            lines.add("ERROR " + format(message, params));
        }

        @Override
        public void error(String message, Throwable throwable) {
            lines.add("ERROR " + message + " " + (throwable == null ? "" : throwable.getMessage()));
        }

        @Override
        public void fatal(String message, Object... params) {
            lines.add("FATAL " + format(message, params));
        }
    }

    @Test
    void emitsAllFourStructuredLogEventsWithRequiredFieldsAndRedactsSecrets(@TempDir Path tempDir)
            throws Exception {
        CapturingLog capturingLog = new CapturingLog();
        CatalogHandle catalog = TestFixtures.newLocalHadoopCatalog(tempDir, "db");

        Map<String, Object> conn = new LinkedHashMap<>();
        conn.put("catalogType", "hadoop");
        conn.put("warehouse", tempDir.toUri().toString());
        conn.put("namespace", "db");
        conn.put("accessKey", ACCESS_KEY);
        conn.put("secretKey", SECRET_KEY);
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("microBatchMaxRecords", 3);
        node.put("commitIntervalMs", 50);
        node.put("commitTimeoutMs", 30_000);
        node.put("stopTimeoutSeconds", 10);
        IcebergConfig config = IcebergConfig.fromMaps(conn, node, Collections.emptyMap());

        TapTable tapTable = TestFixtures.simpleTapTable("log_tbl");
        TableSettings settings =
                new TableSettings(
                        Collections.emptyList(), Collections.emptyList(), null, 2, Collections.emptyMap());
        Schema schema = TapSchemaMapper.toIcebergSchema(tapTable, settings, config.getWriteOptions(), 2);
        PartitionSpec spec = TapSchemaMapper.toPartitionSpec(schema, settings, 2);
        TestFixtures.createTableWithVersion(
                catalog, "db", "log_tbl", schema, spec, 2, Collections.emptyMap());

        CommitStateStore stateStore = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String commitUser = stateStore.commitUser();
        IcebergService service =
                new IcebergService(
                        config,
                        catalog,
                        stateStore,
                        new TableCommitter(new CommitPlanner(commitUser), commitUser),
                        new MicroBatchCoordinator(3, 50),
                        o -> {},
                        capturingLog);

        // 1. Trigger recover + commit(trigger=size) via 3 CDC rows
        service.writeRecords(
                null,
                List.of(
                        TestFixtures.cdcInsert("log_tbl", Map.of("id", 1L, "name", "a"), "lane-1", "1", 100L),
                        TestFixtures.cdcInsert("log_tbl", Map.of("id", 2L, "name", "b"), "lane-1", "2", 101L),
                        TestFixtures.cdcInsert("log_tbl", Map.of("id", 10L, "name", "aa"), "lane-1", "1b", 101L)),
                tapTable);

        // 2. Trigger commit(trigger=time) after commitIntervalMs=50ms
        service.writeRecords(
                null,
                List.of(TestFixtures.cdcInsert("log_tbl", Map.of("id", 3L, "name", "c"), "lane-1", "3", 102L)),
                tapTable);
        Thread.sleep(70);
        service.writeRecords(
                null,
                List.of(TestFixtures.cdcInsert("log_tbl", Map.of("id", 4L, "name", "d"), "lane-1", "4", 103L)),
                tapTable);

        // 3. Trigger commit(trigger=ddl) via clearTable with 1 buffered row
        service.writeRecords(
                null,
                List.of(TestFixtures.cdcInsert("log_tbl", Map.of("id", 5L, "name", "e"), "lane-1", "5", 104L)),
                tapTable);
        TapClearTableEvent clearEv = new TapClearTableEvent();
        clearEv.setTableId("log_tbl");
        service.clearTable(null, clearEv);

        // 4. Trigger commit(trigger=final) via stop() with 1 buffered row
        service.writeRecords(
                null,
                List.of(TestFixtures.cdcInsert("log_tbl", Map.of("id", 6L, "name", "f"), "lane-1", "6", 105L)),
                tapTable);
        service.stop();

        // 5. Trigger iceberg_write_rejected (DDL unsupported)
        CatalogHandle catalog2 = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        CommitStateStore store2 = new CommitStateStore(new TestFixtures.MemoryKVMap());
        IcebergService ddlSvc =
                new IcebergService(
                        config,
                        catalog2,
                        store2,
                        new TableCommitter(new CommitPlanner(store2.commitUser()), store2.commitUser()),
                        new MicroBatchCoordinator(10, 60_000),
                        o -> {},
                        capturingLog);
        TapNewFieldEvent badDdl = new TapNewFieldEvent();
        badDdl.setTableId("log_tbl");
        assertThrows(IcebergConnectorException.class, () -> ddlSvc.handleUnsupportedDdl(null, badDdl));
        ddlSvc.stop();

        // 6. Trigger iceberg_commit_failure containing plaintext S3 credentials in cause message
        CatalogHandle catalog3 = TestFixtures.newLocalHadoopCatalog(tempDir, "db");
        CommitStateStore store3 = new CommitStateStore(new TestFixtures.MemoryKVMap());
        String user3 = store3.commitUser();
        TableCommitter failingCommitter =
                new TableCommitter(new CommitPlanner(user3), user3) {
                    @Override
                    public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
                        RuntimeException cause = new RuntimeException("upstream " + SECRET_KEY);
                        RuntimeException failure = new RuntimeException("S3 auth failed accessKey=" + ACCESS_KEY, cause);
                        failure.addSuppressed(new RuntimeException("cleanup " + ACCESS_KEY));
                        cause.addSuppressed(failure);
                        return CommitOutcome.failed(failure);
                    }
                };
        IcebergService failSvc =
                new IcebergService(
                        config,
                        catalog3,
                        store3,
                        failingCommitter,
                        new MicroBatchCoordinator(1, 60_000),
                        o -> {},
                        capturingLog);
        IcebergConnectorException commitEx =
                assertThrows(
                        IcebergConnectorException.class,
                        () ->
                                failSvc.writeRecords(
                                        null,
                                        List.of(TestFixtures.initialInsert("log_tbl", Map.of("id", 9L, "name", "z"))),
                                        tapTable));
        assertFalse(commitEx.getMessage().contains(ACCESS_KEY), "Exception must redact accessKey");
        assertFalse(commitEx.getMessage().contains(SECRET_KEY), "Exception must redact secretKey");
        StringWriter trace = new StringWriter();
        commitEx.printStackTrace(new PrintWriter(trace));
        assertFalse(trace.toString().contains(ACCESS_KEY));
        assertFalse(trace.toString().contains(SECRET_KEY));
        assertTrue(trace.toString().contains("upstream ***"));
        assertTrue(trace.toString().contains("cleanup ***"));
        failSvc.stop();

        // Verify all 4 event types and required fields
        assertTrue(
                capturingLog.lines.stream()
                        .anyMatch(
                                l ->
                                        l.contains("event=iceberg_recover")
                                                && l.contains("table=db.log_tbl")
                                                && l.contains("startSeq=")
                                                && l.contains("removedFiles=")),
                "Missing iceberg_recover event in logs: " + capturingLog.lines);

        for (String trigger : new String[] {"size", "time", "ddl", "final"}) {
            assertTrue(
                    capturingLog.lines.stream()
                            .anyMatch(
                                    l ->
                                            l.contains("event=iceberg_commit ")
                                                    && l.contains("table=db.log_tbl")
                                                    && l.contains("formatVersion=2")
                                                    && l.contains("seq=")
                                                    && l.contains("dataFiles=")
                                                    && l.contains("deleteFiles=")
                                                    && l.matches(".*records=[1-9]\\d*.*")
                                                    && l.matches(".*bytes=[1-9]\\d*.*")
                                                    && l.contains("durationMs=")
                                                    && l.contains("trigger=" + trigger)
                                                    && l.contains(
                                                            "fileFormat="
                                                                    + TestFixtures.TEST_FILE_FORMAT)),
                    "Missing iceberg_commit with trigger=" + trigger + " in logs: " + capturingLog.lines);
        }

        assertTrue(
                capturingLog.lines.stream()
                        .anyMatch(
                                l ->
                                        l.contains("event=iceberg_commit_failure")
                                                && l.contains("table=db.log_tbl")
                                                && l.contains("seq=")
                                                && l.contains("errorCode=ICEBERG_COMMIT_FAILED")
                                                && l.contains("message=")),
                "Missing iceberg_commit_failure event in logs: " + capturingLog.lines);

        assertTrue(
                capturingLog.lines.stream()
                        .anyMatch(
                                l ->
                                        l.contains("event=iceberg_write_rejected")
                                                && l.contains("table=log_tbl")
                                                && l.contains("errorCode=ICEBERG_DDL_UNSUPPORTED")
                                                && l.contains("batchSize=1")),
                "Missing iceberg_write_rejected event in logs: " + capturingLog.lines);

        // Verify ZERO secret leakage across all captured log lines
        for (String line : capturingLog.lines) {
            assertFalse(line.contains(ACCESS_KEY), "accessKey leaked into log: " + line);
            assertFalse(line.contains(SECRET_KEY), "secretKey leaked into log: " + line);
        }
    }

    @Test
    void secretRedactorMasksUriCredentialsAwsKeysAndPreservesShortStrings() {
        io.tapdata.connector.iceberg.exception.SecretRedactor redactor =
                new io.tapdata.connector.iceberg.exception.SecretRedactor(List.of("a", "AKIA_LONG_SECRET"));
        String msg =
                "Failed s3a://myuser:mysecret@bucket/wh aws_secret_access_key=XYZ123 sessionToken=TOK999 raw=AKIA_LONG_SECRET";
        String redacted = redactor.redact(msg);
        assertFalse(redacted.contains("myuser:mysecret"));
        assertFalse(redacted.contains("XYZ123"));
        assertFalse(redacted.contains("TOK999"));
        assertFalse(redacted.contains("AKIA_LONG_SECRET"));
        assertTrue(redacted.contains("Failed"), "Short literal secret 'a' must not mangle normal text");
        assertTrue(redacted.contains("s3a://***:***@bucket/wh"));
    }
}
