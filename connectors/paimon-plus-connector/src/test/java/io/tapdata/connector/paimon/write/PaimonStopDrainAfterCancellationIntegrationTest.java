package io.tapdata.connector.paimon.write;

import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContractResolver;
import io.tapdata.connector.paimon.write.bucket.DefaultPaimonBucketWriterRuntimeFactory;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyContext;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyFactory;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compact.CompactTask;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * STOP broadcasts compaction cancellation while other tables are still draining. Paimon 1.3.2
 * consumes a compaction future inside prepareCommit, so the business commit of a table whose
 * compaction was just cancelled must still succeed when it is safe to skip the compaction, and
 * must refuse to commit when it is not.
 * https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/compact/CompactFutureManager.java#L47-L68
 */
class PaimonStopDrainAfterCancellationIntegrationTest {
    private static final String TABLE_KEY = "default.stop_drain";
    private static final Identifier IDENTIFIER = Identifier.create("default", "stop_drain");

    @TempDir
    java.nio.file.Path tempDir;

    @Test
    void drainMustCommitBusinessRowsWhenTheCancelledCompactionWasNeverConsumed() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString())) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            try {
                fixture.writeAndCommit(row(1, "a"));
                // Park the single compaction thread so the real task triggered by the next flush
                // stays queued behind it, unconsumed by any prepareCommit.
                fixture.compaction.compactionExecutor().submit(new CompactTask(null) {
                    @Override
                    protected CompactResult doCompact() throws Exception {
                        entered.countDown();
                        release.await();
                        return null;
                    }
                });
                assertTrue(entered.await(10, TimeUnit.SECONDS));
                fixture.writeAndCommit(row(1, "b"));
                assertEquals(2, activeFiles(fixture.table));
                long snapshot = fixture.table.latestSnapshot().orElseThrow(AssertionError::new).id();

                Object stopToken = new Object();
                assertTrue(fixture.context.requestStopCompactionCancellation(stopToken),
                        "the queued compaction must have been cancelled");
                release.countDown();

                fixture.context.write(row(1, "c"));
                fixture.context.commit();

                assertEquals(snapshot + 1, fixture.table.latestSnapshot().orElseThrow(AssertionError::new).id(),
                        "the stop drain must commit the buffered business rows");
                assertEquals("c", fixture.valueOfKey(1));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void drainMustCommitBusinessRowsWhenItsFlushWouldTriggerANewCompaction() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString())) {
            fixture.writeAndCommit(row(1, "a"));
            long snapshot = fixture.table.latestSnapshot().orElseThrow(AssertionError::new).id();

            Object stopToken = new Object();
            assertFalse(fixture.context.requestStopCompactionCancellation(stopToken));
            fixture.context.write(row(1, "b"));
            fixture.context.commit();

            assertEquals(snapshot + 1, fixture.table.latestSnapshot().orElseThrow(AssertionError::new).id(),
                    "a rejected compaction request must not fail the business commit");
            assertEquals("b", fixture.valueOfKey(1));
            assertEquals(2, activeFiles(fixture.table), "compaction is skipped, its input files stay");

            assertEquals(PaimonTableWriteContext.StopOutcome.SUCCESS_COMPACTION_DISCARDED,
                    fixture.context.closeForStop(true, phase -> { }),
                    "a skipped compaction request is still reported as discarded work");
        }
    }

    @Test
    void drainMustRefuseToCommitAResultAccumulatedBehindAnInterruptedCompaction() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString())) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            try {
                for (int version = 0; version < 3; version++) {
                    fixture.writeAndCommit(row(1, "v" + version));
                }
                // A real compaction completes and its result is accumulated in the writer without
                // being committed, like a compaction that finishes between two commits.
                fixture.raw.compact(fixture.raw.getPartition(row(1, "v2")), 0, true);
                PaimonNativeWriteAccess.of(fixture.raw).syncAll();
                long snapshot = fixture.table.latestSnapshot().orElseThrow(AssertionError::new).id();

                fixture.compaction.compactionExecutor().submit(new CompactTask(null) {
                    @Override
                    protected CompactResult doCompact() throws Exception {
                        entered.countDown();
                        release.await();
                        return null;
                    }
                });
                assertTrue(entered.await(10, TimeUnit.SECONDS));
                Object stopToken = new Object();
                assertTrue(fixture.context.requestStopCompactionCancellation(stopToken));
                release.countDown();

                fixture.context.write(row(1, "after-stop"));
                IllegalStateException rejected = assertThrows(IllegalStateException.class, fixture.context::commit);
                assertTrue(rejected.getMessage().contains("accumulated compaction result"), rejected.getMessage());
                assertEquals(snapshot, fixture.table.latestSnapshot().orElseThrow(AssertionError::new).id(),
                        "a result that an interrupted compaction may have tainted must not be committed");
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void drainMayCommitAResultThatCompletedBeforeTheCancellation() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString())) {
            for (int version = 0; version < 3; version++) {
                fixture.writeAndCommit(row(1, "v" + version));
            }
            fixture.raw.compact(fixture.raw.getPartition(row(1, "v2")), 0, true);
            PaimonNativeWriteAccess.of(fixture.raw).syncAll();
            long snapshot = fixture.table.latestSnapshot().orElseThrow(AssertionError::new).id();

            // Nothing is in flight, so nothing is interrupted; the compaction the flush asks for is skipped.
            assertFalse(fixture.context.requestStopCompactionCancellation(new Object()));
            fixture.writeAndCommit(row(1, "after-stop"));

            // Paimon 1.3.2 writes an APPEND and a COMPACT snapshot for a commit carrying both.
            assertEquals(snapshot + 2, fixture.table.latestSnapshot().orElseThrow(AssertionError::new).id(),
                    "a result completed before the cancellation is still valid and must be committed");
            assertEquals(2, activeFiles(fixture.table),
                    "the three inputs are replaced by one compacted file, plus the new level-0 file of this drain");
        }
    }

    @Test
    void closeMustStillReportADiscardWhenTheContextItselfWasNotFlagged() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString())) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            java.util.List<String> events = new java.util.concurrent.CopyOnWriteArrayList<>();
            try {
                for (int version = 0; version < 3; version++) {
                    fixture.writeAndCommit(row(1, "v" + version));
                }
                fixture.compaction.compactionExecutor().submit(new CompactTask(null) {
                    @Override
                    protected CompactResult doCompact() throws Exception {
                        entered.countDown();
                        release.await();
                        return null;
                    }
                });
                assertTrue(entered.await(10, TimeUnit.SECONDS));
                // The supervisor cancelled through the executor; this context has no flag of its own.
                assertTrue(fixture.compaction.cancelForStop(new Object()));
                release.countDown();

                PaimonTableWriteContext.StopOutcome outcome = fixture.context.closeForStop(true, new PaimonTableWriteContext.CloseObserver() {
                    @Override
                    public void phase(String phase) { }

                    @Override
                    public void compactionDiscarded(long identifier, Throwable failure) {
                        events.add("compaction-discarded");
                    }
                });

                assertEquals(PaimonTableWriteContext.StopOutcome.SUCCESS_COMPACTION_DISCARDED, outcome);
                assertEquals(Collections.singletonList("compaction-discarded"), events);
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void stopDrainMakesNewRowsReadableForTablesWhoseBatchReadsSkipLevelZero() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString(), options -> {
            options.put("merge-engine", "first-row");
        })) {
            fixture.writeAndCommit(row(1, "a"));
            fixture.context.write(row(2, "new key"));
            fixture.context.commit();
            assertNull(fixture.valueOfKey(2),
                    "control: until compaction, the new level-0 row is invisible to batch reads");

            // The first commit carried data only.
            assertEquals(1L, lastCommitIdentifier(fixture));
            assertFalse(fixture.strategy.compactionResultPublished(0L),
                    "an APPEND-only commit has no COMPACT snapshot");

            fixture.context.commitFinalCompaction();

            assertEquals(2L, lastCommitIdentifier(fixture));
            assertTrue(fixture.strategy.compactionResultPublished(2L),
                    "the final compaction published the COMPACT snapshot of its own identifier");
            assertFalse(fixture.strategy.compactionResultPublished(3L), "no snapshot for an unknown identifier");
            assertEquals("new key", fixture.valueOfKey(2), "the stop drain must not acknowledge invisible rows");
            assertEquals("a", fixture.valueOfKey(1));
        }
    }

    @Test
    void compactionEvidenceIgnoresAnotherCommitUserWithTheSameIdentifier() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString())) {
            fixture.writeAndCommit(row(1, "a"));
            // A writer with another commit user publishes a COMPACT snapshot for an identifier that
            // this task also uses. Commit identifiers are only unique per commit user.
            StreamWriteBuilder other = fixture.table.newStreamWriteBuilder().withCommitUser("another-task");
            TableWriteImpl<?> writer = (TableWriteImpl<?>) other.newWrite();
            org.apache.paimon.table.sink.StreamTableCommit committer = other.newCommit();
            List<org.apache.paimon.table.sink.CommitMessage> messages;
            try {
                messages = new java.util.ArrayList<>();
                for (int version = 0; version < 3; version++) {
                    writer.write(row(100 + version, "other"));
                    committer.commit(version, writer.prepareCommit(false, version));
                }
                writer.compact(writer.getPartition(row(1, "other")), 0, true);
                messages = writer.prepareCommit(true, 3L);
                committer.commit(3L, messages);
            } finally {
                writer.close();
                committer.close();
            }
            assertFalse(messages.isEmpty());
            assertTrue(hasCompactionSnapshotOf(fixture.table, "another-task", 3L), "control: the foreign COMPACT exists");

            assertFalse(fixture.strategy.compactionResultPublished(3L),
                    "the COMPACT snapshot of another commit user is no evidence for this one");
        }
    }

    @Test
    void finalCompactionReachesEveryOpenBucket() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString(), options -> {
            // The changelog of this table is only produced by a full compaction, and one level-0
            // file per bucket is far below the compaction trigger: only the forced one can do it.
            options.put("changelog-producer", "full-compaction");
            options.put("bucket", "2");
            options.put("num-sorted-run.compaction-trigger", "1000");
        })) {
            java.util.List<Integer> keys = new java.util.ArrayList<>();
            java.util.Set<Integer> buckets = new java.util.HashSet<>();
            for (int key = 0; keys.size() < 2; key++) {
                int bucket = fixture.raw.getBucket(row(key, "route"));
                if (buckets.add(bucket)) {
                    keys.add(key);
                }
            }
            for (Integer key : keys) {
                fixture.context.write(row(key, "value-" + key));
            }
            fixture.context.commit();
            assertEquals(2, levelZeroFiles(fixture.table), "one unpromoted file in each bucket");

            fixture.context.commitFinalCompaction();

            assertEquals(0, levelZeroFiles(fixture.table), "the forced compaction must reach every open bucket");
            for (Integer key : keys) {
                assertEquals("value-" + key, fixture.valueOfKey(key));
            }
        }
    }

    @Test
    void stopMustNotCancelCompactionOfATableThatDependsOnIt() throws Exception {
        try (Fixture fixture = new Fixture(tempDir.toString(), options -> {
            options.put("merge-engine", "first-row");
        })) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            try {
                fixture.compaction.compactionExecutor().submit(new CompactTask(null) {
                    @Override
                    protected CompactResult doCompact() throws Exception {
                        entered.countDown();
                        release.await();
                        return null;
                    }
                });
                assertTrue(entered.await(10, TimeUnit.SECONDS));

                assertFalse(fixture.context.requestStopCompactionCancellation(new Object()));
                assertFalse(fixture.compaction.hasCancelledCompaction());
                assertFalse(fixture.compaction.compactionExecutor().isShutdown(),
                        "the compaction of this table must keep running so the drain can finish it");
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void onlyPrimaryOrFullCompactionChangelogTablesDependOnCompactionToBeReadable() throws Exception {
        assertFalse(fixtureStrategy(options -> { }).requiresCompactionForCommit(), "plain primary key");
        assertTrue(fixtureStrategy(options -> options.put("merge-engine", "first-row")).requiresCompactionForCommit());
        assertTrue(fixtureStrategy(options -> options.put("deletion-vectors.enabled", "true")).requiresCompactionForCommit());
        assertTrue(fixtureStrategy(options -> options.put("changelog-producer", "lookup")).requiresCompactionForCommit());
        assertTrue(fixtureStrategy(options -> options.put("changelog-producer", "full-compaction"))
                .requiresCompactionForCommit(), "full-compaction changelog is only produced by compaction");
        assertFalse(fixtureStrategy(options -> {
            options.remove("bucket");
            options.put("deletion-vectors.enabled", "true");
        }, false).requiresCompactionForCommit(), "append-only tables read level 0");
        assertFalse(fixtureStrategy(options -> {
            options.put("bucket", "-2");
            options.put("changelog-producer", "lookup");
        }).requiresCompactionForCommit(),
                "POSTPONE tables become readable through bucket assignment, which this connector does not run");
        assertFalse(fixtureStrategy(options -> {
            options.put("changelog-producer", "lookup");
            options.put("write-only", "true");
        }).requiresCompactionForCommit(), "write-only tables are compacted by an external job");
    }

    private PaimonBucketWriterStrategy fixtureStrategy(java.util.function.Consumer<Map<String, String>> extraOptions)
            throws Exception {
        String root = java.nio.file.Files.createTempDirectory(tempDir, "table").toString();
        try (Fixture fixture = new Fixture(root, extraOptions)) {
            return fixture.strategy;
        }
    }

    private PaimonBucketWriterStrategy fixtureStrategy(
            java.util.function.Consumer<Map<String, String>> extraOptions, boolean primaryKey) throws Exception {
        String root = java.nio.file.Files.createTempDirectory(tempDir, "table").toString();
        try (Fixture fixture = new Fixture(root, extraOptions, primaryKey)) {
            return fixture.strategy;
        }
    }

    private static GenericRow row(int key, String value) {
        return GenericRow.of(key, BinaryString.fromString(value));
    }

    private static boolean hasCompactionSnapshotOf(FileStoreTable table, String commitUser, long identifier)
            throws Exception {
        java.util.Iterator<org.apache.paimon.Snapshot> snapshots = table.snapshotManager().snapshots();
        while (snapshots.hasNext()) {
            org.apache.paimon.Snapshot snapshot = snapshots.next();
            if (snapshot.commitIdentifier() == identifier
                    && snapshot.commitKind() == org.apache.paimon.Snapshot.CommitKind.COMPACT
                    && commitUser.equals(snapshot.commitUser())) {
                return true;
            }
        }
        return false;
    }

    private static long lastCommitIdentifier(Fixture fixture) {
        return fixture.table.latestSnapshot().orElseThrow(AssertionError::new).commitIdentifier();
    }

    private static int levelZeroFiles(FileStoreTable table) throws Exception {
        int files = 0;
        ReadBuilder builder = table.newReadBuilder();
        for (org.apache.paimon.table.source.Split split : builder.newScan().plan().splits()) {
            for (org.apache.paimon.io.DataFileMeta file : ((org.apache.paimon.table.source.DataSplit) split).dataFiles()) {
                if (file.level() == 0) {
                    files++;
                }
            }
        }
        return files;
    }

    private static int activeFiles(FileStoreTable table) throws Exception {
        int files = 0;
        ReadBuilder builder = table.newReadBuilder();
        for (org.apache.paimon.table.source.Split split : builder.newScan().plan().splits()) {
            files += ((org.apache.paimon.table.source.DataSplit) split).dataFiles().size();
        }
        return files;
    }

    private static final class Fixture implements AutoCloseable {
        final Catalog catalog;
        final FileStoreTable table;
        final PaimonCompactionLifecycle compaction = PaimonCompactionLifecycle.forTable(TABLE_KEY);
        final IOManager io;
        final TableWriteImpl<?> raw;
        final PaimonBucketWriterStrategy strategy;
        final PaimonTableWriteContext context;

        Fixture(String root) throws Exception {
            this(root, options -> { });
        }

        Fixture(String root, java.util.function.Consumer<Map<String, String>> extraOptions) throws Exception {
            this(root, extraOptions, true);
        }

        Fixture(String root, java.util.function.Consumer<Map<String, String>> extraOptions, boolean primaryKey)
                throws Exception {
            catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(root)));
            catalog.createDatabase("default", true);
            Map<String, String> options = new HashMap<>();
            options.put("bucket", "1");
            options.put("num-levels", "2");
            options.put("num-sorted-run.compaction-trigger", "2");
            options.put("write-buffer-size", "1mb");
            options.put("snapshot.expire.execution-mode", "SYNC");
            extraOptions.accept(options);
            org.apache.paimon.schema.Schema.Builder schema = Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING());
            if (primaryKey) {
                schema.primaryKey("id");
            }
            catalog.createTable(IDENTIFIER, schema.options(options).build(), false);
            table = (FileStoreTable) catalog.getTable(IDENTIFIER);
            io = IOManager.create(new String[] {root + "/io"});
            String user = "stop-drain-user";
            StreamWriteBuilder builder = table.newStreamWriteBuilder().withCommitUser(user);
            raw = (TableWriteImpl<?>) builder.newWrite();
            raw.withCompactExecutor(compaction.compactionExecutor());
            raw.withIOManager(io);
            StreamTableCommit committer = builder.newCommit();
            PaimonWriteSemanticContract contract =
                    PaimonWriteSemanticContractResolver.resolve(TABLE_KEY, table);
            strategy = PaimonBucketWriterStrategyFactory.create(
                    new PaimonBucketWriterStrategyContext(TABLE_KEY, table, raw, user, io, contract),
                    DefaultPaimonBucketWriterRuntimeFactory.INSTANCE);
            context = new PaimonTableWriteContext(TABLE_KEY, "stop_drain", user, strategy,
                    new PaimonStreamTableCommitter(committer), io, Collections.emptyList(),
                    0L, next -> { }, compaction, PaimonNativeWriteAccess.of(raw));
        }

        void writeAndCommit(GenericRow row) throws Exception {
            context.write(row);
            context.commit();
        }

        String valueOfKey(int key) throws Exception {
            ReadBuilder builder = table.newReadBuilder();
            try (RecordReader<InternalRow> reader =
                    builder.newRead().createReader(builder.newScan().plan())) {
                RecordReader.RecordIterator<InternalRow> batch;
                while ((batch = reader.readBatch()) != null) {
                    try {
                        InternalRow row;
                        while ((row = batch.next()) != null) {
                            if (row.getInt(0) == key) {
                                return row.getString(1).toString();
                            }
                        }
                    } finally {
                        batch.releaseBatch();
                    }
                }
            }
            return null;
        }

        @Override
        public void close() throws Exception {
            try { context.close(); } catch (Throwable ignored) { }
            try { io.close(); } catch (Throwable ignored) { }
            catalog.close();
        }
    }
}
