package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.commit.PaimonAsyncCommitScheduler;
import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator;
import io.tapdata.connector.paimon.commit.PaimonServiceLifecycle;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.exception.PaimonFatalWriteException;
import io.tapdata.connector.paimon.schema.PaimonDmlImageValidator;
import io.tapdata.connector.paimon.schema.PaimonGeneratedFieldDependencies;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;
import io.tapdata.connector.paimon.write.PaimonTableCommitter;
import io.tapdata.connector.paimon.write.PaimonTableWriteContext;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVMap;
import org.apache.paimon.CoreOptions.MergeEngine;
import org.apache.paimon.fs.Path;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Regression suite for Slice 3 TLA+-verified fixes:
 * C1 (no poisoned half-batch commit on stop), C2 (scheduler stop race), C3 (validateBatch UPDATE_BEFORE),
 * C5 (pre-close retain shuts down scheduler), C6 (preflight pre-scan failure completes Scope),
 * H1 (bounded quiescence wait exits close worker), H5 (double init does not kill running service),
 * H7 (removeProtocol preserves bare endpoints), and CL (JVM-wide physical owner registry).
 */
class PaimonLifecycleHardeningTest {

    @Test
    void c1StopMustNotCommitBufferedRowsAfterPriorStickyWriteFailure() throws Exception {
        PaimonConfig config = baseConfig();
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();

        PaimonBucketWriterStrategy strategy = mock(PaimonBucketWriterStrategy.class);
        PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        when(strategy.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
        PaimonTableWriteContext context = new PaimonTableWriteContext(
                "default.t", "t", "u", strategy, committer, null, Collections.emptyList(), 0L);
        PaimonStopResources resources = (PaimonStopResources) field(service, "stopResources");
        PaimonStopController controller = (PaimonStopController) field(service, "stopController");
        PaimonStopResources.Scope scope = resources.scope("default.t", controller);
        scope.reserve("ctx").bind(context);
        context.attachStopScope(scope);
        @SuppressWarnings("unchecked")
        Map<String, PaimonTableWriteContext> contexts =
                (Map<String, PaimonTableWriteContext>) field(service, "tableWriteContexts");
        contexts.put("default.t", context);
        // Simulate prior micro-batch buffered rows AND mid-batch conversion failure where context.failed is still false.
        ((PaimonMicroBatchCoordinator) field(service, "microBatchCoordinator")).acceptInitial("default.t", 5);
        Method recordSticky = PaimonService.class.getDeclaredMethod("recordStickyFailure", Throwable.class);
        recordSticky.setAccessible(true);
        RuntimeException conversionFailure = new RuntimeException("row conversion failed at row k+1");
        recordSticky.invoke(service, conversionFailure);

        assertSame(conversionFailure, assertThrows(RuntimeException.class, service::close));
        verify(strategy, never()).prepareCommit(anyLong());
        verify(committer, never()).commit(anyLong(), anyList());
        assertTrue(context.cleanupComplete());
    }

    @Test
    void c2FlushScheduledTableDuringStopWindowMustNotPoisonCleanStop() throws Exception {
        PaimonConfig config = baseConfig();
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();
        // Enter STOPPING before scheduler tick fires.
        ((PaimonServiceLifecycle) field(service, "lifecycle")).beginStopping();
        Method flush = PaimonService.class.getDeclaredMethod("flushScheduledTable", String.class);
        flush.setAccessible(true);
        assertDoesNotThrow(() -> flush.invoke(service, "default.t"));
        assertNull(((java.util.concurrent.atomic.AtomicReference<?>) field(service, "stickyWriteFailure")).get(),
                "C2: scheduler rejection during STOPPING must not poison stickyWriteFailure");
        assertDoesNotThrow(service::close);
    }

    @Test
    void c3ValidateBatchMustEnforceUpdateBeforeWhenFullChangelogRequired() {
        RowType rowType = RowType.of(
                new DataField(0, "id", DataTypes.INT().notNull()),
                new DataField(1, "pt", DataTypes.STRING().notNull()),
                new DataField(2, "v", DataTypes.STRING()));
        PaimonWriteSemanticContract contract = new PaimonWriteSemanticContract(
                BucketMode.HASH_FIXED,
                false,
                MergeEngine.DEDUPLICATE,
                org.apache.paimon.CoreOptions.ChangelogProducer.INPUT,
                true,   // fullChangelogRequired
                rowType,
                new java.util.LinkedHashSet<>(Arrays.asList("id", "pt")),
                Collections.emptySet(),
                Collections.singleton("id"),
                Collections.singleton("pt"),
                null,
                -1);
        TapTable tapTable = new TapTable("t");
        LinkedHashMap<String, TapField> fields = new LinkedHashMap<>();
        fields.put("id", new TapField("id", "INT"));
        fields.put("pt", new TapField("pt", "STRING"));
        fields.put("v", new TapField("v", "STRING"));
        tapTable.setNameFieldMap(fields);

        TapUpdateRecordEvent missingBefore = TapUpdateRecordEvent.create()
                .table("t")
                .after(mapOf("id", 1, "pt", "p2", "v", "new"));

        assertThrows(PaimonFatalWriteException.class, () -> PaimonDmlImageValidator.validateBatch(
                "default.t", contract, PaimonGeneratedFieldDependencies.none(),
                tapTable, Collections.singletonList(missingBefore)));
    }

    @Test
    void c5PreCloseRetainMustStillShutDownAsyncCommitScheduler() throws Exception {
        PaimonConfig config = baseConfig();
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();
        PaimonAsyncCommitScheduler scheduler = mock(PaimonAsyncCommitScheduler.class);
        setField(service, "asyncCommitScheduler", scheduler);

        PaimonStopController controller = (PaimonStopController) field(service, "stopController");
        controller.retain(new RuntimeException("pre-close reader close failed"), service);

        assertThrows(RuntimeException.class, service::close);
        verify(scheduler, atLeastOnce()).initiateShutdown();
    }

    @Test
    void c6PreflightFailureBeforeScanMustCompleteScopeWithoutPoisoningStopResources() throws Exception {
        PaimonStopController controller = new PaimonStopController("c6", 10, 5, 2);
        PaimonStopResources resources = new PaimonStopResources();
        PaimonStopResources.Scope scope = resources.scope("preflight default.t", controller);
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.location()).thenReturn(new Path("/tmp/wh/default.db/t"));
        when(table.uuid()).thenReturn(null); // Throws NullPointerException before scan!
        @SuppressWarnings("unchecked")
        KVMap<Object> stateMap = mock(KVMap.class);

        assertThrows(NullPointerException.class, () -> PaimonDynamicBucketPreflight.ensureHashDynamicValidated(
                stateMap, "/tmp/wh", "default.t", table, "/tmp", scope));
        assertTrue(resources.isEmpty(), "C6: pre-scan preflight failure must complete its Scope");
        assertFalse(controller.isRetained());
    }

    @Test
    void h1HungIngressTimeoutMustLetCloseWorkerExitPromptly() throws Exception {
        PaimonConfig config = baseConfig();
        config.setStopTimeoutSeconds(1);
        config.setFinalCompactionTimeoutSeconds(1);
        config.setCompactionCancelGraceSeconds(1);
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();

        PaimonServiceLifecycle lifecycle = (PaimonServiceLifecycle) field(service, "lifecycle");
        PaimonServiceLifecycle.Ingress hungIngress = lifecycle.enter("hung-ingress");
        try {
            assertThrows(Exception.class, service::close);
            PaimonStopController controller = (PaimonStopController) field(service, "stopController");
            assertNotNull(controller.worker);
            controller.worker.join(TimeUnit.SECONDS.toMillis(3));
            assertFalse(controller.worker.isAlive(),
                    "H1: close worker must exit on STOP timeout instead of parking forever in awaitQuiescence()");
        } finally {
            hungIngress.close();
        }
    }

    @Test
    void h5CallingInitTwiceOnRunningServiceMustNotPoisonOrCloseLiveService() throws Exception {
        PaimonConfig config = baseConfig();
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();

        IllegalStateException error = assertThrows(IllegalStateException.class, service::init);
        assertTrue(error.getMessage().contains("RUNNING"));
        assertEquals(PaimonServiceLifecycle.State.RUNNING,
                ((PaimonServiceLifecycle) field(service, "lifecycle")).state(),
                "H5: double init() must leave RUNNING service alive");
        assertNull(((java.util.concurrent.atomic.AtomicReference<?>) field(service, "stickyWriteFailure")).get());
        assertDoesNotThrow(service::close);
    }

    @Test
    void h7RemoveProtocolMustNotCorruptStringsWithoutScheme() {
        PaimonConfig config = new PaimonConfig();
        config.setStorageType("s3");
        config.setS3Endpoint("s3.us-east-1.amazonaws.com");
        config.setWarehouse("my-bucket/warehouse");

        String conn = config.getConnectionString();
        assertTrue(conn.contains("s3.us-east-1.amazonaws.com/my-bucket/warehouse"),
                "H7: bare endpoint and warehouse without :// must not lose first 2 chars, got: " + conn);
    }

    @Test
    void codex7JvmPhysicalTableRegistryEnforcesMutualExclusionAcrossTwoIsolatedClassLoadersAndKeepsSystemPropertiesClean()
            throws Exception {
        String key = "isolated-cl-physical-hash-" + java.util.UUID.randomUUID();
        String[] cpEntries = System.getProperty("java.class.path").split(java.io.File.pathSeparator);
        java.util.List<java.net.URL> urls = new java.util.ArrayList<>();
        for (String entry : cpEntries) {
            if (!entry.trim().isEmpty()) {
                urls.add(new java.io.File(entry).toURI().toURL());
            }
        }
        java.net.URL[] urlArray = urls.toArray(new java.net.URL[0]);
        try (java.net.URLClassLoader cl1 = new java.net.URLClassLoader(urlArray, ClassLoader.getPlatformClassLoader());
             java.net.URLClassLoader cl2 = new java.net.URLClassLoader(urlArray, ClassLoader.getPlatformClassLoader())) {
            Class<?> reg1 = cl1.loadClass(PaimonJvmPhysicalTableRegistry.class.getName());
            Class<?> reg2 = cl2.loadClass(PaimonJvmPhysicalTableRegistry.class.getName());
            assertNotSame(reg1, reg2, "must be distinct classes loaded by two isolated ClassLoaders");

            Method m1 = reg1.getDeclaredMethod("activeOwners");
            Method m2 = reg2.getDeclaredMethod("activeOwners");
            m1.setAccessible(true);
            m2.setAccessible(true);
            @SuppressWarnings("unchecked")
            java.util.concurrent.ConcurrentMap<String, String> owners1 =
                    (java.util.concurrent.ConcurrentMap<String, String>) m1.invoke(null);
            @SuppressWarnings("unchecked")
            java.util.concurrent.ConcurrentMap<String, String> owners2 =
                    (java.util.concurrent.ConcurrentMap<String, String>) m2.invoke(null);
            try {
                assertNull(owners1.putIfAbsent(key, "cl1-owner:default.t"));
                assertEquals("cl1-owner:default.t", owners2.putIfAbsent(key, "cl2-owner:default.t"),
                        "Codex #7: isolated CL2 must observe CL1's active physical table owner");
                // Standard Properties.store() must not fail with ClassCastException!
                java.io.StringWriter out = new java.io.StringWriter();
                assertDoesNotThrow(() -> System.getProperties().store(out, "verify-no-non-string-values"));
                assertFalse(owners2.remove(key, "cl2-owner:default.t"), "CL2 cannot release CL1's owner token");
                assertTrue(owners1.remove(key, "cl1-owner:default.t"));
                assertNull(owners2.putIfAbsent(key, "cl2-owner:default.t"),
                        "CL2 may acquire ownership once CL1 releases it");
            } finally {
                owners1.remove(key);
                owners2.remove(key);
            }
        }
    }

    @Test
    void codex4WaitingSchedulerMustNotCommitPartialBatchAfterMidBatchConversionFailure() throws Exception {
        PaimonConfig config = baseConfig();
        config.setBatchAccumulationSize(100);
        config.setCommitIntervalMs(10);
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 1_000L, () -> { });
        service.startForTest();

        PaimonBucketWriterStrategy strategy = mock(PaimonBucketWriterStrategy.class);
        PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        RowType rowType = RowType.of(
                new DataField(0, "id", DataTypes.INT().notNull()),
                new DataField(1, "name", DataTypes.STRING()));
        PaimonWriteSemanticContract contract = new PaimonWriteSemanticContract(
                BucketMode.HASH_FIXED, false, MergeEngine.DEDUPLICATE,
                org.apache.paimon.CoreOptions.ChangelogProducer.NONE, false, rowType,
                Collections.singleton("id"), Collections.emptySet(),
                Collections.singleton("id"), Collections.emptySet(), null, -1);
        when(strategy.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
        when(strategy.writeSemanticContract()).thenReturn(contract);
        PaimonTableWriteContext context = new PaimonTableWriteContext(
                "default.t", "t", "u", strategy, committer, null, Collections.emptyList(), 0L);
        PaimonStopResources resources = (PaimonStopResources) field(service, "stopResources");
        PaimonStopController controller = (PaimonStopController) field(service, "stopController");
        PaimonStopResources.Scope scope = resources.scope("default.t", controller);
        scope.reserve("ctx").bind(context);
        context.attachStopScope(scope);
        @SuppressWarnings("unchecked")
        Map<String, PaimonTableWriteContext> contexts =
                (Map<String, PaimonTableWriteContext>) field(service, "tableWriteContexts");
        contexts.put("default.t", context);

        // Prior CDC batch already buffered and due for scheduled flush!
        PaimonMicroBatchCoordinator coordinator =
                (PaimonMicroBatchCoordinator) field(service, "microBatchCoordinator");
        coordinator.acceptCdc("default.t", 1, Collections.singleton("lane-1"), 0L);

        // Pause inside row 1's strategy.write() so scheduler queues on commitLocks["default.t"].
        java.util.concurrent.CountDownLatch writeEntered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch releaseWrite = new java.util.concurrent.CountDownLatch(1);
        doAnswer(inv -> {
            writeEntered.countDown();
            assertTrue(releaseWrite.await(5, TimeUnit.SECONDS));
            return null;
        }).when(strategy).write(any());

        TapTable tapTable = new TapTable("t");
        LinkedHashMap<String, TapField> fields = new LinkedHashMap<>();
        fields.put("id", new TapField("id", "INT"));
        fields.put("name", new TapField("name", "STRING"));
        tapTable.setNameFieldMap(fields);

        io.tapdata.entity.event.dml.TapInsertRecordEvent goodRow =
                io.tapdata.entity.event.dml.TapInsertRecordEvent.create().table("t")
                        .after(mapOf("id", 1, "name", "ok"));
        goodRow.addInfo(io.tapdata.entity.event.dml.TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
        goodRow.addInfo("nodeIds", Collections.singletonList("lane-1"));
        // Row 2 has an unconvertible string for INT id -> throws during conversion AFTER row 1 wrote!
        io.tapdata.entity.event.dml.TapInsertRecordEvent badRow =
                io.tapdata.entity.event.dml.TapInsertRecordEvent.create().table("t")
                        .after(mapOf("id", "not-an-int", "name", "bad"));
        badRow.addInfo(io.tapdata.entity.event.dml.TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
        badRow.addInfo("nodeIds", Collections.singletonList("lane-1"));

        io.tapdata.pdk.apis.context.TapConnectorContext ctx = mock(io.tapdata.pdk.apis.context.TapConnectorContext.class);
        when(ctx.getLog()).thenReturn(mock(Log.class));
        @SuppressWarnings("unchecked")
        KVMap<Object> stateMap = mock(KVMap.class);
        when(ctx.getStateMap()).thenReturn(stateMap);

        java.util.concurrent.atomic.AtomicReference<Throwable> writerErr = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<Throwable> schedErr = new java.util.concurrent.atomic.AtomicReference<>();
        Thread writerThread = new Thread(() -> {
            try {
                service.writeRecords(Arrays.asList(goodRow, badRow), tapTable, ctx);
            } catch (Throwable t) {
                writerErr.set(t);
            }
        });
        Method flush = PaimonService.class.getDeclaredMethod("flushScheduledTable", String.class);
        flush.setAccessible(true);
        Thread schedThread = new Thread(() -> {
            try {
                flush.invoke(service, "default.t");
            } catch (java.lang.reflect.InvocationTargetException ite) {
                schedErr.set(ite.getCause());
            } catch (Throwable t) {
                schedErr.set(t);
            }
        });

        writerThread.start();
        assertTrue(writeEntered.await(3, TimeUnit.SECONDS));
        schedThread.start();
        // Wait until scheduler thread is actually blocked on commitLocks["default.t"].
        long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (schedThread.getState() != Thread.State.BLOCKED && System.nanoTime() < waitEnd) {
            Thread.sleep(5);
        }
        assertEquals(Thread.State.BLOCKED, schedThread.getState(), "scheduler must be contending on commitLock");
        releaseWrite.countDown();
        writerThread.join(3000);
        schedThread.join(3000);

        assertNotNull(writerErr.get(), "bad row conversion must fail writeRecords");
        assertNotNull(schedErr.get(), "Codex #4: waiting scheduler must see sticky failure immediately upon lock handoff");
        verify(strategy, never()).prepareCommit(anyLong());
        verify(committer, never()).commit(anyLong(), anyList());
    }

    @Test
    void codex5CleanupMustBroadcastCancellationToLaterTablesWhileFirstTableBlocks() throws Exception {
        PaimonConfig config = baseConfig();
        config.setStopTimeoutSeconds(10);
        config.setFinalCompactionTimeoutSeconds(5);
        config.setCompactionCancelGraceSeconds(2);
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();

        PaimonStopResources resources = (PaimonStopResources) field(service, "stopResources");
        PaimonStopController controller = (PaimonStopController) field(service, "stopController");
        @SuppressWarnings("unchecked")
        Map<String, PaimonTableWriteContext> contexts =
                (Map<String, PaimonTableWriteContext>) field(service, "tableWriteContexts");

        io.tapdata.connector.paimon.write.PaimonCompactionLifecycle lcA =
                io.tapdata.connector.paimon.write.PaimonCompactionLifecycle.forTable("default.a");
        io.tapdata.connector.paimon.write.PaimonCompactionLifecycle lcB =
                io.tapdata.connector.paimon.write.PaimonCompactionLifecycle.forTable("default.b");

        java.util.concurrent.CountDownLatch aEntered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch aRelease = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch bEntered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch bCancelled = new java.util.concurrent.CountDownLatch(1);

        lcA.compactionExecutor().submit(new org.apache.paimon.compact.CompactTask(null) {
            @Override
            protected org.apache.paimon.compact.CompactResult doCompact() {
                aEntered.countDown();
                while (true) {
                    try { aRelease.await(); break; } catch (InterruptedException ignored) { }
                }
                return new org.apache.paimon.compact.CompactResult(Collections.emptyList(), Collections.emptyList());
            }
        });
        lcB.compactionExecutor().submit(new org.apache.paimon.compact.CompactTask(null) {
            @Override
            protected org.apache.paimon.compact.CompactResult doCompact() throws Exception {
                bEntered.countDown();
                try {
                    new java.util.concurrent.CountDownLatch(1).await();
                } catch (InterruptedException e) {
                    bCancelled.countDown();
                    throw e;
                }
                return new org.apache.paimon.compact.CompactResult(Collections.emptyList(), Collections.emptyList());
            }
        });
        assertTrue(aEntered.await(3, TimeUnit.SECONDS));
        assertTrue(bEntered.await(3, TimeUnit.SECONDS));

        for (String name : new String[] {"a", "b"}) {
            io.tapdata.connector.paimon.write.PaimonCompactionLifecycle lc = "a".equals(name) ? lcA : lcB;
            PaimonTableWriteContext ctx = new PaimonTableWriteContext("default." + name, name, "u",
                    mock(PaimonBucketWriterStrategy.class), mock(PaimonTableCommitter.class),
                    null, Collections.emptyList(), 0L, PaimonTableWriteContext.CommitStateStore.NOOP, lc);
            PaimonStopResources.Scope scope = resources.scope("default." + name, controller);
            scope.reserve("ctx").bind(ctx);
            ctx.attachStopScope(scope);
            contexts.put("default." + name, ctx);
        }

        Thread closer = new Thread(() -> {
            try { service.close(); } catch (Throwable ignored) { }
        });
        closer.start();
        try {
            assertTrue(bCancelled.await(3, TimeUnit.SECONDS),
                    "Codex #5: Table B must receive compaction cancellation immediately even while Table A is still blocked");
            assertTrue(lcB.awaitTermination(TimeUnit.SECONDS.toNanos(3)),
                    "Table B compaction executor should terminate in parallel while Table A is held");
        } finally {
            aRelease.countDown();
            closer.join(5000);
        }
    }

    @Test
    void codex2StreamReadMustNotAdvanceCheckpointOnPartialLastSplitAndMustEmitOnExactBatchMultiple() throws Exception {
        PaimonConfig config = baseConfig();
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();

        org.apache.paimon.catalog.Catalog catalog = mock(org.apache.paimon.catalog.Catalog.class);
        setField(service, "catalog", catalog);
        FileStoreTable table = mock(FileStoreTable.class);
        when(catalog.getTable(any())).thenReturn(table);
        RowType rowType = RowType.of(new DataField(0, "id", DataTypes.INT()));
        when(table.rowType()).thenReturn(rowType);

        org.apache.paimon.table.source.ReadBuilder readBuilder = mock(org.apache.paimon.table.source.ReadBuilder.class);
        org.apache.paimon.table.source.StreamTableScan scan = mock(org.apache.paimon.table.source.StreamTableScan.class);
        org.apache.paimon.table.source.TableRead tableRead = mock(org.apache.paimon.table.source.TableRead.class);
        when(table.newReadBuilder()).thenReturn(readBuilder);
        when(readBuilder.newStreamScan()).thenReturn(scan);
        when(readBuilder.newRead()).thenReturn(tableRead);

        org.apache.paimon.table.source.Split split = mock(org.apache.paimon.table.source.Split.class);
        org.apache.paimon.table.source.TableScan.Plan plan = () -> Collections.singletonList(split);
        when(scan.plan()).thenReturn(plan);
        // Paimon already advances checkpoint() to 11 when plan() returns snapshot 10's splits!
        when(scan.checkpoint()).thenReturn(11L);

        java.util.concurrent.atomic.AtomicBoolean running = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.concurrent.atomic.AtomicInteger batchReads = new java.util.concurrent.atomic.AtomicInteger(0);
        @SuppressWarnings("unchecked")
        org.apache.paimon.reader.RecordReader<org.apache.paimon.data.InternalRow> partialReader =
                new org.apache.paimon.reader.RecordReader<org.apache.paimon.data.InternalRow>() {
                    @Override
                    public RecordIterator<org.apache.paimon.data.InternalRow> readBatch() {
                        int n = batchReads.incrementAndGet();
                        if (n == 1) {
                            return new RecordIterator<org.apache.paimon.data.InternalRow>() {
                                boolean delivered;
                                @Override
                                public org.apache.paimon.data.InternalRow next() {
                                    if (delivered) { return null; }
                                    delivered = true;
                                    return org.apache.paimon.data.GenericRow.of(1);
                                }
                                @Override
                                public void releaseBatch() {
                                    // Stop streamRead BETWEEN batch 1 and batch 2 while batch 2 remains unread!
                                    running.set(false);
                                }
                            };
                        }
                        return null;
                    }
                    @Override public void close() { }
                };
        when(tableRead.createReader(split)).thenReturn(partialReader);

        io.tapdata.pdk.apis.context.TapConnectorContext ctx = mock(io.tapdata.pdk.apis.context.TapConnectorContext.class);
        when(ctx.getLog()).thenReturn(mock(Log.class));
        io.tapdata.entity.utils.cache.KVReadOnlyMap<TapTable> tableMap = mock(io.tapdata.entity.utils.cache.KVReadOnlyMap.class);
        TapTable tapTable = new TapTable("t");
        tapTable.setNameFieldMap(new LinkedHashMap<>(Collections.singletonMap("id", new TapField("id", "INT"))));
        when(tableMap.get("t")).thenReturn(tapTable);
        when(ctx.getTableMap()).thenReturn(tableMap);

        java.util.List<Map<String, Object>> emittedOffsets = new java.util.ArrayList<>();
        Map<String, Object> initialOffset = Collections.singletonMap("t", 10L);
        service.streamRead(Collections.singletonList("t"), initialOffset, 10,
                (events, offset) -> emittedOffsets.add(new LinkedHashMap<>((Map<String, Object>) offset)),
                ctx, running::get);

        assertFalse(emittedOffsets.isEmpty());
        for (Map<String, Object> offset : emittedOffsets) {
            assertEquals(10L, offset.get("t"),
                    "Codex #2: partial last split stopped between batches MUST NOT advance checkpoint from 10 to 11");
        }

        // Part 2: Complete snapshot whose exact row count == eventBatchSize (2) MUST publish advanced checkpoint 11!
        emittedOffsets.clear();
        running.set(true);
        java.util.concurrent.atomic.AtomicInteger exactReads = new java.util.concurrent.atomic.AtomicInteger(0);
        org.apache.paimon.reader.RecordReader<org.apache.paimon.data.InternalRow> exactReader =
                new org.apache.paimon.reader.RecordReader<org.apache.paimon.data.InternalRow>() {
                    @Override
                    public RecordIterator<org.apache.paimon.data.InternalRow> readBatch() {
                        if (exactReads.incrementAndGet() == 1) {
                            return new RecordIterator<org.apache.paimon.data.InternalRow>() {
                                int i = 0;
                                @Override
                                public org.apache.paimon.data.InternalRow next() {
                                    return i < 2 ? org.apache.paimon.data.GenericRow.of(++i) : null;
                                }
                                @Override public void releaseBatch() { }
                            };
                        }
                        return null;
                    }
                    @Override public void close() { }
                };
        when(tableRead.createReader(split)).thenReturn(exactReader);
        service.streamRead(Collections.singletonList("t"), initialOffset, 2,
                (events, offset) -> {
                    emittedOffsets.add(new LinkedHashMap<>((Map<String, Object>) offset));
                    running.set(false);
                },
                ctx, running::get);

        assertEquals(1, emittedOffsets.size());
        assertEquals(11L, emittedOffsets.get(0).get("t"),
                "Codex #2: completed snapshot filling exact eventBatchSize must emit advanced checkpoint 11");
    }

    @Test
    void codex3ColdWriteMustReloadTableUnderCommitLockAfterConcurrentDdl() throws Exception {
        PaimonConfig config = baseConfig();
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();

        org.apache.paimon.catalog.Catalog catalog = mock(org.apache.paimon.catalog.Catalog.class);
        setField(service, "catalog", catalog);
        FileStoreTable droppedGen = mock(FileStoreTable.class);
        FileStoreTable recreatedGen = mock(FileStoreTable.class);
        when(droppedGen.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
        when(recreatedGen.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
        // Second call (inside commitLock in resolveAndValidateDmlBatch) observes the recreated table
        // instead of reusing the unlocked first lookup from dynamicSourceIngressGuard.
        java.util.concurrent.atomic.AtomicInteger lookups = new java.util.concurrent.atomic.AtomicInteger();
        when(catalog.getTable(any())).thenAnswer(inv -> {
            int n = lookups.incrementAndGet();
            if (n == 1) {
                return droppedGen;
            }
            // Return recreatedGen whose schema triggers a deterministic error proving recreatedGen was inspected
            throw new org.apache.paimon.catalog.Catalog.TableNotExistException(
                    org.apache.paimon.catalog.Identifier.create("default", "t"));
        });

        TapTable tapTable = new TapTable("t");
        tapTable.setNameFieldMap(new LinkedHashMap<>(Collections.singletonMap("id", new TapField("id", "INT"))));
        io.tapdata.entity.event.dml.TapInsertRecordEvent insert =
                io.tapdata.entity.event.dml.TapInsertRecordEvent.create().table("t").after(mapOf("id", 1));
        insert.addInfo(io.tapdata.entity.event.dml.TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
        io.tapdata.pdk.apis.context.TapConnectorContext ctx = mock(io.tapdata.pdk.apis.context.TapConnectorContext.class);
        when(ctx.getLog()).thenReturn(mock(Log.class));
        @SuppressWarnings("unchecked")
        KVMap<Object> stateMap = mock(KVMap.class);
        when(ctx.getStateMap()).thenReturn(stateMap);

        assertThrows(org.apache.paimon.catalog.Catalog.TableNotExistException.class,
                () -> service.writeRecords(Collections.singletonList(insert), tapTable, ctx),
                "Codex #3: cold write must re-read catalog under commitLock and observe a concurrent drop instead of installing a writer for droppedGen");
        assertEquals(2, lookups.get());
    }

    @Test
    void critical1StopDeadlineMustNotBlockOnSlowJmxNotificationListener() throws Exception {
        PaimonService service = new PaimonService(baseConfig(), mock(Log.class), () -> 100L, () -> { });
        service.startForTest();
        PaimonStopController controller = (PaimonStopController) field(service, "stopController");

        String uniquePath = "file:///tmp/paimon-jmx-nonblock-" + java.util.UUID.randomUUID();
        String expectedHash = io.tapdata.connector.paimon.commit.PaimonCommitStateStore.physicalTableHash(uniquePath);
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.location()).thenReturn(new Path(uniquePath));

        java.util.concurrent.CountDownLatch registerEntered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch releaseRegister = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch unregisterEntered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch releaseUnregister = new java.util.concurrent.CountDownLatch(1);

        javax.management.NotificationListener slowListener = (notification, handback) -> {
            if (!(notification instanceof javax.management.MBeanServerNotification)) {
                return;
            }
            javax.management.ObjectName mbeanName =
                    ((javax.management.MBeanServerNotification) notification).getMBeanName();
            if (mbeanName == null || !mbeanName.toString().contains(expectedHash)) {
                return;
            }
            if (javax.management.MBeanServerNotification.REGISTRATION_NOTIFICATION.equals(notification.getType())) {
                registerEntered.countDown();
                try { releaseRegister.await(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) { }
            } else if (javax.management.MBeanServerNotification.UNREGISTRATION_NOTIFICATION.equals(notification.getType())) {
                unregisterEntered.countDown();
                try { releaseUnregister.await(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) { }
            }
        };

        javax.management.MBeanServer server = java.lang.management.ManagementFactory.getPlatformMBeanServer();
        server.addNotificationListener(javax.management.MBeanServerDelegate.DELEGATE_NAME, slowListener, null, null);
        Method register = PaimonService.class.getDeclaredMethod("registerPhysicalTableOwner", String.class, FileStoreTable.class);
        register.setAccessible(true);
        Method unregister = PaimonService.class.getDeclaredMethod("unregisterPhysicalTableOwner", String.class);
        unregister.setAccessible(true);
        java.util.concurrent.ExecutorService probeExec = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            // Phase 1: block inside JMX registration listener; STOP start/expired/diagnostics must NOT block!
            java.util.concurrent.atomic.AtomicReference<Throwable> regError = new java.util.concurrent.atomic.AtomicReference<>();
            Thread regThread = new Thread(() -> {
                try { register.invoke(service, "default.jmx_t", table); } catch (Throwable t) { regError.set(t); }
            }, "jmx-register-blocked");
            regThread.setDaemon(true);
            regThread.start();
            assertTrue(registerEntered.await(5, TimeUnit.SECONDS), "JMX listener must receive registration");

            // Must complete immediately without blocking on stopController.gate!
            probeExec.submit(() -> {
                controller.start();
                controller.expired();
                controller.diagnostics();
            }).get(1, TimeUnit.SECONDS);

            releaseRegister.countDown();
            regThread.join(5000);
            assertNull(regError.get(), "registration must complete cleanly once listener finishes");

            // Phase 2: block inside JMX unregistration listener; STOP deadline/retain must NOT block!
            java.util.concurrent.atomic.AtomicReference<Throwable> unregError = new java.util.concurrent.atomic.AtomicReference<>();
            Thread unregThread = new Thread(() -> {
                try { unregister.invoke(service, "default.jmx_t"); } catch (Throwable t) { unregError.set(t); }
            }, "jmx-unregister-blocked");
            unregThread.setDaemon(true);
            unregThread.start();
            assertTrue(unregisterEntered.await(5, TimeUnit.SECONDS), "JMX listener must receive unregistration");

            probeExec.submit(() -> {
                controller.expired();
                controller.diagnostics();
            }).get(1, TimeUnit.SECONDS);

            releaseUnregister.countDown();
            unregThread.join(5000);
            assertNull(unregError.get(), "unregistration must complete cleanly once listener finishes");
        } finally {
            releaseRegister.countDown();
            releaseUnregister.countDown();
            probeExec.shutdownNow();
            server.removeNotificationListener(javax.management.MBeanServerDelegate.DELEGATE_NAME, slowListener);
            try { unregister.invoke(service, "default.jmx_t"); } catch (Throwable ignored) { }
        }
    }

    @Test
    void critical2ColdWriterMustRejectDroppedAndRecreatedTableGenerationAcrossTwoServices() throws Exception {
        String sharedLocation = "file:///tmp/paimon-two-svc-gen-" + java.util.UUID.randomUUID();
        org.apache.paimon.catalog.Identifier id = org.apache.paimon.catalog.Identifier.create("default", "t");
        RowType rowType = RowType.of(new org.apache.paimon.types.DataType[] {DataTypes.INT()}, new String[] {"id"});
        org.apache.paimon.schema.TableSchema gen1Schema = new org.apache.paimon.schema.TableSchema(
                3, 0L, rowType.getFields(), 0, Collections.emptyList(), Collections.emptyList(),
                Collections.emptyMap(), "gen1", 1000L);
        org.apache.paimon.schema.TableSchema gen2Schema = new org.apache.paimon.schema.TableSchema(
                3, 0L, rowType.getFields(), 0, Collections.emptyList(), Collections.emptyList(),
                Collections.emptyMap(), "gen2", 2000L);

        FileStoreTable gen1 = mock(FileStoreTable.class);
        when(gen1.uuid()).thenReturn(sharedLocation + ".1000");
        when(gen1.location()).thenReturn(new Path(sharedLocation));
        when(gen1.schema()).thenReturn(gen1Schema);
        when(gen1.rowType()).thenReturn(rowType);
        when(gen1.primaryKeys()).thenReturn(Collections.emptyList());
        when(gen1.partitionKeys()).thenReturn(Collections.emptyList());
        when(gen1.bucketMode()).thenReturn(BucketMode.BUCKET_UNAWARE);
        when(gen1.options()).thenReturn(Collections.emptyMap());
        when(gen1.coreOptions()).thenReturn(org.apache.paimon.CoreOptions.fromMap(Collections.emptyMap()));
        when(gen1.copyWithoutTimeTravel(anyMap())).thenReturn(gen1);

        FileStoreTable gen2 = mock(FileStoreTable.class);
        when(gen2.uuid()).thenReturn(sharedLocation + ".2000");
        when(gen2.location()).thenReturn(new Path(sharedLocation));
        when(gen2.schema()).thenReturn(gen2Schema);
        when(gen2.rowType()).thenReturn(rowType);
        when(gen2.primaryKeys()).thenReturn(Collections.emptyList());
        when(gen2.partitionKeys()).thenReturn(Collections.emptyList());
        when(gen2.bucketMode()).thenReturn(BucketMode.BUCKET_UNAWARE);
        when(gen2.options()).thenReturn(Collections.emptyMap());
        when(gen2.coreOptions()).thenReturn(org.apache.paimon.CoreOptions.fromMap(Collections.emptyMap()));
        when(gen2.copyWithoutTimeTravel(anyMap())).thenReturn(gen2);

        PaimonService serviceA = new PaimonService(baseConfig(), mock(Log.class), () -> 100L, () -> { });
        PaimonService serviceB = new PaimonService(baseConfig(), mock(Log.class), () -> 100L, () -> { });
        serviceA.startForTest();
        serviceB.startForTest();

        java.util.concurrent.atomic.AtomicReference<FileStoreTable> liveTable =
                new java.util.concurrent.atomic.AtomicReference<>(gen1);
        org.apache.paimon.catalog.Catalog catalogA = mock(org.apache.paimon.catalog.Catalog.class);
        org.apache.paimon.catalog.Catalog catalogB = mock(org.apache.paimon.catalog.Catalog.class);
        setField(serviceA, "catalog", catalogA);
        setField(serviceB, "catalog", catalogB);

        when(catalogB.getTable(id)).thenReturn(gen1);
        doAnswer(dropInv -> {
            liveTable.set(gen2);
            return null;
        }).when(catalogB).dropTable(id, true);

        // Interleaving: Service A loads gen1 under its local commitLock; BEFORE A registers JVM
        // physical ownership, Service B acquires ownership, drops & recreates table to gen2, and
        // releases ownership; then Service A registers ownership and MUST reject stale gen1 on revalidation!
        java.util.concurrent.atomic.AtomicInteger lookupsA = new java.util.concurrent.atomic.AtomicInteger();
        when(catalogA.getTable(id)).thenAnswer(inv -> {
            int n = lookupsA.incrementAndGet();
            if (n == 1) {
                FileStoreTable stale = liveTable.get();
                // Service B drops and recreates the table at the same location.
                serviceB.dropTable("t");
                return stale;
            }
            return liveTable.get();
        });

        @SuppressWarnings("unchecked")
        KVMap<Object> stateMapA = mock(KVMap.class);
        setField(serviceA, "boundTaskStateMap", stateMapA);

        Method getOrCreate = PaimonService.class.getDeclaredMethod(
                "getOrCreateTableWriteContext",
                String.class, String.class, org.apache.paimon.catalog.Identifier.class,
                io.tapdata.pdk.apis.context.TapConnectorContext.class,
                FileStoreTable.class, PaimonWriteSemanticContract.class);
        getOrCreate.setAccessible(true);

        java.lang.reflect.InvocationTargetException failure = assertThrows(
                java.lang.reflect.InvocationTargetException.class,
                () -> getOrCreate.invoke(serviceA, "default.t", "t", id, null, null, null),
                "Critical #2 (Round 2): cold writer must reject stale gen1 after Service B dropped/recreated table");
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(failure.getCause().getMessage().contains("generation changed"));
        // Verify Service A released physical owner and did not install any writer context!
        assertTrue(((Map<?, ?>) field(serviceA, "tableWriteContexts")).isEmpty());
        assertTrue(((Map<?, ?>) field(serviceA, "physicalTableByLogicalTable")).isEmpty());
        assertNull(PaimonJvmPhysicalTableRegistry.activeOwners().get(
                io.tapdata.connector.paimon.commit.PaimonCommitStateStore.physicalTableHash(sharedLocation)));
    }

    @Test
    void required1StopMustImmediatelyCancelCompactionOwnedByInProgressDdlClose() throws Exception {
        PaimonConfig config = baseConfig();
        config.setStopTimeoutSeconds(30);
        config.setFinalCompactionTimeoutSeconds(20);
        config.setCompactionCancelGraceSeconds(5);
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { });
        service.startForTest();

        org.apache.paimon.catalog.Catalog catalog = mock(org.apache.paimon.catalog.Catalog.class);
        setField(service, "catalog", catalog);

        PaimonStopResources resources = (PaimonStopResources) field(service, "stopResources");
        PaimonStopController controller = (PaimonStopController) field(service, "stopController");
        PaimonStopResources.Scope scope = resources.scope("default.t", controller);
        io.tapdata.connector.paimon.write.PaimonCompactionLifecycle compactionLifecycle =
                io.tapdata.connector.paimon.write.PaimonCompactionLifecycle.forTable("default.t");
        compactionLifecycle.attachStopController(controller);

        java.util.concurrent.CountDownLatch compactionRunning = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch compactionInterrupted = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.Future<org.apache.paimon.compact.CompactResult> taskFuture =
                compactionLifecycle.compactionExecutor().submit(new org.apache.paimon.compact.CompactTask(null) {
                    @Override
                    protected org.apache.paimon.compact.CompactResult doCompact() throws Exception {
                        compactionRunning.countDown();
                        try {
                            new java.util.concurrent.CountDownLatch(1).await(60, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            compactionInterrupted.countDown();
                            throw e;
                        }
                        return new org.apache.paimon.compact.CompactResult();
                    }
                });
        assertTrue(compactionRunning.await(5, TimeUnit.SECONDS));

        PaimonBucketWriterStrategy strategy = mock(PaimonBucketWriterStrategy.class);
        PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        when(strategy.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
        io.tapdata.connector.paimon.write.PaimonNativeWriteAccess nativeWrite =
                mock(io.tapdata.connector.paimon.write.PaimonNativeWriteAccess.class);
        when(nativeWrite.syncAll(any())).thenAnswer(inv -> {
            try {
                taskFuture.get();
                return Collections.emptyList();
            } catch (Throwable t) {
                return Collections.singletonList(t);
            }
        });
        PaimonTableWriteContext context = new PaimonTableWriteContext(
                "default.t", "t", "u", strategy, committer, null, Collections.emptyList(),
                0L, PaimonTableWriteContext.CommitStateStore.NOOP, compactionLifecycle, nativeWrite);
        context.attachStopScope(scope);
        @SuppressWarnings("unchecked")
        Map<String, PaimonTableWriteContext> contexts =
                (Map<String, PaimonTableWriteContext>) field(service, "tableWriteContexts");
        contexts.put("default.t", context);
        @SuppressWarnings("unchecked")
        java.util.Set<PaimonTableWriteContext> closingContexts =
                (java.util.Set<PaimonTableWriteContext>) field(service, "closingContexts");

        // Start DDL (dropTable) on Thread 1: it detaches context from tableWriteContexts into
        // closingContexts and blocks in WAIT_COMPACTION waiting for the running CompactTask.
        java.util.concurrent.atomic.AtomicReference<Throwable> ddlError = new java.util.concurrent.atomic.AtomicReference<>();
        Thread ddlThread = new Thread(() -> {
            try {
                service.dropTable("t");
            } catch (Throwable t) {
                ddlError.set(t);
            }
        }, "ddl-in-progress");
        ddlThread.setDaemon(true);
        ddlThread.start();

        // Wait until DDL has detached the context from tableWriteContexts into closingContexts.
        long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < waitDeadline
                && (!contexts.isEmpty() || !closingContexts.contains(context))) {
            Thread.sleep(10);
        }
        assertTrue(contexts.isEmpty(), "DDL must have detached context from tableWriteContexts");
        assertTrue(closingContexts.contains(context), "detached DDL context must be tracked in closingContexts");

        // Now trigger STOP concurrently: it MUST immediately cancel the detached DDL context's
        // compaction instead of timing out waiting for ingress quiescence!
        long stopStartNanos = System.nanoTime();
        service.close();
        long stopElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStartNanos);

        ddlThread.join(5000);
        assertTrue(compactionInterrupted.await(2, TimeUnit.SECONDS),
                "Required #1 (Round 2): STOP must interrupt compaction owned by detached DDL close");
        assertFalse(ddlThread.isAlive(), "DDL thread must exit promptly once compaction is cancelled");
        assertTrue(stopElapsedMs < 5000,
                "Required #1 (Round 2): STOP must complete promptly instead of hanging until timeout, took=" + stopElapsedMs + "ms");
        assertTrue(closingContexts.isEmpty());
    }

    @Test
    void critical1Round3RealCachingCatalogsMustNotDefeatPostOwnerGenerationRevalidation(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path warehouseDir) throws Exception {
        PaimonConfig cfgA = new PaimonConfig();
        cfgA.setDatabase("default");
        cfgA.setWarehouse(warehouseDir.toUri().toString());
        cfgA.setStorageType("local");
        PaimonConfig cfgB = new PaimonConfig();
        cfgB.setDatabase("default");
        cfgB.setWarehouse(warehouseDir.toUri().toString());
        cfgB.setStorageType("local");

        PaimonService serviceA = new PaimonService(cfgA, mock(Log.class), () -> 100L, () -> { });
        PaimonService serviceB = new PaimonService(cfgB, mock(Log.class), () -> 100L, () -> { });
        serviceA.init();
        serviceB.init();
        try {
            org.apache.paimon.catalog.Catalog catA = (org.apache.paimon.catalog.Catalog) field(serviceA, "catalog");
            org.apache.paimon.catalog.Catalog catB = (org.apache.paimon.catalog.Catalog) field(serviceB, "catalog");
            assertInstanceOf(org.apache.paimon.catalog.CachingCatalog.class, catA,
                    "Paimon 1.3.2 CatalogFactory must create a real CachingCatalog by default");
            assertInstanceOf(org.apache.paimon.catalog.CachingCatalog.class, catB);

            org.apache.paimon.catalog.Identifier id = org.apache.paimon.catalog.Identifier.create("default", "cached_t");
            catA.createDatabase("default", true);
            org.apache.paimon.schema.Schema schemaGen1 = org.apache.paimon.schema.Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .comment("gen1")
                    .build();
            catA.createTable(id, schemaGen1, false);

            // Warm Service A's CachingCatalog with gen1.
            FileStoreTable cachedGen1 = (FileStoreTable) catA.getTable(id);

            // Service B drops and recreates the table at the same location with gen2!
            serviceB.dropTable("cached_t");
            org.apache.paimon.schema.Schema schemaGen2 = org.apache.paimon.schema.Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("v2", DataTypes.STRING())
                    .comment("gen2")
                    .build();
            catB.createTable(id, schemaGen2, false);

            // Prove Service A's CachingCatalog STILL returns stale gen1 before revalidation!
            assertSame(cachedGen1, catA.getTable(id),
                    "Service A's CachingCatalog still caches stale gen1 after Service B's drop/recreate");

            @SuppressWarnings("unchecked")
            KVMap<Object> stateMapA = mock(KVMap.class);
            setField(serviceA, "boundTaskStateMap", stateMapA);

            Method getOrCreate = PaimonService.class.getDeclaredMethod(
                    "getOrCreateTableWriteContext",
                    String.class, String.class, org.apache.paimon.catalog.Identifier.class,
                    io.tapdata.pdk.apis.context.TapConnectorContext.class,
                    FileStoreTable.class, PaimonWriteSemanticContract.class);
            getOrCreate.setAccessible(true);

            java.lang.reflect.InvocationTargetException failure = assertThrows(
                    java.lang.reflect.InvocationTargetException.class,
                    () -> getOrCreate.invoke(serviceA, "default.cached_t", "cached_t", id, null, cachedGen1, null),
                    "Critical #1 (Round 3): post-owner revalidation must bypass CachingCatalog and reject stale gen1");
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertTrue(failure.getCause().getMessage().contains("generation changed"));
            assertTrue(((Map<?, ?>) field(serviceA, "tableWriteContexts")).isEmpty());
            assertTrue(((Map<?, ?>) field(serviceA, "physicalTableByLogicalTable")).isEmpty());
            // Service A's CachingCatalog must also have been invalidated so subsequent lookup sees gen2.
            FileStoreTable refreshed = (FileStoreTable) catA.getTable(id);
            assertEquals("gen2", refreshed.schema().comment());
        } finally {
            serviceA.close();
            serviceB.close();
        }
    }

    @Test
    void required4TimestampToStreamOffsetAndPersistedCheckpointResumeMustNotReplayOrSkip() throws Exception {
        PaimonService service = new PaimonService(baseConfig(), mock(Log.class), () -> 100L, () -> { });
        service.startForTest();

        org.apache.paimon.catalog.Catalog catalog = mock(org.apache.paimon.catalog.Catalog.class);
        setField(service, "catalog", catalog);
        FileStoreTable table = mock(FileStoreTable.class);
        org.apache.paimon.FileStore<?> store = mock(org.apache.paimon.FileStore.class);
        org.apache.paimon.utils.SnapshotManager snapshotManager = mock(org.apache.paimon.utils.SnapshotManager.class);
        org.apache.paimon.Snapshot snap5 = mock(org.apache.paimon.Snapshot.class);
        when(snap5.id()).thenReturn(5L);
        when(snap5.timeMillis()).thenReturn(1700000000000L);
        when(catalog.getTable(any())).thenReturn(table);
        when(table.store()).thenReturn((org.apache.paimon.FileStore) store);
        when(store.snapshotManager()).thenReturn(snapshotManager);
        when(snapshotManager.earlierOrEqualTimeMills(1700000005000L)).thenReturn(snap5);

        // 1. Timestamp-based CDC start: earlierOrEqualTimeMills returns snapshot 5 ->
        //    timestampToStreamOffset MUST emit nextSnapshotId = 6 so snapshot 5 is NOT replayed!
        @SuppressWarnings("unchecked")
        Map<String, Object> tsOffset = (Map<String, Object>) service.timestampToStreamOffset(
                Collections.singletonList("t"), 1700000005000L, mock(Log.class));
        assertEquals(6L, tsOffset.get("t"),
                "Required #4 (Round 3): timestampToStreamOffset must emit snapshot.id() + 1");

        // Verify streamRead restores 6L directly from the timestamp offset (no replay of snapshot 5).
        org.apache.paimon.table.source.ReadBuilder readBuilder = mock(org.apache.paimon.table.source.ReadBuilder.class);
        org.apache.paimon.table.source.StreamTableScan scanFromTs = mock(org.apache.paimon.table.source.StreamTableScan.class);
        org.apache.paimon.table.source.StreamTableScan scanFromCheckpoint = mock(org.apache.paimon.table.source.StreamTableScan.class);
        when(table.newReadBuilder()).thenReturn(readBuilder);
        when(table.rowType()).thenReturn(RowType.of(DataTypes.INT()));
        when(readBuilder.newStreamScan()).thenReturn(scanFromTs, scanFromCheckpoint);
        when(readBuilder.newRead()).thenReturn(mock(org.apache.paimon.table.source.TableRead.class));

        io.tapdata.pdk.apis.context.TapConnectorContext ctx = mock(io.tapdata.pdk.apis.context.TapConnectorContext.class);
        when(ctx.getLog()).thenReturn(mock(Log.class));
        io.tapdata.entity.utils.cache.KVReadOnlyMap<TapTable> tableMap = mock(io.tapdata.entity.utils.cache.KVReadOnlyMap.class);
        TapTable tapTable = new TapTable("t");
        tapTable.setNameFieldMap(new LinkedHashMap<>(Collections.singletonMap("id", new TapField("id", "INT"))));
        when(tableMap.get("t")).thenReturn(tapTable);
        when(ctx.getTableMap()).thenReturn(tableMap);

        service.streamRead(Collections.singletonList("t"), tsOffset, 10, (e, o) -> { }, ctx, () -> false);
        verify(scanFromTs).restore(6L);

        // 2. Persisted checkpoint resume: checkpoint {t: 10L} (nextSnapshotId from streamScan.checkpoint())
        //    MUST restore 10L directly without double-incrementing to 11L!
        Map<String, Object> persistedCheckpoint = Collections.singletonMap("t", 10L);
        service.streamRead(Collections.singletonList("t"), persistedCheckpoint, 10, (e, o) -> { }, ctx, () -> false);
        verify(scanFromCheckpoint).restore(10L);
    }

    private static PaimonConfig baseConfig() {
        PaimonConfig config = new PaimonConfig();
        config.setDatabase("default");
        config.setWarehouse("/tmp/paimon-hardening-test");
        return config;
    }

    private static Map<String, Object> mapOf(Object... kvs) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kvs.length; i += 2) {
            m.put((String) kvs[i], kvs[i + 1]);
        }
        return m;
    }

    private static Object field(Object target, String name) throws Exception {
        Field f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f.get(target);
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        f.set(target, value);
    }
}
