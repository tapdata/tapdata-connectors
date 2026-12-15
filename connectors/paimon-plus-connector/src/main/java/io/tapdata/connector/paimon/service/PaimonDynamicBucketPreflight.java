package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.util.PaimonFailures;
import io.tapdata.connector.paimon.commit.PaimonCommitStateStore;

import io.tapdata.connector.paimon.exception.PaimonDynamicBucketPollutedException;
import io.tapdata.connector.paimon.util.PaimonSpillDirCleaner;
import io.tapdata.connector.paimon.write.PaimonTableWriteContextFactory.IncompleteCleanupException;
import io.tapdata.entity.utils.cache.KVMap;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.crosspartition.GlobalIndexAssigner;
import org.apache.paimon.crosspartition.IndexBootstrap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** One-time exact-primary-key pollution preflight for legacy HASH_DYNAMIC tables. */
public final class PaimonDynamicBucketPreflight {

    private static final String MARKER_PREFIX = "paimon.hash-dynamic-preflight-v1.";

    private PaimonDynamicBucketPreflight() {
    }

    public static void ensureHashDynamicValidated(
            KVMap<Object> stateMap,
            String warehouse,
            String tableKey,
            FileStoreTable table,
            String configuredTmpDirs) throws Exception {
        ensureHashDynamicValidated(stateMap, warehouse, tableKey, table, configuredTmpDirs,
                PaimonStopResources.Scope.standalone("preflight " + tableKey));
    }

    public static void ensureHashDynamicValidated(
            KVMap<Object> stateMap,
            String warehouse,
            String tableKey,
            FileStoreTable table,
            String configuredTmpDirs, PaimonStopResources.Scope scope) throws Exception {
        boolean scanDelegatedScope = false;
        try {
            String markerKey = MARKER_PREFIX + PaimonCommitStateStore.stateKey(
                    warehouse, table.location().toUri().toString());
            // FileStorePathFactory.uuid() is intentionally a per-instance random file-name prefix in
            // Paimon 1.3.1. It changes whenever the table/store is reloaded and therefore must never be
            // used as a durable table identity. Table.uuid() is the metastore UUID (or the filesystem
            // table's stable creation identity) and changes when the table is recreated.
            String expectedMarker = Objects.requireNonNull(
                    table.uuid(), "Paimon table UUID is required for HASH_DYNAMIC preflight");
            Object existing = scope.call("read preflight marker", () -> stateMap.get(markerKey));
            if (expectedMarker.equals(existing)) {
                scope.completed();
                scanDelegatedScope = true;
                return;
            }
            if (existing != null && !(existing instanceof String)) {
                throw new IllegalStateException("Invalid HASH_DYNAMIC preflight marker type");
            }

            scanDelegatedScope = true;
            validateExactPrimaryKeyUniqueness(tableKey, table, configuredTmpDirs, scope);

            if (existing == null) {
                Object raced = scope.call("save preflight marker", () -> stateMap.putIfAbsent(markerKey, expectedMarker));
                if (raced != null && !expectedMarker.equals(raced)) {
                    throw new IllegalStateException(
                            "HASH_DYNAMIC table identity changed during pollution preflight");
                }
            } else {
                // The physical path was recreated with a new Paimon table UUID. The single-writer
                // lifecycle lock permits replacing only this validation marker after a fresh scan.
                scope.run("replace preflight marker", () -> stateMap.put(markerKey, expectedMarker));
            }
            if (!expectedMarker.equals(scope.call("verify preflight marker", () -> stateMap.get(markerKey)))) {
                throw new IllegalStateException("HASH_DYNAMIC preflight marker was not durably observable");
            }
        } catch (Exception | Error failure) {
            // C6: Never orphan an empty preflight Scope in stopResources on pre-scan validation failure.
            if (!scanDelegatedScope) {
                if (scope.hasResources()) {
                    scope.retain(failure);
                } else {
                    scope.completed();
                }
            }
            throw failure;
        }
    }

    private static void validateExactPrimaryKeyUniqueness(
            String tableKey, FileStoreTable table, String configuredTmpDirs, PaimonStopResources.Scope scope) throws Exception {
        IOManager ioManager = null;
        GlobalIndexAssigner checker = null;
        List<String> spillDirs = Collections.emptyList();
        Throwable failure = null;
        boolean cleanupComplete = false;
        try {
            Long snapshotBefore = scope.call("preflight snapshot before",
                    () -> table.snapshotManager().latestSnapshotIdFromFileSystem());
            PaimonSpillDirCleaner.IOManagerBuildResult built =
                    PaimonSpillDirCleaner.resolveAndCreateIOManager(configuredTmpDirs, "preflight:" + tableKey, scope);
            ioManager = built.ioManager();
            spillDirs = built.spillDirs();
            FileStoreTable validationTable = withoutIndexTtl(table);
            checker = scope.create("allocate preflight index", () -> new GlobalIndexAssigner(validationTable));
            // 与写入策略共享约束视图；原始 IOManager 仍由本方法在 checker 关闭后释放。
            // Paimon 1.3.2 GlobalIndexAssigner.open: https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/crosspartition/GlobalIndexAssigner.java#L136
            GlobalIndexAssigner activeChecker = checker;
            IOManager confined = PaimonSpillDirCleaner.withConfinedTempDirs(ioManager, spillDirs);
            scope.run("open preflight index", () -> activeChecker.open(
                    0L, confined, 1, 0, (row, bucket) -> { }));
            try (RecordReader<InternalRow> reader =
                         new PaimonGuardedReader<>(scope.create("allocate preflight reader",
                                () -> new IndexBootstrap(validationTable).bootstrap(1, 0)),
                                scope, false)) {
                RecordReader.RecordIterator<InternalRow> batch;
                while ((batch = reader.readBatch()) != null) {
                    try {
                        InternalRow row;
                        while ((row = batch.next()) != null) {
                            InternalRow key = row;
                            scope.run("preflight bootstrap key", () -> activeChecker.bootstrapKey(key));
                        }
                    } finally {
                        batch.releaseBatch();
                    }
                }
            }
            scope.run("preflight end bootstrap", () -> activeChecker.endBoostrap(false));
            Long snapshotAfter = scope.call("preflight snapshot after",
                    () -> table.snapshotManager().latestSnapshotIdFromFileSystem());
            if (!Objects.equals(snapshotBefore, snapshotAfter)) {
                throw new IllegalStateException(
                        "Paimon table changed during HASH_DYNAMIC pollution preflight; "
                                + "only one write job per physical table is supported");
            }
        } catch (Exception | Error e) {
            failure = e instanceof Exception
                    ? PaimonDynamicBucketPollutedException.wrapIfPolluted(tableKey, e) : e;
        } finally {
            // 原生 GlobalIndexAssigner.open 持有 RocksDB / bootstrap Spill；close 失败不能
            // 当作“业务预检失败但资源已安全释放”。只有 checker 正常关闭才允许删除其 IO 目录。
            // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/crosspartition/GlobalIndexAssigner.java#L114
            // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/crosspartition/GlobalIndexAssigner.java#L276
            final GlobalIndexAssigner ownedChecker = checker;
            final IOManager ownedIo = ioManager;
            final List<String> ownedDirs = spillDirs;
            PaimonCleanupPlan cleanup = new PaimonCleanupPlan()
                    .add(scope::recoverPrerequisites)
                    .add(() -> { if (ownedChecker != null) { scope.run("close preflight index", ownedChecker::close); } })
                    .add(() -> { if (ownedIo != null) { scope.run("close preflight IOManager", ownedIo::close); } })
                    .add(() -> {
                        PaimonSpillDirCleaner.ReleaseResult release = scope.call("release preflight spill owners",
                                () -> PaimonSpillDirCleaner.releaseAfterClose(ownedDirs, true, scope.controller()));
                        if (!release.complete()) { throw new IllegalStateException("Spill release incomplete", release.failure()); }
                    })
                    .add(() -> { scope.check("publish preflight close proof"); scope.completed(); });
            // Publish before attempting cleanup, including when a reader failure has frozen ingress.
            // Successful steps are removed so retries never re-close an already closed native handle.
            scope.recovery(cleanup::run);
            try {
                cleanup.run();
                cleanupComplete = true;
            } catch (Exception | Error cleanupFailure) {
                failure = appendFailure(failure, cleanupFailure);
            }
        }
        if (!cleanupComplete) { scope.retain(failure); throw new IncompleteCleanupException(tableKey, failure); }
        scope.completed();
        if (failure instanceof Error) { throw (Error) failure; }
        if (failure != null) { throw (Exception) failure; }
    }

    /**
     * IndexBootstrap applies cross-partition-upsert.index-ttl by dropping old splits. That behavior
     * is correct for a live KEY_DYNAMIC index but invalid for an exact historical-pollution scan.
     * Use a read-only dynamic table copy with the TTL removed so every latest-snapshot split is
     * examined; the persisted table options are not changed.
     */
    public static FileStoreTable withoutIndexTtl(FileStoreTable table) {
        if (!table.options().containsKey(CoreOptions.CROSS_PARTITION_UPSERT_INDEX_TTL.key())) {
            return table;
        }
        return table.copy(Collections.singletonMap(
                CoreOptions.CROSS_PARTITION_UPSERT_INDEX_TTL.key(), null));
    }

    private static Throwable appendFailure(Throwable first, Throwable next) {
        return PaimonFailures.append(first, next);
    }
}
