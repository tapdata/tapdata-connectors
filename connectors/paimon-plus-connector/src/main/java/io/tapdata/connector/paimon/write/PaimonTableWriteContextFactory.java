package io.tapdata.connector.paimon.write;

import io.tapdata.connector.paimon.util.PaimonFailures;
import io.tapdata.connector.paimon.config.PaimonExpireMode;
import io.tapdata.connector.paimon.service.PaimonStopResources;
import io.tapdata.connector.paimon.write.bucket.DefaultPaimonBucketWriterRuntimeFactory;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterRuntimeFactory;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyContext;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyFactory;

import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContractResolver;

import io.tapdata.connector.paimon.commit.PaimonCommitStateStore;
import io.tapdata.connector.paimon.exception.PaimonDynamicBucketPollutedException;
import io.tapdata.connector.paimon.util.PaimonSpillDirCleaner;
import org.apache.paimon.Snapshot;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Creates a connector-owned write context and confines Paimon's raw writer and committer APIs to
 * one construction boundary.
 *
 * <p>The returned context only exposes the connector strategy and committer abstractions. This
 * keeps bucket-specific APIs out of the service and transaction state machine while retaining the
 * original resource ownership and rollback order.
 */
public final class PaimonTableWriteContextFactory {

    private PaimonTableWriteContextFactory() {}

    public static PaimonTableWriteContext create(
            String tableKey,
            String tableName,
            Table paimonTable,
            String commitUser,
            String configuredTmpDirs)
            throws Exception {
        if (!(paimonTable instanceof FileStoreTable)) {
            throw new IllegalArgumentException(
                    "Only FileStoreTable supports connector writes, but got "
                            + paimonTable.getClass().getName());
        }

        FileStoreTable fileStoreTable = (FileStoreTable) paimonTable;
        PaimonExpireMode.validate(tableKey, fileStoreTable);
        Optional<Snapshot> latestUserSnapshot =
                fileStoreTable.snapshotManager().latestSnapshotOfUserFromFilesystem(commitUser);
        long nextCommitIdentifier =
                latestUserSnapshot.map(PaimonCommitStateStore::nextIdentifier).orElse(0L);
        return create(
                tableKey,
                tableName,
                fileStoreTable,
                commitUser,
                configuredTmpDirs,
                nextCommitIdentifier,
                PaimonTableWriteContext.CommitStateStore.NOOP);
    }

    public static PaimonTableWriteContext create(
            String tableKey,
            String tableName,
            FileStoreTable fileStoreTable,
            String commitUser,
            String configuredTmpDirs,
            long nextCommitIdentifier,
            PaimonTableWriteContext.CommitStateStore commitStateStore)
            throws Exception {
        return create(
                tableKey,
                tableName,
                fileStoreTable,
                commitUser,
                configuredTmpDirs,
                nextCommitIdentifier,
                commitStateStore,
                DefaultPaimonBucketWriterRuntimeFactory.INSTANCE);
    }

    public static PaimonTableWriteContext create(
            String tableKey,
            String tableName,
            FileStoreTable fileStoreTable,
            String commitUser,
            String configuredTmpDirs,
            long nextCommitIdentifier,
            PaimonTableWriteContext.CommitStateStore commitStateStore,
            PaimonBucketWriterRuntimeFactory runtimeFactory)
            throws Exception {
        PaimonExpireMode.validate(tableKey, fileStoreTable);
        PaimonWriteSemanticContract writeSemanticContract =
                PaimonWriteSemanticContractResolver.resolve(tableKey, fileStoreTable);
        return create(
                tableKey,
                tableName,
                fileStoreTable,
                commitUser,
                configuredTmpDirs,
                nextCommitIdentifier,
                commitStateStore,
                runtimeFactory,
                writeSemanticContract);
    }

    public static PaimonTableWriteContext create(
            String tableKey,
            String tableName,
            FileStoreTable fileStoreTable,
            String commitUser,
            String configuredTmpDirs,
            long nextCommitIdentifier,
            PaimonTableWriteContext.CommitStateStore commitStateStore,
            PaimonBucketWriterRuntimeFactory runtimeFactory,
            PaimonWriteSemanticContract writeSemanticContract)
            throws Exception {
        return create(tableKey, tableName, fileStoreTable, commitUser, configuredTmpDirs,
                nextCommitIdentifier, commitStateStore, runtimeFactory, writeSemanticContract,
                PaimonStopResources.Scope.standalone(tableKey));
    }

    public static PaimonTableWriteContext create(
            String tableKey,
            String tableName,
            FileStoreTable fileStoreTable,
            String commitUser,
            String configuredTmpDirs,
            long nextCommitIdentifier,
            PaimonTableWriteContext.CommitStateStore commitStateStore,
            PaimonBucketWriterRuntimeFactory runtimeFactory,
            PaimonWriteSemanticContract writeSemanticContract,
            PaimonStopResources.Scope scope)
            throws Exception {
        Objects.requireNonNull(fileStoreTable, "fileStoreTable");
        PaimonExpireMode.validate(tableKey, fileStoreTable);
        Objects.requireNonNull(writeSemanticContract, "writeSemanticContract");
        if (nextCommitIdentifier < 0L) {
            throw new IllegalArgumentException("Negative Paimon commit identifier for " + tableKey);
        }
        if (writeSemanticContract.bucketMode() != fileStoreTable.bucketMode()) {
            throw new IllegalArgumentException(
                    "Paimon write semantic contract mode mismatch for " + tableKey);
        }
        // Build writer and committer from the same StreamWriteBuilder so both carry one stable
        // commitUser. Paimon 1.3.2 forwards that user to both newWrite and newCommit; separating
        // builders/users would break exact-envelope filterAndCommit recovery.
        // Source: paimon-core/src/main/java/org/apache/paimon/table/sink/
        // StreamWriteBuilderImpl.java#withCommitUser/#newWrite/#newCommit, lines 64-76.
        // Baseline: apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
        StreamWriteBuilder builder =
                scope.call("create write builder", () -> fileStoreTable.newStreamWriteBuilder().withCommitUser(commitUser));
        boolean requiresIoManager =
                PaimonBucketWriterStrategyFactory.requiresIoManager(fileStoreTable.bucketMode())
                        || fileStoreTable.coreOptions().writeBufferSpillable();
        // When the writer strategy needs an IOManager, always create one. Otherwise still honor an
        // explicitly configured tmp dir (diskTmpDir defaults to "/tmp") so users can opt into spill
        // for append-only / bucket-unaware writers; only skip when neither applies.
        boolean createIoManager =
                requiresIoManager || (configuredTmpDirs != null && !configuredTmpDirs.trim().isEmpty());

        IOManager ioManager = null;
        List<String> spillDirs = Collections.emptyList();
        StreamTableWrite rawWriter = null;
        StreamTableCommit rawCommitter = null;
        PaimonNativeWriteAccess nativeWriteAccess = null;
        PaimonTableCommitter tableCommitter = null;
        PaimonBucketWriterStrategy writerStrategy = null;
        PaimonCompactionLifecycle compactionLifecycle = scope.create("allocate compaction executor",
                () -> PaimonCompactionLifecycle.forTable(tableKey));
        compactionLifecycle.attachStopController(scope.controller());
        try {
            // Connector-owned compaction executor, injected before the writer's first use. Paimon
            // then never shuts this executor down itself, so only the connector can produce the
            // termination proof that gates IOManager close.
            // Source: paimon-core/src/main/java/org/apache/paimon/table/sink/TableWriteImpl.java#
            // withCompactExecutor, lines 134-137; AbstractFileStoreWrite.java#withCompactExecutor,
            // lines 146-150 (closeCompactExecutorWhenLeaving=false). Baseline:
            // apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e (= 1.3.2@c05f7d1f).
            rawWriter = scope.create("allocate native writer", builder::newWrite);
            TableWriteImpl<?> tableWrite = requireTableWriteImpl(rawWriter, tableKey);
            nativeWriteAccess = PaimonNativeWriteAccess.of(rawWriter);
            tableWrite = tableWrite.withCompactExecutor(compactionLifecycle.compactionExecutor());
            if (createIoManager) {
                PaimonSpillDirCleaner.IOManagerBuildResult built =
                        PaimonSpillDirCleaner.resolveAndCreateIOManager(configuredTmpDirs, tableKey, scope);
                ioManager = built.ioManager();
                spillDirs = built.spillDirs();
                tableWrite = tableWrite.withIOManager(ioManager);
            }
            rawWriter = tableWrite;

            rawCommitter = scope.create("allocate native committer", builder::newCommit);
            if (!(rawCommitter instanceof org.apache.paimon.table.sink.TableCommitImpl)) {
                throw new IllegalArgumentException("Paimon committer type drift: expected TableCommitImpl");
            }
            tableCommitter = new PaimonStreamTableCommitter(rawCommitter, scope);
            // GlobalIndexAssigner.open 使用 tempDirs() 创建 rocksdb-*，必须约束在已登记目录内。
            // Paimon 1.3.2: https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/crosspartition/GlobalIndexAssigner.java#L136
            IOManager strategyIoManager = ioManager == null ? null
                    : PaimonSpillDirCleaner.withConfinedTempDirs(ioManager, spillDirs);
            final StreamTableWrite strategyWriter = rawWriter;
            writerStrategy = scope.create("allocate bucket strategy", () ->
                    PaimonBucketWriterStrategyFactory.create(
                            new PaimonBucketWriterStrategyContext(
                                    tableKey,
                                    fileStoreTable,
                                    strategyWriter,
                                    commitUser,
                                    strategyIoManager,
                                    writeSemanticContract, scope),
                            runtimeFactory));

            PaimonTableWriteContext context = new PaimonTableWriteContext(
                    tableKey,
                    tableName,
                    commitUser,
                    writerStrategy,
                    tableCommitter,
                    ioManager,
                    spillDirs,
                    nextCommitIdentifier,
                    commitStateStore,
                    compactionLifecycle,
                    nativeWriteAccess);
            scope.reserve("context").bind(context);
            context.attachStopScope(scope);
            scope.check("publish table context");
            return context;
        } catch (Exception | Error original) {
            Throwable cause = original instanceof IncompleteCleanupException && original.getCause() != null
                    ? original.getCause() : original;
            Throwable failure = cause instanceof Exception && fileStoreTable.bucketMode() == BucketMode.KEY_DYNAMIC
                    ? PaimonDynamicBucketPollutedException.wrapIfPolluted(tableKey, (Exception) cause)
                    : cause;
            final PaimonNativeWriteAccess access = nativeWriteAccess;
            final AutoCloseable writer = writerStrategy != null ? writerStrategy : rawWriter;
            final AutoCloseable committer = tableCommitter != null ? tableCommitter
                    : rawCommitter == null ? null
                    : rawCommitter instanceof org.apache.paimon.table.sink.TableCommitImpl
                    ? new PaimonNativeCommitterClose(rawCommitter, scope)
                    : () -> { throw new IllegalArgumentException("Unknown committer maintenance executor"); };
            final IOManager ownedIo = ioManager;
            final List<String> ownedDirs = spillDirs;
            // F12: 构造失败同样先受控取消并停止实际 Compaction 任务，再按 writer -> committer -> IOManager
            // fail-closed 关闭。取消令牌在重试之间保持不变；已成功完成的步骤不会重放。
            final Object cancelToken = new Object();
            io.tapdata.connector.paimon.service.PaimonCleanupPlan rollback =
                    new io.tapdata.connector.paimon.service.PaimonCleanupPlan()
                    .add(scope::recoverPrerequisites)
                    .add(() -> {
                        scope.run("cancel construction compaction", () -> compactionLifecycle.cancelForStop(cancelToken));
                        while (!compactionLifecycle.isTerminated()) {
                            scope.check("await construction compaction");
                            compactionLifecycle.awaitTermination(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(50));
                        }
                        boolean unsafe = false;
                        if (access != null) {
                            for (Throwable syncFailure : access.syncAll(scope)) {
                                if (!compactionLifecycle.isStopCancellation(syncFailure, cancelToken)
                                        && !PaimonCompactionExecutor.isNativeCompactionFailure(syncFailure)) {
                                    unsafe = true;
                                    if (syncFailure != failure) { PaimonFailures.append(failure, syncFailure); }
                                }
                            }
                        }
                        if (unsafe) {
                            throw new IllegalStateException("Bucket compaction failed during construction rollback");
                        }
                    })
                    .add(() -> { if (writer != null) { scope.run("close construction writer", writer::close); } })
                    .add(() -> { if (committer != null) { scope.run("close construction committer", committer::close); } })
                    .add(() -> { if (ownedIo != null) { scope.run("close construction IOManager", ownedIo::close); } })
                    .add(() -> {
                        PaimonSpillDirCleaner.ReleaseResult release = scope.call("release construction spill owner",
                                () -> PaimonSpillDirCleaner.releaseAfterClose(ownedDirs, true, scope.controller()));
                        if (!release.complete()) { throw new IllegalStateException("Spill release incomplete", release.failure()); }
                    })
                    .add(() -> scope.check("publish construction rollback"))
                    .add(scope::completed);
            scope.recovery(rollback::run);
            try {
                if (original instanceof IncompleteCleanupException) { throw (IncompleteCleanupException) original; }
                rollback.run();
            }
            catch (Exception | Error cleanup) {
                if (cleanup != failure && cleanup != original) { PaimonFailures.append(failure, cleanup); }
                scope.retain(failure);
                throw new IncompleteCleanupException(tableKey, failure);
            }
            if (failure instanceof Error) { throw (Error) failure; }
            throw (Exception) failure;
        }
    }

    /** Service 不能在半构造资源未完整关闭时无条件释放物理 owner。 */
    public static final class IncompleteCleanupException extends Exception {
        public IncompleteCleanupException(String tableKey, Throwable cause) {
            super("Paimon construction cleanup is incomplete for " + tableKey
                    + "; original failure: " + cause, cause);
        }
    }

    private static TableWriteImpl<?> requireTableWriteImpl(
            StreamTableWrite rawWriter, String tableKey) {
        if (!(rawWriter instanceof TableWriteImpl)) {
            throw new IllegalArgumentException(
                    "Paimon writer type drift for "
                            + tableKey
                            + ": expected TableWriteImpl to inject the connector compaction"
                            + " executor, but got "
                            + rawWriter.getClass().getName());
        }
        return (TableWriteImpl<?>) rawWriter;
    }

}
