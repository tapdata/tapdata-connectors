package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.entity.logger.Log;
import org.apache.iceberg.exceptions.NotFoundException;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Orchestrates single-table Iceberg commits with pending-file tracking, timeout enforcement,
 * structured logging, and strict failure classification (Spec §4.7 & §9.3–§9.5).
 */
public class CommitCoordinator {

    private final TableCommitter committer;
    private final CommitStateStore stateStore;
    private final long commitTimeoutMs;
    private final Log log;
    private final SecretRedactor redactor;
    private final ExecutorService commitExecutor;

    public CommitCoordinator(
            TableCommitter committer,
            CommitStateStore stateStore,
            long commitTimeoutMs,
            Log log,
            SecretRedactor redactor) {
        this.committer = Objects.requireNonNull(committer, "committer");
        this.stateStore = Objects.requireNonNull(stateStore, "stateStore");
        if (commitTimeoutMs <= 0) {
            throw new IllegalArgumentException("commitTimeoutMs must be positive");
        }
        this.commitTimeoutMs = commitTimeoutMs;
        this.log = log;
        this.redactor = redactor == null ? SecretRedactor.empty() : redactor;
        this.commitExecutor =
                Executors.newCachedThreadPool(
                        r -> {
                            Thread t = new Thread(r, "iceberg-commit-worker");
                            t.setDaemon(true);
                            return t;
                        });
    }

    /**
     * Executes a single-table commit:
     * <ol>
     *   <li>Persist pending file manifest to {@link CommitStateStore}</li>
     *   <li>Refresh table metadata and execute {@link TableCommitter#commit} bounded by {@code commitTimeoutMs}</li>
     *   <li>On {@code COMMITTED}: advance {@code nextSeq}, clear {@code pending}, log {@code iceberg_commit}</li>
     *   <li>On {@code FAILED}: delete pending files and clear {@code pending} if deleted, log {@code iceberg_commit_failure}, throw {@code ICEBERG_COMMIT_FAILED}</li>
     *   <li>On {@code OUTCOME_UNKNOWN}: keep files and {@code pending} intact, log {@code iceberg_commit_failure}, throw {@code ICEBERG_COMMIT_OUTCOME_UNKNOWN}</li>
     * </ol>
     */
    public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
        long startNs = System.nanoTime();
        List<String> filePaths = unit.allFilePaths();
        stateStore.savePending(tableHandle.id(), unit.getSeq(), filePaths);

        CommitOutcome outcome = executeCommitWithTimeout(tableHandle, unit);
        long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

        if (outcome.getStatus() == CommitStatus.COMMITTED) {
            stateStore.markCommitted(tableHandle.id(), unit.getSeq());
            stateStore.clearPending(tableHandle.id());
            logCommitSuccess(tableHandle, unit, durationMs);
            return outcome;
        }

        if (outcome.getStatus() == CommitStatus.FAILED) {
            boolean allCleaned = deleteFilesBestEffort(tableHandle, filePaths);
            if (allCleaned) {
                stateStore.clearPending(tableHandle.id());
            }
            String causeMsg =
                    outcome.getCause() == null ? "commit rejected" : outcome.getCause().getMessage();
            logCommitFailure(tableHandle, unit.getSeq(), IcebergErrorCode.ICEBERG_COMMIT_FAILED, causeMsg);
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_COMMIT_FAILED,
                    "Commit rejected for table "
                            + tableHandle.id()
                            + " seq="
                            + unit.getSeq()
                            + ": "
                            + causeMsg,
                    outcome.getCause(),
                    redactor);
        }

        // OUTCOME_UNKNOWN: NEVER retry, NEVER delete files, keep pending for R2+R3 recovery.
        String causeMsg =
                outcome.getCause() == null
                        ? "commit outcome unknown"
                        : outcome.getCause().getMessage();
        logCommitFailure(
                tableHandle,
                unit.getSeq(),
                IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN,
                causeMsg);
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN,
                "Commit outcome unknown for table "
                        + tableHandle.id()
                        + " seq="
                        + unit.getSeq()
                        + ": "
                        + causeMsg,
                outcome.getCause(),
                redactor);
    }

    public long recoverTable(TableHandle tableHandle) {
        long seqFromState = stateStore.nextSeq(tableHandle.id());
        TableCommitter.RecoveryResult recovery =
                committer.recoverWithHistory(tableHandle, seqFromState);
        long startingSeq = recovery.getStartingSeq();

        PendingCommitFiles pending = stateStore.pendingFiles(tableHandle.id());
        int removedFiles = 0;
        if (pending != null) {
            TableCommitter.PendingCleanupResult cleanup =
                    committer.resolvePending(tableHandle, recovery, pending);
            startingSeq = cleanup.getResolvedStartingSeq();
            removedFiles = cleanup.getRemovedFiles();
            stateStore.syncNextSeq(tableHandle.id(), startingSeq);
            stateStore.clearPending(tableHandle.id());
        } else {
            stateStore.syncNextSeq(tableHandle.id(), startingSeq);
        }
        logRecover(tableHandle, startingSeq, removedFiles);
        return startingSeq;
    }

    public void shutdown() {
        commitExecutor.shutdownNow();
        try {
            commitExecutor.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private CommitOutcome executeCommitWithTimeout(TableHandle tableHandle, CommitUnit unit) {
        Future<CommitOutcome> future =
                commitExecutor.submit(
                        () -> {
                            tableHandle.refresh();
                            return committer.commit(tableHandle, unit);
                        });
        try {
            return future.get(commitTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            return CommitOutcome.outcomeUnknown(
                    new TimeoutException(
                            "Commit timed out after " + commitTimeoutMs + " ms"));
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            return CommitOutcome.outcomeUnknown(e);
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            return CommitOutcome.failed(cause);
        }
    }

    private boolean deleteFilesBestEffort(TableHandle tableHandle, List<String> filePaths) {
        boolean allCleaned = true;
        for (String path : filePaths) {
            try {
                tableHandle.table().io().deleteFile(path);
            } catch (NotFoundException ignored) {
                // already absent
            } catch (Exception e) {
                allCleaned = false;
            }
        }
        return allCleaned;
    }

    private void logCommitSuccess(TableHandle tableHandle, CommitUnit unit, long durationMs) {
        if (log == null) {
            return;
        }
        log.info(
                "event=iceberg_commit table={} formatVersion={} seq={} dataFiles={} deleteFiles={} records={} bytes={} durationMs={} trigger={} fileFormat={}",
                tableHandle.id(),
                tableHandle.formatVersion(),
                unit.getSeq(),
                unit.getFiles().dataFiles().length,
                unit.getFiles().deleteFiles().length,
                unit.getRecordCount(),
                unit.totalFileBytes(),
                durationMs,
                unit.getTrigger().logValue(),
                tableHandle.format().tablePropertyValue());
    }

    private void logCommitFailure(
            TableHandle tableHandle, long seq, IcebergErrorCode errorCode, String message) {
        if (log == null) {
            return;
        }
        log.error(
                "event=iceberg_commit_failure table={} seq={} errorCode={} message={}",
                tableHandle.id(),
                seq,
                errorCode.name(),
                redactor.redact(message == null ? "" : message));
    }

    private void logRecover(TableHandle tableHandle, long startSeq, int removedFiles) {
        if (log == null) {
            return;
        }
        log.info(
                "event=iceberg_recover table={} startSeq={} removedFiles={}",
                tableHandle.id(),
                startSeq,
                removedFiles);
    }
}
