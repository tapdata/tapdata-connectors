package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Coordinates graceful connector shutdown within a single non-resettable {@code stopTimeoutSeconds}
 * budget (Spec FR-017).
 *
 * <ol>
 *   <li>Stops accepting new ingress events immediately</li>
 *   <li>Flushes final commits across all open tables bounded by {@code stopTimeoutSeconds}</li>
 *   <li>Runs cleanup under the same deadline, even when the final commit fails</li>
 * </ol>
 */
public class StopController {

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    private final long stopTimeoutSeconds;
    private final SecretRedactor redactor;
    private final AtomicBoolean stopping = new AtomicBoolean(false);

    public StopController(long stopTimeoutSeconds, SecretRedactor redactor) {
        if (stopTimeoutSeconds <= 0) {
            throw new IllegalArgumentException("stopTimeoutSeconds must be positive");
        }
        this.stopTimeoutSeconds = stopTimeoutSeconds;
        this.redactor = redactor == null ? SecretRedactor.empty() : redactor;
    }

    public boolean isStopping() {
        return stopping.get();
    }

    public void ensureAccepting(String operation) {
        if (stopping.get()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_WRITE_FAILED,
                    "Iceberg connector is stopping; rejecting " + operation);
        }
    }

    public void executeStop(
            ThrowingRunnable finalCommitAction,
            Runnable closeWritersAction,
            Runnable shutdownCommitterAction,
            AutoCloseable catalogHandle)
            throws Exception {
        long started = System.nanoTime();
        stopping.set(true);
        AtomicBoolean committed = new AtomicBoolean(false);
        FutureTask<Void> stop = new FutureTask<>(() -> {
            // Close in reverse order and preserve subsequent failures as suppressed exceptions.
            // https://docs.oracle.com/javase/tutorial/essential/exceptions/tryResourceClose.html
            try (catalogHandle;
                    AutoCloseable writers = closeWritersAction == null ? null : closeWritersAction::run;
                    AutoCloseable committer = shutdownCommitterAction == null ? null : shutdownCommitterAction::run) {
                if (finalCommitAction != null) {
                    finalCommitAction.run();
                }
                committed.set(true);
            }
            return null;
        });
        Thread worker = new Thread(stop, "iceberg-stop-controller");
        worker.setDaemon(true);
        worker.start();
        try {
            // https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/util/concurrent/FutureTask.html#get(long,java.util.concurrent.TimeUnit)
            long remaining = TimeUnit.SECONDS.toNanos(stopTimeoutSeconds) - (System.nanoTime() - started);
            stop.get(remaining, TimeUnit.NANOSECONDS);
        } catch (TimeoutException | InterruptedException e) {
            // Interrupt the worker rather than racing its cleanup on the caller thread.
            boolean cleanup = committed.get();
            worker.interrupt();
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String reason = e instanceof TimeoutException
                    ? "timed out after " + stopTimeoutSeconds + "s" : "was interrupted";
            throw new IcebergConnectorException(
                    cleanup ? IcebergErrorCode.ICEBERG_STOP_FAILED : IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN,
                    (cleanup ? "Resource cleanup" : "Final commit") + " during stop " + reason, e, redactor);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            IcebergErrorCode code = cause instanceof IcebergConnectorException connectorFailure
                    ? connectorFailure.getErrorCode()
                    : committed.get() ? IcebergErrorCode.ICEBERG_STOP_FAILED : IcebergErrorCode.ICEBERG_COMMIT_FAILED;
            throw new IcebergConnectorException(code, cause.getMessage(), cause, redactor);
        }
    }
}
