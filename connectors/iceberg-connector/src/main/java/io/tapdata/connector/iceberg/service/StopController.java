package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Coordinates graceful connector shutdown within a single non-resettable {@code stopTimeoutSeconds}
 * budget (Spec FR-025).
 *
 * <ol>
 *   <li>Stops accepting new ingress events immediately</li>
 *   <li>Flushes final commits across all open tables bounded by {@code stopTimeoutSeconds}</li>
 *   <li>Always closes writers, commit executor, and catalog handle</li>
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
        stopping.set(true);

        Exception stopFailure = null;
        ExecutorService stopExecutor =
                Executors.newSingleThreadExecutor(
                        r -> {
                            Thread t = new Thread(r, "iceberg-stop-controller");
                            t.setDaemon(true);
                            return t;
                        });
        try {
            if (finalCommitAction != null) {
                Future<?> future =
                        stopExecutor.submit(
                                () -> {
                                    finalCommitAction.run();
                                    return null;
                                });
                try {
                    future.get(stopTimeoutSeconds, TimeUnit.SECONDS);
                } catch (TimeoutException e) {
                    future.cancel(true);
                    stopFailure =
                            new IcebergConnectorException(
                                    IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN,
                                    "Final commit during stop timed out after "
                                            + stopTimeoutSeconds
                                            + "s",
                                    e,
                                    redactor);
                } catch (InterruptedException e) {
                    future.cancel(true);
                    Thread.currentThread().interrupt();
                    stopFailure =
                            new IcebergConnectorException(
                                    IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN,
                                    "Interrupted while waiting for final commit during stop",
                                    e,
                                    redactor);
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause() != null ? e.getCause() : e;
                    if (cause instanceof Exception) {
                        stopFailure = (Exception) cause;
                    } else {
                        stopFailure =
                                new IcebergConnectorException(
                                        IcebergErrorCode.ICEBERG_COMMIT_FAILED,
                                        "Final commit during stop failed: " + cause.getMessage(),
                                        cause,
                                        redactor);
                    }
                }
            }
        } finally {
            stopExecutor.shutdownNow();
            if (shutdownCommitterAction != null) {
                try {
                    shutdownCommitterAction.run();
                } catch (Exception e) {
                    if (stopFailure == null) {
                        stopFailure = e;
                    } else {
                        stopFailure.addSuppressed(e);
                    }
                }
            }
            if (closeWritersAction != null) {
                try {
                    closeWritersAction.run();
                } catch (Exception e) {
                    if (stopFailure == null) {
                        stopFailure = e;
                    } else {
                        stopFailure.addSuppressed(e);
                    }
                }
            }
            if (catalogHandle != null) {
                try {
                    catalogHandle.close();
                } catch (Exception e) {
                    if (stopFailure == null) {
                        stopFailure = e;
                    } else {
                        stopFailure.addSuppressed(e);
                    }
                }
            }
        }

        if (stopFailure != null) {
            throw stopFailure;
        }
    }
}
