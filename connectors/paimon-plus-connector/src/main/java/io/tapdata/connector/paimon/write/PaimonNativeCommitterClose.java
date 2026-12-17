package io.tapdata.connector.paimon.write;

import io.tapdata.connector.paimon.service.PaimonStopResources;
import org.apache.paimon.table.sink.TableCommitImpl;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 原生维护主执行器的退出屏障；不执行维护，也不证明全局线程池中的异常派生任务退出。
 *
 * <p>F15 修复：当 {@code stopController} 尚未启动（如 DDL 排空、构造回滚或独立关闭）时，
 * 施加独立有界等待上限（默认 30s），杜绝挂起的 ASYNC 维护线程导致 {@link #close()} 无限阻塞。
 */
public final class PaimonNativeCommitterClose implements AutoCloseable {
    static final long DEFAULT_UNSTARTED_CLOSE_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(30);

    private final AutoCloseable delegate;
    private final PaimonStopResources.Scope scope;
    private final ExecutorService executor;
    private final long unstartedTimeoutNanos;
    private boolean attempted;
    private boolean delegateClosed;
    private Throwable failure;

    public PaimonNativeCommitterClose(AutoCloseable delegate, PaimonStopResources.Scope scope) {
        this(delegate, scope, DEFAULT_UNSTARTED_CLOSE_TIMEOUT_NANOS);
    }

    PaimonNativeCommitterClose(AutoCloseable delegate, PaimonStopResources.Scope scope, long unstartedTimeoutNanos) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.scope = Objects.requireNonNull(scope, "scope");
        if (unstartedTimeoutNanos <= 0L) {
            throw new IllegalArgumentException("Unstarted committer close timeout must be positive");
        }
        this.unstartedTimeoutNanos = unstartedTimeoutNanos;
        if (!(delegate instanceof TableCommitImpl)) {
            throw new IllegalArgumentException("Paimon committer type drift: expected TableCommitImpl");
        }
        this.executor = Objects.requireNonNull(((TableCommitImpl) delegate).getMaintainExecutor(),
                "Paimon maintenance executor");
    }

    @Override
    public synchronized void close() throws Exception {
        if (!attempted || (failure != null && scope.controller().isRecoveryThread())) {
            failure = null;
            attempted = true;
            try {
                // 1.3.2 的 close 先关闭底层 commit，再 shutdownNow，且不等待维护线程退出。
                // 使用公开 getter 取得此 committer 的执行器，先排空已提交主任务再调用原生 close。
                // shutdown 不增加任务；禁止提交探测任务、维护重试或操作 Paimon 全局线程池。
                // https://github.com/apache/paimon/blob/release-1.3.2/paimon-core/src/main/java/org/apache/paimon/table/sink/TableCommitImpl.java#L398-L410
                scope.run("shutdown maintenance submissions", executor::shutdown);
                long waitStarted = scope.controller().now();
                while (!executor.isTerminated()) {
                    scope.check("await maintenance termination");
                    long remaining;
                    if (scope.controller().isStarted()) {
                        remaining = scope.controller().remainingNanos();
                    } else {
                        long elapsed = scope.controller().now() - waitStarted;
                        remaining = unstartedTimeoutNanos - elapsed;
                        if (remaining <= 0L) {
                            throw new TimeoutException(
                                    "Paimon maintenance executor did not terminate within "
                                            + TimeUnit.NANOSECONDS.toMillis(unstartedTimeoutNanos)
                                            + " ms outside STOP");
                        }
                    }
                    executor.awaitTermination(Math.min(TimeUnit.MILLISECONDS.toNanos(50), Math.max(1L, remaining)),
                            TimeUnit.NANOSECONDS);
                }
                if (!delegateClosed) {
                    scope.run("close native committer after maintenance", delegate::close);
                    delegateClosed = true;
                }
                scope.check("publish native committer close proof");
            } catch (Exception | Error caught) {
                failure = caught;
                if (caught instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        // Only the isolated recovery worker may retry a failed native close.
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        if (failure != null) {
            throw (Exception) failure;
        }
    }
}
