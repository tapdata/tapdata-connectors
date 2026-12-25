package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.util.PaimonFailures;
import org.apache.paimon.reader.RecordReader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** 有限 reader 的动作准入与独立资源账本；permit 退出不代表 reader 已关闭。 */
public final class PaimonGuardedReader<T> implements RecordReader<T> {
    private final RecordReader<T> delegate;
    private final PaimonStopResources.Scope scope;
    private final boolean completesScope;
    private final Set<RecordIterator<T>> outstanding = new LinkedHashSet<>();
    private boolean closed;
    private boolean delegateClosed;

    public PaimonGuardedReader(RecordReader<T> delegate, PaimonStopResources.Scope scope) {
        this(delegate, scope, true);
    }

    public PaimonGuardedReader(RecordReader<T> delegate, PaimonStopResources.Scope scope, boolean completesScope) {
        this.delegate = delegate;
        this.scope = scope;
        this.completesScope = completesScope;
        if (completesScope) {
            scope.recovery(this::close);
        } else {
            scope.recoveryPrerequisite(this::close);
        }
    }

    private <R> R call(String action, PaimonStopController.CheckedSupplier<R> body) throws IOException {
        try {
            return scope.call(action, body);
        } catch (IOException | RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IOException(failure);
        }
    }

    @Override
    public RecordIterator<T> readBatch() throws IOException {
        RecordIterator<T> batch = call("reader readBatch", delegate::readBatch);
        if (batch == null) {
            return null;
        }
        PaimonStopResources.Slot slot = scope.reserve("reader batch");
        slot.bind(batch);
        RecordIterator<T> guarded = new RecordIterator<T>() {
            private boolean released;

            @Override
            public T next() throws IOException {
                return call("reader next", batch::next);
            }

            @Override
            public void releaseBatch() {
                synchronized (outstanding) {
                    if (released) {
                        return;
                    }
                    released = true;
                    outstanding.remove(this);
                }
                try {
                    call("reader releaseBatch", () -> {
                        batch.releaseBatch();
                        return null;
                    });
                } catch (IOException failure) {
                    scope.retain(failure);
                    // 释放失败不构成关闭证明：重新登记，recovery 线程重入 close() 时再次释放。
                    synchronized (outstanding) {
                        released = false;
                        outstanding.add(this);
                    }
                    throw new java.io.UncheckedIOException(failure);
                } catch (RuntimeException | Error failure) {
                    scope.retain(failure);
                    synchronized (outstanding) {
                        released = false;
                        outstanding.add(this);
                    }
                    throw failure;
                }
                slot.released();
            }
        };
        synchronized (outstanding) {
            outstanding.add(guarded);
        }
        return guarded;
    }

    @Override
    public synchronized void close() throws IOException {
        // 取得完整关闭证明后才置 closed；失败的 close 保持可重入，由 recovery 线程重试。
        if (closed) {
            return;
        }
        List<RecordIterator<T>> toRelease;
        synchronized (outstanding) {
            toRelease = new ArrayList<>(outstanding);
        }
        Throwable failure = null;
        // query limit、解码/回调异常都可能在 batch 中途退出。RecordReader 接口要求
        // 调用者 releaseBatch，不能推断 delegate.close 等价于释放所有 iterator。
        // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-common/src/main/java/org/apache/paimon/reader/RecordReader.java#L59
        for (RecordIterator<T> batch : toRelease) {
            try {
                batch.releaseBatch();
            } catch (RuntimeException | Error batchFailure) {
                failure = PaimonFailures.append(failure, batchFailure);
            }
        }
        if (failure == null) {
            try {
                if (!delegateClosed) {
                    call("reader close", () -> {
                        delegate.close();
                        return null;
                    });
                    delegateClosed = true;
                }
                scope.check("publish reader close proof");
                closed = true;
                if (completesScope) {
                    scope.completed();
                }
            } catch (IOException | RuntimeException | Error closeFailure) {
                failure = PaimonFailures.append(failure, closeFailure);
            }
        }
        if (failure != null) {
            scope.retain(failure);
            if (failure instanceof IOException) {
                throw (IOException) failure;
            }
            if (failure instanceof RuntimeException) {
                throw (RuntimeException) failure;
            }
            if (failure instanceof Error) {
                throw (Error) failure;
            }
            throw new IOException(failure);
        }
    }
}
