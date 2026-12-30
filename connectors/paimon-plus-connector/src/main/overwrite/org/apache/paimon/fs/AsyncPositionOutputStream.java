/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.fs;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.utils.FixLenByteArrayOutputStream;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.paimon.utils.ThreadUtils.newDaemonThreadFactory;

/**
 * Interrupt-safe connector override for Apache Paimon 1.3.2 {@code AsyncPositionOutputStream}.
 *
 * <p>Pinned to {@code org.apache.paimon:paimon-common:1.3.2} ({@code 5c59e6cb01}).
 * Fixes two lifecycle hazards:
 * <ol>
 *   <li>Upstream {@code close()} called {@code checkException()} and {@code eventQueue.put(EndEvent)}
 *       on an interrupted compaction thread, causing {@code SingleFileWriter#abort()} to swallow
 *       {@code InterruptedException} before enqueuing {@code EndEvent} and leaving the background
 *       worker spinning forever.</li>
 *   <li>Cancelling {@code future} can return {@code CancellationException} while the worker is still
 *       inside {@code out.write()} or {@code out.close()}, OR before the worker starts (skipping
 *       {@code out.close()}). This override coordinates delegate closing via {@code workerStarted},
 *       {@code delegateClosed}, and {@code workerExited} so {@link #close()} NEVER returns until the
 *       background worker has physically exited AND {@code out.close()} has completed.</li>
 * </ol>
 *
 * <p>{@link #close()} therefore waits without honouring interrupts: returning early would let the
 * caller treat a file or spill directory the worker is still writing as released. The cost is
 * deliberate: if the delegate stalls (object store or remote filesystem hang), {@code close()}
 * blocks until it returns, and a stop that reaches it can only end by timeout with the table
 * resources retained.
 */
public class AsyncPositionOutputStream extends PositionOutputStream {

    public static final ExecutorService EXECUTOR_SERVICE =
            Executors.newCachedThreadPool(newDaemonThreadFactory("AsyncOutputStream"));

    public static final int AWAIT_TIMEOUT_SECONDS = 10;
    public static final int BUFFER_SIZE = 1024 * 64;
    public static final int MAX_BUFFER = 1024;

    private static final EndEvent END_EVENT = new EndEvent();

    private final PositionOutputStream out;
    private final FixLenByteArrayOutputStream buffer;
    private final LinkedBlockingQueue<byte[]> bufferQueue;
    private final LinkedBlockingQueue<AsyncEvent> eventQueue;
    private final AtomicReference<Throwable> exception;
    private final AtomicBoolean endSent;
    private final AtomicBoolean aborted;
    private final AtomicBoolean workerStarted;
    private final AtomicBoolean delegateClosed;
    private final CountDownLatch workerExited;
    private final Future<?> future;

    private int totalBuffers;
    private long position;
    private boolean closed = false;

    public AsyncPositionOutputStream(PositionOutputStream out) {
        this(out, EXECUTOR_SERVICE);
    }

    @VisibleForTesting
    public AsyncPositionOutputStream(PositionOutputStream out, ExecutorService executor) {
        this.out = out;
        this.bufferQueue = new LinkedBlockingQueue<>();
        this.eventQueue = new LinkedBlockingQueue<>();
        this.exception = new AtomicReference<>();
        this.endSent = new AtomicBoolean(false);
        this.aborted = new AtomicBoolean(false);
        this.workerStarted = new AtomicBoolean(false);
        this.delegateClosed = new AtomicBoolean(false);
        this.workerExited = new CountDownLatch(1);
        this.position = 0;
        this.future = executor.submit(this::execute);
        this.buffer = new FixLenByteArrayOutputStream();
        this.buffer.setBuffer(new byte[BUFFER_SIZE]);
        this.totalBuffers = 1;
    }

    @VisibleForTesting
    LinkedBlockingQueue<byte[]> getBufferQueue() {
        return bufferQueue;
    }

    private void execute() {
        if (!workerStarted.compareAndSet(false, true)) {
            // close() already claimed delegate closing before this worker started.
            workerExited.countDown();
            return;
        }
        try {
            doWork();
        } catch (Throwable e) {
            recordWorkerException(e);
            throw new RuntimeException(e);
        } finally {
            try {
                drainPendingFlushes();
                closeDelegateOnce();
            } catch (Throwable closeFailure) {
                recordWorkerException(closeFailure);
            } finally {
                workerExited.countDown();
            }
        }
    }

    /**
     * Required #2 (Round 3): Never drop a delegate close failure when the worker already recorded an
     * earlier write/interruption error. Preserve both via suppressed attachment and promote fatal
     * {@link Error}s so compaction cancellation audits never silently discard hard failures.
     */
    private void recordWorkerException(Throwable next) {
        if (next == null) {
            return;
        }
        while (true) {
            Throwable existing = exception.get();
            if (existing == null) {
                if (exception.compareAndSet(null, next)) {
                    return;
                }
                continue;
            }
            if (existing == next) {
                return;
            }
            if (next instanceof Error && !(existing instanceof Error)) {
                next.addSuppressed(existing);
                if (exception.compareAndSet(existing, next)) {
                    return;
                }
                continue;
            }
            existing.addSuppressed(next);
            return;
        }
    }

    private void closeDelegateOnce() throws IOException {
        if (delegateClosed.compareAndSet(false, true)) {
            out.close();
        }
    }

    private void doWork() throws InterruptedException, IOException {
        while (true) {
            if (aborted.get()) {
                return;
            }
            AsyncEvent event = eventQueue.poll(AWAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (event == null) {
                if (endSent.get()) {
                    return;
                }
                continue;
            }
            if (event instanceof EndEvent) {
                return;
            }
            if (event instanceof DataEvent) {
                if (aborted.get()) {
                    return;
                }
                DataEvent dataEvent = (DataEvent) event;
                out.write(dataEvent.data, 0, dataEvent.length);
                bufferQueue.add(dataEvent.data);
            }
            if (event instanceof FlushEvent) {
                if (aborted.get()) {
                    ((FlushEvent) event).latch.countDown();
                    return;
                }
                out.flush();
                ((FlushEvent) event).latch.countDown();
            }
        }
    }

    private void drainPendingFlushes() {
        AsyncEvent pending;
        while ((pending = eventQueue.poll()) != null) {
            if (pending instanceof FlushEvent) {
                ((FlushEvent) pending).latch.countDown();
            }
        }
    }

    @Override
    public long getPos() throws IOException {
        checkException();
        return position;
    }

    private void flushBuffer() throws IOException {
        if (buffer.getCount() == 0) {
            return;
        }
        putEvent(new DataEvent(buffer.getBuffer(), buffer.getCount()));
        byte[] byteArray;
        if (totalBuffers >= MAX_BUFFER) {
            while (true) {
                checkException();
                try {
                    byteArray = bufferQueue.poll(AWAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    if (byteArray != null) {
                        break;
                    }
                } catch (InterruptedException e) {
                    abortAsyncWorker();
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        } else {
            byteArray = bufferQueue.poll();
        }
        if (byteArray == null) {
            byteArray = new byte[BUFFER_SIZE];
            totalBuffers++;
        }
        buffer.setBuffer(byteArray);
        buffer.setCount(0);
    }

    @Override
    public void write(int b) throws IOException {
        checkException();
        position++;
        while (buffer.write((byte) b) != 1) {
            flushBuffer();
        }
    }

    @Override
    public void write(byte[] b) throws IOException {
        write(b, 0, b.length);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        checkException();
        position += len;
        while (true) {
            int written = buffer.write(b, off, len);
            off += written;
            len -= written;
            if (len == 0) {
                return;
            }
            flushBuffer();
        }
    }

    @Override
    public void flush() throws IOException {
        if (closed) {
            throw new IOException("Already closed");
        }
        checkException();
        flushBuffer();
        FlushEvent event = new FlushEvent();
        putEvent(event);
        while (true) {
            try {
                boolean await = event.latch.await(AWAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (await) {
                    checkException();
                    return;
                }
                checkException();
            } catch (InterruptedException e) {
                abortAsyncWorker();
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        boolean interruptedOnEntry = Thread.interrupted();
        Throwable primaryFailure = null;
        Throwable directCloseFailure = null;
        boolean interruptedWhileWaiting = false;
        try {
            if (interruptedOnEntry) {
                abortAsyncWorker();
            } else {
                checkException();
                flushBuffer();
                sendEndEventUninterruptibly();
            }
        } catch (Throwable failure) {
            primaryFailure = failure;
            abortAsyncWorker();
        } finally {
            sendEndEventUninterruptibly();
            if (aborted.get() && workerStarted.compareAndSet(false, true)) {
                // Worker was cancelled before it started: close delegate directly on caller thread.
                try {
                    closeDelegateOnce();
                } catch (Throwable closeErr) {
                    directCloseFailure = closeErr;
                } finally {
                    workerExited.countDown();
                }
            }
            interruptedWhileWaiting = awaitWorkerExitUninterruptibly();
            this.bufferQueue.clear();
            if (interruptedOnEntry || interruptedWhileWaiting) {
                Thread.currentThread().interrupt();
            }
        }
        Throwable workerFailure = exception.get();
        if (primaryFailure != null) {
            if (directCloseFailure != null && directCloseFailure != primaryFailure) {
                primaryFailure.addSuppressed(directCloseFailure);
            }
            if (workerFailure != null && workerFailure != primaryFailure && workerFailure != directCloseFailure) {
                if (workerFailure instanceof Error && !(primaryFailure instanceof Error)) {
                    workerFailure.addSuppressed(primaryFailure);
                    rethrowCloseFailure(workerFailure);
                }
                primaryFailure.addSuppressed(workerFailure);
            }
            rethrowCloseFailure(primaryFailure);
        }
        if (directCloseFailure != null) {
            if (workerFailure != null && workerFailure != directCloseFailure) {
                directCloseFailure.addSuppressed(workerFailure);
            }
            rethrowCloseFailure(directCloseFailure);
        }
        if (interruptedOnEntry || interruptedWhileWaiting) {
            if (workerFailure instanceof Error) {
                workerFailure.addSuppressed(
                        new InterruptedException("AsyncPositionOutputStream closed while interrupted"));
                throw (Error) workerFailure;
            }
            RuntimeException interrupted = new RuntimeException(
                    new InterruptedException("AsyncPositionOutputStream closed while interrupted"));
            if (workerFailure != null) {
                interrupted.addSuppressed(workerFailure);
            }
            throw interrupted;
        }
        if (workerFailure != null) {
            rethrowCloseFailure(workerFailure);
        }
    }

    private void abortAsyncWorker() {
        aborted.set(true);
        sendEndEventUninterruptibly();
        this.future.cancel(true);
    }

    private void sendEndEventUninterruptibly() {
        if (endSent.compareAndSet(false, true)) {
            eventQueue.offer(END_EVENT);
        }
    }

    /**
     * Waits uninterruptibly for {@link #workerExited} — published strictly AFTER the worker finishes
     * {@code out.close()} — never returning early on {@code CancellationException}.
     */
    private boolean awaitWorkerExitUninterruptibly() {
        boolean interrupted = false;
        while (true) {
            try {
                workerExited.await();
                return interrupted;
            } catch (InterruptedException e) {
                interrupted = true;
                abortAsyncWorker();
                if (workerStarted.compareAndSet(false, true)) {
                    try {
                        closeDelegateOnce();
                    } catch (Throwable closeFailure) {
                        exception.compareAndSet(null, closeFailure);
                    } finally {
                        workerExited.countDown();
                    }
                    return interrupted;
                }
            }
        }
    }

    private static void rethrowCloseFailure(Throwable failure) throws IOException {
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

    private void putEvent(AsyncEvent event) {
        if (Thread.currentThread().isInterrupted()) {
            abortAsyncWorker();
            throw new RuntimeException(new InterruptedException("AsyncPositionOutputStream interrupted"));
        }
        if (!eventQueue.offer(event)) {
            abortAsyncWorker();
            throw new IllegalStateException("AsyncPositionOutputStream event queue rejected event");
        }
    }

    private void checkException() throws IOException {
        Throwable throwable = exception.get();
        if (throwable != null) {
            if (throwable instanceof IOException) {
                throw (IOException) throwable;
            }
            if (throwable instanceof RuntimeException) {
                throw (RuntimeException) throwable;
            }
            throw new IOException(throwable);
        }
    }

    private interface AsyncEvent {}

    private static class DataEvent implements AsyncEvent {

        private final byte[] data;
        private final int length;

        public DataEvent(byte[] data, int length) {
            this.data = data;
            this.length = length;
        }
    }

    private static class FlushEvent implements AsyncEvent {
        private final CountDownLatch latch = new CountDownLatch(1);
    }

    private static class EndEvent implements AsyncEvent {}
}
