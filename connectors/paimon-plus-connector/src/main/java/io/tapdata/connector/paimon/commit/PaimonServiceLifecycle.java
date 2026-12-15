package io.tapdata.connector.paimon.commit;

import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Linearizes service ingress, stop publication, and external callback start.
 *
 * <p>This class deliberately owns no Paimon resource and invokes no external callback. Callers may
 * therefore wait for quiescence without holding a table, writer, or coordinator lock.
 */
public final class PaimonServiceLifecycle {

    public enum State {
        NEW,
        RUNNING,
        STOPPING,
        FAILED,
        CLOSED
    }

    private State state = State.NEW;
    private Throwable firstFailure;
    private Throwable terminalOutcome;
    private int activeIngress;
    private int activeConsumers;

    public synchronized State state() {
        return state;
    }

    public synchronized void publishRunning() {
        if (state != State.NEW) {
            throw new IllegalStateException(
                    "Paimon service cannot enter RUNNING from " + state);
        }
        state = State.RUNNING;
    }

    public synchronized Ingress enter(String operation) throws Exception {
        if (state == State.RUNNING) {
            activeIngress++;
            return new Ingress(this);
        }
        throwRejected(operation);
        throw new AssertionError("unreachable");
    }

    /**
     * Admits ingress and selects the stopping rejection under the same lifecycle lock, so a caller
     * narrowing on that rejection cannot observe {@link #beginStopping()} landing between its own
     * state check and the admission.
     */
    public synchronized Ingress enter(String operation, Supplier<? extends Exception> stoppingRejection)
            throws Exception {
        if (state == State.RUNNING) {
            activeIngress++;
            return new Ingress(this);
        }
        if (firstFailure == null && (state == State.STOPPING || state == State.CLOSED)) {
            throw stoppingRejection.get();
        }
        throwRejected(operation);
        throw new AssertionError("unreachable");
    }

    public synchronized boolean beginStopping() {
        if (state == State.NEW || state == State.RUNNING) {
            state = State.STOPPING;
            notifyAll();
            return true;
        }
        return false;
    }

    public synchronized Throwable fail(Throwable failure) {
        if (failure == null) {
            throw new IllegalArgumentException("Lifecycle failure must not be null");
        }
        if (firstFailure == null) {
            firstFailure = failure;
        }
        if (state != State.CLOSED) {
            state = State.FAILED;
        }
        notifyAll();
        return firstFailure;
    }

    public synchronized Throwable firstFailure() {
        return firstFailure;
    }

    public synchronized ConsumerPermit tryStartConsumer(
            boolean stopDrain, Runnable markConsumerStarted) {
        return tryStartConsumer(stopDrain, () -> true, markConsumerStarted);
    }

    /**
     * Attempts to admit a callback while evaluating the caller's additional fence in the same
     * lifecycle critical section as the state and failure checks.
     */
    public synchronized ConsumerPermit tryStartConsumer(
            boolean stopDrain,
            BooleanSupplier additionalAdmissionFence,
            Runnable markConsumerStarted) {
        if (additionalAdmissionFence == null) {
            throw new IllegalArgumentException("Consumer admission fence must not be null");
        }
        if (markConsumerStarted == null) {
            throw new IllegalArgumentException("Consumer-start marker must not be null");
        }
        boolean permitted =
                firstFailure == null
                        && ((!stopDrain && state == State.RUNNING)
                                || (stopDrain && state == State.STOPPING))
                        && additionalAdmissionFence.getAsBoolean();
        if (!permitted) {
            return null;
        }
        markConsumerStarted.run();
        activeConsumers++;
        return new ConsumerPermit(this);
    }

    public synchronized void awaitQuiescence() throws InterruptedException {
        while (!isQuiescentLocked()) {
            wait();
        }
    }

    /**
     * H1: Bounded quiescence wait allowing the close worker to observe STOP timeout expiration
     * periodically instead of parking forever in {@link Object#wait()}.
     */
    public synchronized boolean awaitQuiescence(long timeoutMillis) throws InterruptedException {
        if (isQuiescentLocked()) {
            return true;
        }
        if (timeoutMillis <= 0L) {
            return false;
        }
        long deadlineNanos = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!isQuiescentLocked()) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                return false;
            }
            long millis = remainingNanos / 1_000_000L;
            int nanos = (int) (remainingNanos % 1_000_000L);
            wait(millis, nanos);
        }
        return true;
    }

    public synchronized boolean isQuiescent() {
        return isQuiescentLocked();
    }

    public synchronized int activeIngressCount() {
        return activeIngress;
    }

    public synchronized int activeConsumerCount() {
        return activeConsumers;
    }

    public synchronized Throwable publishClosed(Throwable outcome) {
        if (state == State.CLOSED) {
            return terminalOutcome;
        }
        terminalOutcome = outcome;
        state = State.CLOSED;
        notifyAll();
        return terminalOutcome;
    }

    public synchronized Throwable terminalOutcome() {
        return terminalOutcome;
    }

    private boolean isQuiescentLocked() {
        return activeIngress == 0 && activeConsumers == 0;
    }

    private void releaseIngress() {
        synchronized (this) {
            if (activeIngress <= 0) {
                throw new IllegalStateException("No active service ingress to release");
            }
            activeIngress--;
            if (isQuiescentLocked()) {
                notifyAll();
            }
        }
    }

    private void releaseConsumer() {
        synchronized (this) {
            if (activeConsumers <= 0) {
                throw new IllegalStateException("No active callback Consumer to release");
            }
            activeConsumers--;
            if (isQuiescentLocked()) {
                notifyAll();
            }
        }
    }

    private void throwRejected(String operation) throws Exception {
        if (firstFailure != null) {
            rethrow(firstFailure);
        }
        throw new IllegalStateException(
                "Paimon service rejects " + operation + " while lifecycle is " + state);
    }

    private static void rethrow(Throwable failure) throws Exception {
        if (failure instanceof Exception) {
            throw (Exception) failure;
        }
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        throw new IllegalStateException("Paimon service failed", failure);
    }

    public static final class Ingress implements AutoCloseable {
        private PaimonServiceLifecycle owner;

        private Ingress(PaimonServiceLifecycle owner) {
            this.owner = owner;
        }

        @Override
        public synchronized void close() {
            PaimonServiceLifecycle current = owner;
            if (current != null) {
                owner = null;
                current.releaseIngress();
            }
        }
    }

    public static final class ConsumerPermit implements AutoCloseable {
        private PaimonServiceLifecycle owner;

        private ConsumerPermit(PaimonServiceLifecycle owner) {
            this.owner = owner;
        }

        @Override
        public synchronized void close() {
            PaimonServiceLifecycle current = owner;
            if (current != null) {
                owner = null;
                current.releaseConsumer();
            }
        }
    }
}
