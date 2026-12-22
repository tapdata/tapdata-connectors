package io.tapdata.connector.paimon.metrics;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/** Isolate instrumentation faults without swallowing VM failures or consuming interrupts. */
public final class MetricsGuard {
    private MetricsGuard() {}

    public static void nonFatal(Throwable failure) {
        if (failure instanceof VirtualMachineError) throw (VirtualMachineError) failure;
        if (failure instanceof ThreadDeath) throw (ThreadDeath) failure;
    }

    static void run(AtomicLong errors, Runnable action) {
        try {
            action.run();
        } catch (Throwable failure) {
            nonFatal(failure);
            errors.incrementAndGet();
        }
    }

    static <T> T get(AtomicLong errors, Supplier<T> action, T fallback) {
        try {
            return action.get();
        } catch (Throwable failure) {
            nonFatal(failure);
            errors.incrementAndGet();
            return fallback;
        }
    }
}
