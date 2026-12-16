package io.tapdata.connector.doris.streamload;

import io.tapdata.entity.logger.TapLogger;

import java.util.concurrent.TimeUnit;

/** Aggregated across the loaders of one connector. Never log keys, rows or table names. */
public final class DorisWriteStats {
    static final class Call {
        int switches;
        int repeatedGroups;
        boolean grouped;
        int capacitySplits;
        int loads;
        long loadNanos;
    }

    private long start = System.nanoTime();
    private long calls, singles, switches, repeatedGroups, grouped, capacitySplits, loads, loadNanos, failures;

    synchronized void record(int rows, Call call, boolean success) {
        calls++;
        if (rows == 1) singles++;
        switches += call.switches;
        repeatedGroups += call.repeatedGroups;
        if (call.grouped) grouped++;
        capacitySplits += call.capacitySplits;
        loads += call.loads;
        loadNanos += call.loadNanos;
        if (!success) failures++;
        long now = System.nanoTime();
        if (now - start < TimeUnit.MINUTES.toNanos(1)) return;
        TapLogger.info("DorisWriteStats", "intervalMs={} calls={} singleRowCalls={} columnSwitches={} "
                        + "repeatedGroups={} groupedCalls={} capacitySplits={} loadAttempts={} loadMs={} failedCalls={}",
                TimeUnit.NANOSECONDS.toMillis(now - start), calls, singles, switches, repeatedGroups, grouped,
                capacitySplits, loads, TimeUnit.NANOSECONDS.toMillis(loadNanos), failures);
        start = now;
        calls = singles = switches = repeatedGroups = grouped = capacitySplits = loads = loadNanos = failures = 0;
    }
}
