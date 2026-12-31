package io.tapdata.connector.paimon.metrics;

import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;

/**
 * Union of completed intervals in finish order. The live task is read from the single worker
 * handle.
 */
final class SlidingBusyWindow {
    private static final long WINDOW = TimeUnit.SECONDS.toNanos(60);
    private final ArrayDeque<long[]> intervals = new ArrayDeque<>();
    private boolean hasLastNanos;
    private long lastNanos;

    synchronized void record(long start, long end) {
        advance(end);
        if (end - start <= 0 || lastNanos - end >= WINDOW) return;
        while (!intervals.isEmpty() && intervals.getLast()[1] - start >= 0) {
            long[] prev = intervals.removeLast();
            if (start - prev[0] > 0) start = prev[0];
            if (prev[1] - end > 0) end = prev[1];
        }
        intervals.addLast(new long[] {start, end});
    }

    private void advance(long now) {
        if (hasLastNanos && now - lastNanos < 0) return;
        hasLastNanos = true;
        lastNanos = now;
        while (!intervals.isEmpty() && now - intervals.getFirst()[1] >= WINDOW)
            intervals.removeFirst();
    }

    synchronized double ratio(long now) {
        return ratio(now, now);
    }

    synchronized double ratio(long now, long runningSince) {
        boolean running = now != runningSince;
        advance(now);
        long busy = running ? Math.min(WINDOW, Math.max(0L, lastNanos - runningSince)) : 0;
        long live = busy;
        for (long[] interval : intervals) {
            long oldest = Math.min(WINDOW, lastNanos - interval[0]);
            long newest = Math.max(live, lastNanos - interval[1]);
            if (oldest > newest) busy += oldest - newest;
        }
        return busy / (double) WINDOW;
    }
}
