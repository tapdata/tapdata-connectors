package io.tapdata.connector.paimon.metrics;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

class PaimonDualHistogramTest {
    @Test
    void cumulativeSecondsAndRollingMillis() {
        PaimonDualHistogram h = new PaimonDualHistogram();
        assertEquals(0, h.snapshot().windowP95Millis());
        for (int i = 1; i <= 10000; i++) h.update(i * 10L);
        HistogramSnapshot s = h.snapshot();
        assertEquals(10000, s.count());
        assertEquals(500050, s.sumSeconds(), 1e-6);
        assertEquals(99950, s.windowP95Millis());
        assertEquals(100000, s.windowMaxMillis());
        assertEquals(16, s.upperBoundsSeconds().length);
        for (int i = 0; i < 16; i++) {
            assertEquals(
                    Math.min(10000, (long) (100 * s.upperBoundsSeconds()[i])),
                    s.cumulativeBucketCounts()[i]);
        }
    }

    @Test
    void atomicAndDefensivelyCopiedDuringUpdates() throws Exception {
        PaimonDualHistogram h = new PaimonDualHistogram();
        AtomicBoolean sampled = new AtomicBoolean();
        var writer =
                CompletableFuture.runAsync(
                        () -> {
                            for (int i = 0; i < 20000 || !sampled.get(); i++) h.update(1000);
                        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        try {
            do {
                HistogramSnapshot s = h.snapshot();
                long[] buckets = s.cumulativeBucketCounts();
                assertEquals(s.count(), buckets[15]);
                assertEquals(s.count(), s.sumSeconds(), 0);
                for (int j = 1; j < 16; j++) assertTrue(buckets[j] >= buckets[j - 1]);
                buckets[15] = -1;
                s.upperBoundsSeconds()[15] = -1;
                assertEquals(s.count(), s.cumulativeBucketCounts()[15]);
                assertEquals(Double.POSITIVE_INFINITY, s.upperBoundsSeconds()[15]);
                sampled.set(true);
            } while (!writer.isDone() && System.nanoTime() - deadline < 0);
        } finally {
            sampled.set(true);
            writer.get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void busyIntersectionsAcrossWrapAndCancellation() {
        long start = Long.MAX_VALUE - TimeUnit.SECONDS.toNanos(12);
        long sec = TimeUnit.SECONDS.toNanos(1);
        SlidingBusyWindow w = new SlidingBusyWindow();
        assertEquals(0, w.ratio(start));
        w.record(start, start + 30 * sec);
        w.record(start + 20 * sec, start + 45 * sec);
        assertEquals(.75, w.ratio(start + 45 * sec));
        assertEquals(.5, w.ratio(start + 75 * sec));
        assertEquals(.5, w.ratio(start + 65 * sec));
        w.record(start + 80 * sec, start + 80 * sec);
        assertEquals(0, w.ratio(start + 110 * sec));
        assertEquals(1, w.ratio(start + 180 * sec, start + 110 * sec));
        w.record(start + 110 * sec, start + 180 * sec);
        assertEquals(.5, w.ratio(start + 210 * sec));
    }

    @Test
    void sharedThrottleExcludesDirectSampleAndHonorsExactDeadlineAcrossWrap() {
        ThrottledBatchState state = new ThrottledBatchState();
        long start = Long.MAX_VALUE - 1;
        assertFalse(state.shouldAggregate(start, 10));
        state.direct(start);
        assertTrue(state.shouldAggregate(start + 9, 10));
        assertTrue(state.aggregate(7));
        assertFalse(state.aggregate(3));
        assertEquals(2, state.aggregatedCount);
        assertEquals(start, state.windowStartedNanos);
        assertEquals(10, state.totalDurationMs);
        assertEquals(7, state.maxDurationMs);
        assertFalse(state.shouldAggregate(start + 10, 10));
    }

    @Test
    void subMillisecondNanosPreserveSumBucketsAndErrorIsolation() {
        AtomicLong errors = new AtomicLong();
        AtomicInteger reports = new AtomicInteger();
        PaimonDualHistogram h = new PaimonDualHistogram(errors, reports::incrementAndGet);
        h.updateNanos(-1L);
        assertEquals(0, h.getCount());
        assertEquals(0, reports.get());

        for (int i = 0; i < 1000; i++) {
            h.updateNanos(500_000L);
        }
        HistogramSnapshot subMs = h.snapshot();
        assertEquals(1000, subMs.count());
        assertEquals(0.5, subMs.sumSeconds(), 1e-9);
        assertEquals(1000, subMs.cumulativeBucketCounts()[0]);
        assertEquals(0, subMs.windowP95Millis());
        assertEquals(0, subMs.windowMaxMillis());
        assertEquals(1000, reports.get());

        h.updateNanos(1_500_000L);
        HistogramSnapshot mixed = h.snapshot();
        assertEquals(1001, mixed.count());
        assertEquals(0.5015, mixed.sumSeconds(), 1e-9);
        assertEquals(1000, mixed.cumulativeBucketCounts()[0]);
        assertEquals(1001, mixed.cumulativeBucketCounts()[1]);
        assertEquals(1, mixed.windowMaxMillis());

        PaimonDualHistogram failing =
                new PaimonDualHistogram(
                        errors,
                        () -> {
                            throw new IllegalStateException("report failed");
                        });
        assertDoesNotThrow(() -> failing.updateNanos(250_000L));
        assertEquals(1, failing.getCount());
        assertEquals(0.00025, failing.snapshot().sumSeconds(), 1e-9);
        assertEquals(1, errors.get());
    }
}
