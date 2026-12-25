package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.Local;

import static org.junit.jupiter.api.Assertions.*;

import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Paired, alternating runs. Only the sampling cadence is virtual. Timings use monotonic wall time.
 */
class PaimonMetricsOverheadBenchmarkTest {
    @TempDir Path temp;
    static final int BATCHES = 700, ROWS = 8, WARMUP = 2, ROUNDS = 10;

    static class Writer implements AutoCloseable {
        final Local f;
        final TapTable table;
        final List<List<TapRecordEvent>> input = new ArrayList<>();
        int next;

        Writer(Path path, boolean enabled) throws Exception {
            f = new Local(path, enabled, x -> {});
            table = f.create("bench", "8", false, true);
            for (int i = 0; i < BATCHES; i++) {
                List<TapRecordEvent> batch = new ArrayList<>();
                for (int j = 0; j < ROWS; j++) {
                    var event =
                            new TapInsertRecordEvent()
                                    .init()
                                    .table("bench")
                                    .after(Map.of("id", i * ROWS + j, "pt", 1));
                    event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
                    event.addInfo("nodeIds", List.of("source"));
                    batch.add(event);
                }
                input.add(batch);
            }
        }

        long run() throws Exception {
            long start = System.nanoTime();
            for (var batch : input) {
                f.clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
                f.service.writeRecords(batch, table, f.context);
            }
            long elapsed = System.nanoTime() - start;
            next += BATCHES;
            if (f.metrics != null) {
                var metrics = f.writer(table).metrics();
                assertEquals(
                        1 + (next - 1) / f.metrics.config.gaugeRefreshMinIntervalMs,
                        metrics.gauges.sampleSequence);
                assertEquals((long) ROWS * next, f.metrics.stats.totalEmittedRows.get());
            } else assertNull(f.writer(table).metrics());
            return elapsed;
        }

        public void close() throws Exception {
            f.close();
        }
    }

    private static double median(long[] samples) {
        Arrays.sort(samples);
        return (samples[ROUNDS / 2 - 1] + samples[ROUNDS / 2]) / 2.0 / BATCHES;
    }

    @Test
    void compareSameWorkloadAndBoundExclusiveSampling() throws Exception {
        try (Writer off = new Writer(temp.resolve("off"), false);
                Writer on = new Writer(temp.resolve("on"), true)) {
            for (int i = 0; i < WARMUP; i++) {
                off.run();
                on.run();
            }
            long[] a = new long[ROUNDS], b = new long[ROUNDS];
            for (int i = 0; i < ROUNDS; i++) {
                if (i % 2 == 0) {
                    a[i] = off.run();
                    b[i] = on.run();
                } else {
                    b[i] = on.run();
                    a[i] = off.run();
                }
            }
            var sample = on.f.writer(on.table).metrics().gauges;
            assertTrue(sample.numWriters >= 2);
            assertEquals(0, on.f.metrics.stats.metricsInternalErrors.get());
            double disabled = median(a), enabled = median(b);
            System.out.printf(
                    Locale.ROOT,
                    "PAIMON_METRICS_BENCHMARK buckets=8 writers=%d warmup=%d rounds=%d"
                        + " batchesPerRound=%d rowsPerBatch=%d falseNsPerBatch=%.2f"
                        + " trueNsPerBatch=%.2f deltaPct=%+.2f falseRowsPerSec=%.0f"
                        + " trueRowsPerSec=%.0f samples=%d/%d%n",
                    sample.numWriters,
                    WARMUP,
                    ROUNDS,
                    BATCHES,
                    ROWS,
                    disabled,
                    enabled,
                    100 * (enabled / disabled - 1),
                    ROWS * 1e9 / disabled,
                    ROWS * 1e9 / enabled,
                    sample.sampleSequence,
                    on.next);
        }
    }
}
