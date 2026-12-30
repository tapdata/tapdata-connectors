package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.AlertCode.*;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest.await;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static java.util.concurrent.TimeUnit.SECONDS;

import io.tapdata.connector.paimon.metrics.CommitMetricsPolicyTest.Fixture;

import org.apache.paimon.metrics.MetricGroup;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

class AlertMetricsPolicyTest {
    static Map<String, Object> alert(Fixture f, AlertCode code) throws Exception {
        await(() -> f.events.stream().anyMatch(e -> code.name().equals(e.fields.get("alertCode"))));
        PaimonMetricEvent event =
                f.events.stream()
                        .filter(e -> code.name().equals(e.fields.get("alertCode")))
                        .findFirst()
                        .orElseThrow();
        assertEquals(EventType.DEGRADATION_ALERT, event.type);
        assertTrue(event.deliverToTaskLog);
        assertEquals(code == COMMIT_FAILED || code == COMPACTION_FAILED, event.priorityTaskLog);
        return event.fields;
    }

    @Test
    void m01ConfirmedAppendAndCompactHasNoRetryAlert() throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(2, 2, true, false);
            f.ctx.commit();
            f.stop.complete(null);
            f.first(EventType.SERVICE_STOP_SUMMARY);
            assertTrue(f.events(EventType.DEGRADATION_ALERT).isEmpty());
            assertEquals(0, f.c.stats.alertsTotal.get());
        }
    }

    @Test
    void slowRetryAndStateSaveFailureHaveIndependentEvidence() throws Exception {
        try (Fixture f = new Fixture()) {
            doAnswer(
                            i -> {
                                f.clock.addAndGet(SECONDS.toNanos(10));
                                f.report(3, 2, true, false);
                                return null;
                            })
                    .when(f.committer)
                    .commit(anyLong(), anyList());
            doThrow(new IOException("private")).when(f.store).save(anyLong());
            assertThrows(IOException.class, f.ctx::commit);
            assertEquals(1L, alert(f, COMMIT_RETRY).get("kernelRetryCount"));
            assertEquals(10000L, alert(f, SLOW_COMMIT).get("durationMs"));
            var failure = alert(f, COMMIT_FAILED);
            assertEquals(2L, failure.get("filesAdded"));
            assertEquals("STATE_SAVE", failure.get("failureStage"));
            assertEquals(1L, failure.get("kernelRetryCount"));
            assertFalse(failure.toString().contains("private"));
        }
    }

    @Test
    void failedFilterReportAndDiagnosticNeverMasqueradeAsConfirmation() throws Exception {
        try (Fixture f = new Fixture()) {
            doThrow(new IllegalArgumentException()).when(f.committer).commit(anyLong(), anyList());
            when(f.committer.filterAndCommit(anyMap()))
                    .thenAnswer(
                            i -> {
                                f.report(3, 1, true, false);
                                f.clock.set(SECONDS.toNanos(11));
                                throw new IllegalStateException();
                            });
            assertThrows(IllegalStateException.class, f.ctx::commit);
            for (AlertCode code : List.of(COMMIT_FAILED, COMMIT_RETRY, SLOW_COMMIT)) {
                var fields = alert(f, code);
                for (String key :
                        List.of(
                                "kernelRetryCount",
                                "kernelDurationMs",
                                "attempts",
                                "snapshots",
                                "filesAdded")) assertFalse(fields.containsKey(key));
            }
            assertEquals("CONFIRM", alert(f, COMMIT_FAILED).get("failureStage"));
            for (FailureStage stage : FailureStage.values())
                f.c.diagnostic("db.t", stage, new IOException("secret"));
            f.stop.complete(null);
            f.first(EventType.SERVICE_STOP_SUMMARY);
            assertEquals(3, f.events(EventType.DEGRADATION_ALERT).size());
            assertEquals(4, f.events(EventType.DIAGNOSTIC_FAILURE).size());
            for (var e : f.events(EventType.DIAGNOSTIC_FAILURE)) {
                assertFalse(e.deliverToTaskLog);
                assertEquals("ERROR", e.severity);
                assertFalse(e.fields.toString().contains("secret"));
            }
        }
    }

    @Test
    void m16RepetitionStalenessSpacingAndCalibratedLevelZero() throws Exception {
        try (Fixture f = new Fixture()) {
            var buffer = f.table.scope.createMetricGroup("writerBuffer", Map.of());
            buffer.gauge("usedWriteBufferSizeByte", () -> 90L);
            buffer.gauge("totalWriteBufferSizeByte", () -> 100L);
            var compact = f.table.scope.createMetricGroup("compaction", Map.of());
            AtomicLong files = new AtomicLong(29);
            compact.gauge("maxLevel0FileCount", files::get);
            compact.gauge("avgLevel0FileCount", () -> 25.0);
            f.table.recordBatch(true, 1, 0, 0, 1, 1);
            var old = f.table.gauges;
            f.c.alerts.sample(f.table, old, 0, 0, 0);
            f.clock.set(SECONDS.toNanos(4));
            f.c.alerts.sample(
                    f.table,
                    new KernelGaugeSnapshot(f.table.scope, f.table.capabilities, 2, f.clock.get()),
                    0,
                    0,
                    0);
            f.clock.set(SECONDS.toNanos(601));
            f.c.alerts.sample(
                    f.table,
                    new KernelGaugeSnapshot(f.table.scope, f.table.capabilities, 3, 0),
                    0,
                    0,
                    0);
            assertEquals(0, f.c.stats.alertsTotal.get());
            files.set(30);
            f.table.recordBatch(true, 1, 0, 0, 1, 1);
            assertEquals(0, f.c.stats.alertsTotal.get(), "the earlier breach is stale");
            f.clock.addAndGet(SECONDS.toNanos(5));
            f.table.recordBatch(true, 1, 0, 0, 1, 1);
            assertEquals(2, alert(f, BUFFER_HIGH_WATERMARK).get("consecutiveBreaches"));
            assertEquals(30L, alert(f, LEVEL0_BACKLOG).get("effectiveThreshold"));
        }
    }

    @Test
    void singleHighWaterWithSurge() throws Exception {
        try (Fixture f = new Fixture()) {
            MetricGroup buffer = f.table.scope.createMetricGroup("writerBuffer", Map.of());
            AtomicLong count = new AtomicLong(18), used = new AtomicLong(10);
            buffer.gauge("usedWriteBufferSizeByte", used::get);
            buffer.gauge("totalWriteBufferSizeByte", () -> 100L);
            buffer.gauge("bufferPreemptCount", count::get);
            f.table.recordBatch(true, 1, 0, 0, 1, 1);
            count.set(21);
            used.set(85);
            f.clock.set(SECONDS.toNanos(5));
            f.table.recordBatch(true, 1, 0, 0, 1, 1);
            assertEquals(3L, alert(f, BUFFER_PREEMPT_SURGE).get("preemptDelta"));
            assertEquals(1, alert(f, BUFFER_HIGH_WATERMARK).get("consecutiveBreaches"));
        }
    }

    @Test
    void independentQueueCheckAndSlowTaskDedup() throws Exception {
        try (Fixture f = new Fixture()) {
            Object h = f.table.onSubmitted(1, 0);
            f.table.onStarted(1, h, 0);
            List<Object> waiting = new ArrayList<>();
            for (int i = 2; i <= 9; i++) waiting.add(f.table.onSubmitted(i, 0));
            for (int i = 1; i <= 2; i++) {
                int n = i;
                f.clock.set(SECONDS.toNanos(30L * i));
                f.c.notifyEarlierDeadline();
                await(() -> f.events(EventType.COMPACTION_IN_PROGRESS).size() == n);
                if (i == 1) assertEquals(0, f.c.stats.alertsTotal.get());
            }
            assertEquals(8L, alert(f, COMPACTION_QUEUE_BACKLOG).get("waitingTasks"));
            assertEquals("in_progress", alert(f, SLOW_COMPACTION).get("phase"));
            assertFalse(alert(f, SLOW_COMPACTION).containsKey("beforeFiles"));
            f.table.onTerminal(
                    1,
                    h,
                    CompactionOutcome.COMPLETED,
                    f.clock.get(),
                    60000,
                    1,
                    1,
                    100,
                    50,
                    null,
                    null);
            assertEquals(0, f.c.stats.alertsSuppressedTotal.get());
            waiting.forEach(w -> f.table.onSubmissionRolledBack(0, w));
            CompactionMetricsPolicyTest.empty(f.table);
        }
    }

    @Test
    void m10LateIoAndNativeFailuresAlertButAuthorizedCancellationDoesNot() throws Exception {
        try (Fixture f = new Fixture(true)) {
            CompactionMetricsPolicyTest.lateIo(f);
            assertEquals("CONTROL_FAILURE", alert(f, COMPACTION_FAILED).get("outcome"));
            assertEquals("io_failure", alert(f, COMPACTION_FAILED).get("errorSummary"));
            f.c.alerts.failed(
                    f.table, 2, CompactionOutcome.STOP_AUTHORIZED_CANCELLATION, 1, null, null);
            assertEquals(0, f.c.stats.alertsSuppressedTotal.get());
            f.c.alerts.failed(
                    f.table, 3, CompactionOutcome.NATIVE_TASK_FAILURE, 1, "IOException", null);
            assertEquals(1, f.c.stats.alertsSuppressedTotal.get());
        }
    }

    @Test
    void m27ConcurrentSuppressionReemitEvictionAndCloseSettleOnlyOnce() throws Exception {
        try (Fixture f = new Fixture()) {
            Runnable fail =
                    () ->
                            f.c.alerts.failed(
                                    f.table,
                                    1,
                                    CompactionOutcome.CONTROL_FAILURE,
                                    0,
                                    "Error",
                                    null);
            CompletableFuture.allOf(
                            java.util.stream.IntStream.range(0, 32)
                                    .mapToObj(i -> CompletableFuture.runAsync(fail))
                                    .toArray(CompletableFuture[]::new))
                    .get(5, SECONDS);
            assertEquals(31, f.c.stats.alertsSuppressedTotal.get());
            f.clock.set(SECONDS.toNanos(300));
            fail.run();
            fail.run();
            await(() -> f.events(EventType.DEGRADATION_ALERT).size() == 2);
            assertEquals(
                    31L,
                    f.events(EventType.DEGRADATION_ALERT).get(1).fields.get("suppressedSinceLast"));
            for (int i = 0; i < 4096; i++) {
                var t = f.c.openTable("db.t" + i, f.table.capabilities);
                f.c.alerts.queue(t, 0, true);
                t.close();
            }
            assertEquals(1, f.c.stats.alertStateEvictions.get());
            fail.run();
            assertEquals(3, f.c.stats.alertsTotal.get());
            f.table.close();
            f.stop.complete(null);
            assertEquals(32L, f.first(EventType.SERVICE_STOP_SUMMARY).get("alertsSuppressedTotal"));
        }
    }

    @Test
    void healthyTablesDoNotPolluteAlertLruOrEvictDegradedCooldown() throws Exception {
        try (Fixture f = new Fixture()) {
            // Establish an active cooldown with suppressed count on the degraded table.
            Runnable fail =
                    () ->
                            f.c.alerts.failed(
                                    f.table,
                                    1,
                                    CompactionOutcome.CONTROL_FAILURE,
                                    1,
                                    "Error",
                                    null);
            fail.run();
            for (int i = 0; i < 3; i++) fail.run();
            assertEquals(1, f.c.stats.alertsTotal.get());
            assertEquals(3, f.c.stats.alertsSuppressedTotal.get());

            // 2,500 healthy PK tables sampling buffer=10%, level0=1 must not populate alert LRU
            // (which has maxAlertKeys=4096) or evict the degraded table's cooldown.
            for (int i = 0; i < 2500; i++) {
                var healthy = f.c.openTable("db.healthy_" + i, f.table.capabilities);
                var buf = healthy.scope.createMetricGroup("writerBuffer", Map.of());
                buf.gauge("usedWriteBufferSizeByte", () -> 10L);
                buf.gauge("totalWriteBufferSizeByte", () -> 100L);
                var cmp = healthy.scope.createMetricGroup("compaction", Map.of());
                cmp.gauge("maxLevel0FileCount", () -> 1L);
                cmp.gauge("avgLevel0FileCount", () -> 1.0);
                healthy.bound();
                healthy.install();
                healthy.recordBatch(true, 1, 0, 0, 1, 1);
                assertFalse(healthy.hasGaugeAlertState);
                healthy.close();
            }
            assertEquals(0, f.c.stats.alertStateEvictions.get());

            // Degraded table is still within its 300s cooldown: next failure is suppressed.
            f.clock.set(SECONDS.toNanos(100));
            fail.run();
            assertEquals(1, f.c.stats.alertsTotal.get());
            assertEquals(4, f.c.stats.alertsSuppressedTotal.get());

            // After 300s cooldown expires, re-emit reports all 4 suppressed alerts intact.
            f.clock.set(SECONDS.toNanos(300));
            fail.run();
            await(() -> f.events(EventType.DEGRADATION_ALERT).size() == 2);
            assertEquals(
                    4L,
                    f.events(EventType.DEGRADATION_ALERT).get(1).fields.get("suppressedSinceLast"));

            // Verify a single breach followed by a healthy sample resets consecutiveBreaches.
            var buf = f.table.scope.createMetricGroup("writerBuffer", Map.of());
            AtomicLong used = new AtomicLong(90);
            buf.gauge("usedWriteBufferSizeByte", used::get);
            buf.gauge("totalWriteBufferSizeByte", () -> 100L);
            f.table.recordBatch(true, 1, 0, 0, 1, 1);
            assertTrue(f.table.hasGaugeAlertState);
            used.set(10);
            f.clock.addAndGet(SECONDS.toNanos(5));
            f.table.recordBatch(true, 1, 0, 0, 1, 1);
            used.set(90);
            f.clock.addAndGet(SECONDS.toNanos(5));
            f.table.recordBatch(true, 1, 0, 0, 1, 1);
            assertEquals(2, f.c.stats.alertsTotal.get());
        }
    }
}
