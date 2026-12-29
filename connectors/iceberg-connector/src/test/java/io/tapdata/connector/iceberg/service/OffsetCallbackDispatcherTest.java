package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.HeartbeatEvent;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class OffsetCallbackDispatcherTest {
    @Test
    void lateCommitAndHeartbeatCannotOvertakePausedDispatcher() throws Exception {
        MicroBatchCoordinator coordinator = new MicroBatchCoordinator(1, 1000);
        List<Object> seen = new CopyOnWriteArrayList<>();
        OffsetCallbackDispatcher dispatcher = new OffsetCallbackDispatcher(coordinator,
                offset -> seen.add(((TapCallbackOffset) offset).get(TapCallbackOffset.KEY_STREAM_OFFSET)),
                null, failure -> fail(failure));
        coordinator.acceptCdc(TableIdentifier.of("a"), 1, Set.of("lane"), 1);
        coordinator.reserveCdcOffset("lane", new TapCallbackOffset().streamOffset("1"));
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var first = executor.submit(() -> {
                var ready = coordinator.markCommitted(coordinator.captureCommitTarget(TableIdentifier.of("a")));
                claimed.countDown();
                assertTrue(resume.await(5, TimeUnit.SECONDS));
                dispatcher.dispatch(ready);
                return null;
            });
            assertTrue(claimed.await(5, TimeUnit.SECONDS));
            coordinator.acceptCdc(TableIdentifier.of("b"), 1, Set.of("lane"), 2);
            coordinator.reserveCdcOffset("lane", new TapCallbackOffset().streamOffset("2"));
            dispatcher.dispatch(coordinator.markCommitted(coordinator.captureCommitTarget(TableIdentifier.of("b"))));
            dispatcher.handleHeartbeat(heartbeat());
            assertTrue(seen.isEmpty(), seen.toString());
            resume.countDown();
            first.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("1", "2", "3"), seen);
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void ignoresIncompleteControlEventsBeforeRequiringBoundCallback() {
        var dispatcher = new OffsetCallbackDispatcher(
                new MicroBatchCoordinator(1, 1000), null, null, failure -> fail(failure));
        dispatcher.handleHeartbeat(new HeartbeatEvent());
        for (String key : List.of(TapCallbackOffset.KEY_SYNC_STAGE, TapCallbackOffset.KEY_STREAM_OFFSET)) {
            HeartbeatEvent event = heartbeat();
            event.getInfo().remove(key);
            dispatcher.handleHeartbeat(event);
        }
        HeartbeatEvent initial = heartbeat();
        initial.addInfo(TapCallbackOffset.KEY_SYNC_STAGE, "INITIAL_SYNC");
        dispatcher.handleHeartbeat(initial);
        assertThrows(IcebergConnectorException.class, () -> dispatcher.handleHeartbeat(heartbeat()));
        dispatcher.bindCallbackIfAbsent(offset -> fail());
        for (String key : List.of(TapCallbackOffset.KEY_SOURCE_TIME, TapCallbackOffset.KEY_NODE_IDS)) {
            HeartbeatEvent event = heartbeat();
            event.getInfo().remove(key);
            assertThrows(IcebergConnectorException.class, () -> dispatcher.handleHeartbeat(event));
        }
    }

    private static HeartbeatEvent heartbeat() {
        HeartbeatEvent event = new HeartbeatEvent();
        event.setReferenceTime(3L);
        event.addInfo(TapCallbackOffset.KEY_SYNC_STAGE, "CDC");
        event.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, "3");
        event.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, 3L);
        event.addInfo(TapCallbackOffset.KEY_NODE_IDS, List.of("lane"));
        return event;
    }
}
