package io.tapdata.connector.iceberg.commit;

import io.tapdata.entity.event.TapCallbackOffset;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MicroBatchCoordinatorTest {

    @Test
    void triggersBySizeAndByTime() {
        MicroBatchCoordinator coord = new MicroBatchCoordinator(3, 1000L);

        TableIdentifier table = TableIdentifier.of("db", "t1");
        MicroBatchCoordinator.Decision d1 = coord.acceptCdc(table, 2, Set.of("lane-1"), 100L);
        assertFalse(d1.shouldCommit());
        assertFalse(coord.shouldCommit(table, 500L));
        assertTrue(coord.shouldCommit(table, 1100L));

        MicroBatchCoordinator.Decision d2 = coord.acceptCdc(table, 1, Set.of("lane-1"), 200L);
        assertTrue(d2.isBySize());
        assertTrue(d2.shouldCommit());
    }

    @Test
    void enforcesMultiTableSharedLaneBarrierAndHeartbeatQueueing() {
        MicroBatchCoordinator coord = new MicroBatchCoordinator(10, 5000L);
        TapCallbackOffset off100 = new TapCallbackOffset().streamOffset("100");
        TapCallbackOffset off101 = new TapCallbackOffset().streamOffset("101");
        TapCallbackOffset hb102 = new TapCallbackOffset().streamOffset("102");

        // Heartbeat with NO uncommitted data fires immediately
        TapCallbackOffset hb0 = new TapCallbackOffset().streamOffset("0");
        MicroBatchCoordinator.CallbackReservation immediateHb = coord.registerControl("lane-1", hb0);
        assertNotNull(immediateHb);
        assertEquals("0", immediateHb.getPayload().get(TapCallbackOffset.KEY_STREAM_OFFSET));

        assertNull(coord.callbackSucceeded(immediateHb));

        TableIdentifier first = TableIdentifier.of("a.b", "c");
        TableIdentifier second = TableIdentifier.of("a", "b.c");

        // Table A gets offset 100 on lane-1
        coord.acceptCdc(first, 1, Set.of("lane-1"), 10L);
        coord.reserveCdcOffset("lane-1", off100);

        // Table B gets offset 101 on lane-1
        coord.acceptCdc(second, 1, Set.of("lane-1"), 20L);
        coord.reserveCdcOffset("lane-1", off101);

        // Heartbeat 102 arrives while Table A & B are uncommitted -> MUST queue, NOT fire immediately
        assertNull(coord.registerControl("lane-1", hb102));

        // Table B commits FIRST -> nothing may be released yet because Table A (offset 100) is uncommitted!
        MicroBatchCoordinator.CommitTarget targetB = coord.captureCommitTarget(second);
        List<MicroBatchCoordinator.CallbackReservation> afterB = coord.markCommitted(targetB);
        assertTrue(afterB.isEmpty());

        // Table A commits SECOND -> all three (100, 101, 102) release in strict arrival order!
        MicroBatchCoordinator.CommitTarget targetA = coord.captureCommitTarget(first);
        List<MicroBatchCoordinator.CallbackReservation> afterA = coord.markCommitted(targetA);
        assertEquals(1, afterA.size());
        MicroBatchCoordinator.CallbackReservation next = afterA.get(0);
        for (String offset : List.of("100", "101", "102")) {
            assertEquals(offset, next.getPayload().get(TapCallbackOffset.KEY_STREAM_OFFSET));
            assertTrue(coord.drainReadyReservations().isEmpty());
            next = coord.callbackSucceeded(next);
        }
        assertNull(next);
    }
}
