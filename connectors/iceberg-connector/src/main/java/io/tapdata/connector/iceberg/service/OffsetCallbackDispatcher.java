package io.tapdata.connector.iceberg.service;

import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;
import io.tapdata.connector.iceberg.schema.WriteAdmissionValidator;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Serializes {@code flushOffsetCallback} invocations and owns CDC offset reservation and
 * Heartbeat barrier registration against {@link MicroBatchCoordinator}.
 */
final class OffsetCallbackDispatcher {

    private final MicroBatchCoordinator coordinator;
    private final SecretRedactor redactor;
    private final Consumer<Throwable> stickyFailureRecorder;
    private final Object callbackLock = new Object();
    private volatile Consumer<Object> flushOffsetCallback;

    OffsetCallbackDispatcher(
            MicroBatchCoordinator coordinator,
            Consumer<Object> flushOffsetCallback,
            SecretRedactor redactor,
            Consumer<Throwable> stickyFailureRecorder) {
        this.coordinator = coordinator;
        this.flushOffsetCallback = flushOffsetCallback;
        this.redactor = redactor == null ? SecretRedactor.empty() : redactor;
        this.stickyFailureRecorder = stickyFailureRecorder;
    }

    void bindCallbackIfAbsent(Consumer<Object> callback) {
        if (this.flushOffsetCallback == null && callback != null) {
            this.flushOffsetCallback = callback;
        }
    }

    boolean isBound() {
        return flushOffsetCallback != null;
    }

    void reserveCdcOffsets(List<TapRecordEvent> events, String tableName) {
        for (TapRecordEvent event : events) {
            Map<String, Object> info = event.getInfo();
            if (info == null) {
                continue;
            }
            Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
            if (streamOffset == null) {
                continue;
            }
            String lane =
                    WriteAdmissionValidator.extractFirstSourceLane(
                            info.get(TapCallbackOffset.KEY_NODE_IDS));
            TapCallbackOffset payload =
                    new TapCallbackOffset()
                            .streamOffset(streamOffset)
                            .tableId(tableName)
                            .syncStage("CDC")
                            .sourceTime((Long) info.get(TapCallbackOffset.KEY_SOURCE_TIME))
                            .nodeIds(info.get(TapCallbackOffset.KEY_NODE_IDS));
            if (event.getReferenceTime() != null) {
                payload.eventTime(event.getReferenceTime());
            }
            coordinator.reserveCdcOffset(lane, payload);
        }
    }

    void handleHeartbeat(HeartbeatEvent hb) {
        Map<String, Object> info = hb.getInfo();
        String stage =
                WriteAdmissionValidator.normalizeSyncStage(
                        info == null ? null : info.get(TapCallbackOffset.KEY_SYNC_STAGE));
        if ("INITIAL_SYNC".equals(stage)) {
            return;
        }
        if (flushOffsetCallback == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                    "CDC Heartbeat requires bound flushOffsetCallback");
        }
        Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
        if (streamOffset == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OFFSET_MISSING, "CDC Heartbeat requires streamOffset");
        }
        Object sourceTime = info.get(TapCallbackOffset.KEY_SOURCE_TIME);
        if (!(sourceTime instanceof Long)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                    "CDC Heartbeat requires a Long sourceTime");
        }
        String sourceLane =
                WriteAdmissionValidator.extractFirstSourceLane(
                        info.get(TapCallbackOffset.KEY_NODE_IDS));
        TapCallbackOffset payload =
                new TapCallbackOffset()
                        .streamOffset(streamOffset)
                        .syncStage("CDC")
                        .sourceTime((Long) sourceTime)
                        .nodeIds(info.get(TapCallbackOffset.KEY_NODE_IDS));
        payload.put(TapCallbackOffset.KEY_EVENT_TIME, hb.getReferenceTime());

        MicroBatchCoordinator.CallbackReservation ready =
                coordinator.registerControl(sourceLane, payload);
        if (ready != null) {
            dispatch(Collections.singletonList(ready));
        }
    }

    void dispatch(List<MicroBatchCoordinator.CallbackReservation> reservations) {
        if (reservations == null || reservations.isEmpty()) {
            return;
        }
        synchronized (callbackLock) {
            for (MicroBatchCoordinator.CallbackReservation reservation : reservations) {
                try {
                    if (flushOffsetCallback == null) {
                        throw new IcebergConnectorException(
                                IcebergErrorCode.ICEBERG_OFFSET_MISSING,
                                "flushOffsetCallback is not bound");
                    }
                    flushOffsetCallback.accept(reservation.getPayload());
                } catch (IcebergConnectorException e) {
                    stickyFailureRecorder.accept(e);
                    throw e;
                } catch (Exception e) {
                    IcebergConnectorException wrapped =
                            new IcebergConnectorException(
                                    IcebergErrorCode.ICEBERG_OFFSET_CALLBACK_FAILED,
                                    "Failed to flush offset callback for lane '"
                                            + reservation.getSourceLane()
                                            + "': "
                                            + e.getMessage(),
                                    e,
                                    redactor);
                    stickyFailureRecorder.accept(wrapped);
                    throw wrapped;
                }
            }
        }
    }

    static List<MicroBatchCoordinator.CallbackReservation> merge(
            List<MicroBatchCoordinator.CallbackReservation> a,
            List<MicroBatchCoordinator.CallbackReservation> b) {
        if (a == null || a.isEmpty()) {
            return b == null ? Collections.emptyList() : b;
        }
        if (b == null || b.isEmpty()) {
            return a;
        }
        List<MicroBatchCoordinator.CallbackReservation> merged = new ArrayList<>(a.size() + b.size());
        merged.addAll(a);
        merged.addAll(b);
        return merged;
    }
}
