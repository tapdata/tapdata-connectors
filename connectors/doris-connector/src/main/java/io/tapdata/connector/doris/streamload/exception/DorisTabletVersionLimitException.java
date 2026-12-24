package io.tapdata.connector.doris.streamload.exception;

/** Doris rejected the Stream Load because a tablet exceeded its version limit (E-235). */
public final class DorisTabletVersionLimitException extends DorisRuntimeException {
    public DorisTabletVersionLimitException(String response) {
        super(response);
    }
}
