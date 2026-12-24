package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;

/** Doris rejected the load because a tablet exceeded its active version limit. */
final class DorisVersionLimit extends DorisRetryableException {
    DorisVersionLimit(String message) {
        super(message);
    }
}
