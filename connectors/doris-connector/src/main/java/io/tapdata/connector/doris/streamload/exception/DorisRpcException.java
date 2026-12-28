package io.tapdata.connector.doris.streamload.exception;

/** Keep the entire Stream Load response in the stack, including the transaction and RPC error. */
public final class DorisRpcException extends DorisRetryableException {
    public DorisRpcException(String response) {
        super(response);
    }
}
