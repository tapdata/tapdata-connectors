package io.tapdata.connector.doris.streamload.exception;

import io.tapdata.exception.TapExClass;
import io.tapdata.exception.TapExCode;

/** A completed HTTP response must not trigger the PDK's default IOException retry. */
@TapExClass(code = 43, module = "doris-connector", prefix = "DORIS")
public final class DorisStreamLoadHttpException extends DorisRuntimeException {
    @TapExCode(describe = "Doris Stream Load returned a non-retryable HTTP status",
            describeCN = "Doris Stream Load 返回不可重试的 HTTP 状态码", recoverable = false)
    public static final String HTTP_REJECTED = "430001";

    private final int status;

    public int getStatus() {
        return status;
    }

    public DorisStreamLoadHttpException(int status, String response) {
        super(response);
        this.status = status;
    }
}
