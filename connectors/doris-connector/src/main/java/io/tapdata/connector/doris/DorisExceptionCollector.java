package io.tapdata.connector.doris;

import io.tapdata.common.exception.AbstractExceptionCollector;
import io.tapdata.common.exception.ExceptionCollector;
import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;
import io.tapdata.connector.doris.streamload.exception.DorisRpcException;
import io.tapdata.connector.doris.streamload.exception.DorisTabletVersionLimitException;
import io.tapdata.connector.doris.streamload.exception.DorisRuntimeException;
import io.tapdata.exception.TapPdkReadMissingPrivilegesEx;
import io.tapdata.exception.TapPdkRetryableEx;
import io.tapdata.exception.TapPdkTerminateByServerEx;
import io.tapdata.exception.TapPdkUserPwdInvalidEx;
import io.tapdata.exception.TapPdkWriteMissingPrivilegesEx;
import io.tapdata.kit.ErrorKit;
import org.apache.http.ConnectionClosedException;
import org.apache.http.NoHttpResponseException;
import org.apache.http.TruncatedChunkException;
import org.apache.http.client.HttpResponseException;
import org.apache.http.conn.ConnectTimeoutException;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;

import static io.tapdata.entity.simplify.TapSimplify.matchThrowable;

public class DorisExceptionCollector extends AbstractExceptionCollector implements ExceptionCollector {
    private static final String PDK_ID = "doris";

    /** The scheduler and the engine must classify the same failure identically. */
    public static boolean isRetryableWrite(Throwable failure) {
        return matchThrowable(failure, TapPdkRetryableEx.class) != null
                || matchThrowable(failure, DorisTabletVersionLimitException.class) != null
                || matchThrowable(failure, DorisRetryableException.class) != null
                || matchThrowable(failure, IOException.class) != null;
    }

    public static boolean isTransientHttpStatus(int status) {
        return status == 408 || status == 429 || status == 502 || status == 503 || status == 504;
    }

    public static boolean isTransientRpc(String message) {
        String firstLine = firstLine(message);
        return (firstLine.startsWith("[thrift_rpc_error]") || firstLine.startsWith("[brpc_error]"))
                && isTransportFailure(firstLine);
    }

    private static String firstLine(String message) {
        return String.valueOf(message).split("[\\r\\n]", 2)[0].toLowerCase(Locale.ROOT);
    }

    private static boolean isTransportFailure(String message) {
        return message.contains("no more data to read") || message.contains("connection reset")
                || message.contains("connection abort") || message.contains("broken pipe")
                || message.contains("connection refused") || message.contains("failed to connect")
                || message.contains("timed out") || message.contains("rpc timeout")
                || message.contains("unexpected eof");
    }

    public static boolean isTransientStreamLoadFailure(Throwable cause) {
        for (int i = 0; cause != null && i < 16; i++, cause = cause.getCause()) {
            if (cause instanceof SSLException || cause instanceof InterruptedException) return false;
            if (cause instanceof HttpResponseException) {
                return isTransientHttpStatus(((HttpResponseException) cause).getStatusCode());
            }
            if (cause instanceof SocketTimeoutException || cause instanceof ConnectTimeoutException
                    || cause instanceof ConnectException || cause instanceof NoRouteToHostException
                    || cause instanceof UnknownHostException || cause instanceof NoHttpResponseException
                    || cause instanceof ConnectionClosedException || cause instanceof TruncatedChunkException) return true;
            if (cause instanceof SocketException) return isTransportFailure(firstLine(cause.getMessage()));
            if (cause instanceof DorisRpcException) return true;
            if (cause instanceof DorisRetryableException && isTransientRpc(cause.getMessage())) return true;
        }
        return false;
    }

    @Override
    public void collectTerminateByServer(Throwable cause) {
        if (cause instanceof SQLException && "08003".equals(((SQLException) cause).getSQLState())) {
            throw new TapPdkTerminateByServerEx(PDK_ID, ErrorKit.getLastCause(cause));
        }
    }

    @Override
    public void collectUserPwdInvalid(String username, Throwable cause) {
        if (cause instanceof SQLException && "28000".equals(((SQLException) cause).getSQLState())) {
            throw new TapPdkUserPwdInvalidEx(PDK_ID, username, ErrorKit.getLastCause(cause));
        }
    }

    @Override
    public void collectReadPrivileges(Object operation, List<String> privileges, Throwable cause) {
        if (cause instanceof SQLException && "42000".equals(((SQLException) cause).getSQLState())) {
            throw new TapPdkReadMissingPrivilegesEx(PDK_ID, operation, privileges, ErrorKit.getLastCause(cause));
        }
    }

    @Override
    public void collectWritePrivileges(Object operation, List<String> privileges, Throwable cause) {
        if (cause instanceof SQLException && "42000".equals(((SQLException) cause).getSQLState())) {
            throw new TapPdkWriteMissingPrivilegesEx(PDK_ID, operation, privileges, ErrorKit.getLastCause(cause));
        }
        if(cause instanceof DorisRuntimeException && cause.getMessage().toLowerCase().contains("access denied")){
            throw new TapPdkWriteMissingPrivilegesEx(PDK_ID, operation, privileges, ErrorKit.getLastCause(cause));
        }
    }
}
