package io.tapdata.connector.doris;

import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;
import io.tapdata.connector.doris.streamload.exception.StreamLoadException;
import io.tapdata.exception.*;
import org.apache.http.ConnectionClosedException;
import org.apache.http.NoHttpResponseException;
import org.apache.http.TruncatedChunkException;
import org.apache.http.conn.ConnectTimeoutException;
import org.junit.jupiter.api.Test;
import javax.net.ssl.SSLHandshakeException;
import java.io.EOFException;
import java.io.IOException;
import java.net.*;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import static org.junit.jupiter.api.Assertions.*;

class DorisExceptionClassificationTest {
    private final DorisExceptionCollector collector = new DorisExceptionCollector();

    @Test
    void recognizesWrappedTransportFailures() {
        for (Exception cause : Arrays.asList(new ConnectException(), new NoRouteToHostException(),
                new UnknownHostException(), new SocketTimeoutException(), new ConnectTimeoutException(),
                new NoHttpResponseException("peer"), new ConnectionClosedException("peer"),
                new TruncatedChunkException("peer"), new SocketException("Connection reset by peer"),
                new SocketException("Broken pipe"), new DorisRetryableException("[BRPC_ERROR]RPC timeout"))) {
            assertTrue(DorisExceptionCollector.isTransientStreamLoadFailure(new StreamLoadException(cause)), cause.toString());
        }
    }

    @Test
    void doesNotMarkLocalOrPermanentFailuresAsTransient() {
        for (Exception cause : Arrays.asList(new IOException("disk full"), new EOFException(),
                new InterruptedException(), new SocketException("Socket closed"),
                new SSLHandshakeException("certificate expired"), new StreamLoadException("Publish Timeout"),
                new DorisRetryableException("unknown column"), new DorisRetryableException("connection reset"),
                new DorisRetryableException("[THRIFT_RPC_ERROR]access denied"),
                new DorisRetryableException("too many filtered rows\n[BRPC_ERROR]RPC timeout"))) {
            assertFalse(DorisExceptionCollector.isTransientStreamLoadFailure(cause), cause.toString());
        }
    }

    @Test
    void serverFailureIsClassifiedAndRetainsOriginalCause() {
        SQLException cause = new SQLException("database rejected request", "08003");
        TapPdkTerminateByServerEx result = assertThrows(TapPdkTerminateByServerEx.class, () -> collector.collectTerminateByServer(cause));
        assertSame(cause, result.getCause());
    }

    @Test
    void authFailureIsClassifiedAndRetainsOriginalCause() {
        SQLException cause = new SQLException("database rejected request", "28000");
        TapPdkUserPwdInvalidEx result = assertThrows(TapPdkUserPwdInvalidEx.class, () -> collector.collectUserPwdInvalid("reader", cause));
        assertSame(cause, result.getCause());
    }

    @Test
    void readFailureIsClassifiedAndRetainsOriginalCause() {
        SQLException cause = new SQLException("database rejected request", "42000");
        TapPdkReadMissingPrivilegesEx result = assertThrows(TapPdkReadMissingPrivilegesEx.class, () -> collector.collectReadPrivileges("select", Collections.singletonList("SELECT"), cause));
        assertSame(cause, result.getCause());
    }

    @Test
    void writeFailureIsClassifiedAndRetainsOriginalCause() {
        SQLException cause = new SQLException("database rejected request", "42000");
        TapPdkWriteMissingPrivilegesEx result = assertThrows(TapPdkWriteMissingPrivilegesEx.class, () -> collector.collectWritePrivileges("insert", Collections.singletonList("INSERT"), cause));
        assertSame(cause, result.getCause());
    }

    @Test
    void unrelatedFailureIsNotMisclassified() {
        SQLException cause = new SQLException("unrelated");
        assertDoesNotThrow(() -> collector.collectTerminateByServer(cause));
        assertDoesNotThrow(() -> collector.collectUserPwdInvalid("reader", cause));
        assertDoesNotThrow(() -> collector.collectReadPrivileges("select", Collections.emptyList(), cause));
        assertDoesNotThrow(() -> collector.collectWritePrivileges("insert", Collections.emptyList(), cause));
    }
}
