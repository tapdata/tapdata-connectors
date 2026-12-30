package io.tapdata.connector.mysql;

import com.mysql.cj.jdbc.Driver;
import io.tapdata.connector.mysql.config.MysqlConfig;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesRequest;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapability;
import io.tapdata.pdk.apis.entity.cdc.CdcEventEmission;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPosition;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPositionKind;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class MysqlCdcCapabilityProbeTest {
    private static final CdcStartPosition LATEST = new CdcStartPosition(CdcStartPositionKind.LATEST, null, null);

    @Test
    void registrationIsOptInForDerivedConnectors() {
        ConnectorFunctions functions = new ConnectorFunctions();
        new MysqlConnector() { }.registerCapabilities(functions, TapCodecsRegistry.create());
        assertNotNull(functions.getStreamReadFunction());
        assertNull(functions.getCdcEventCapabilitiesFunction());
    }

    @Test
    void unresolvedStartsAndUnknownVariantsDoNotContactTheEndpoint() throws Throwable {
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            DataMap config = endpoint(listener.getLocalPort());
            assertUnknown(config, "future", LATEST);
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, new CdcStartPosition(CdcStartPositionKind.SNAPSHOT_BOUNDARY, null, null));
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, new CdcStartPosition(CdcStartPositionKind.RESUME, null, new Object()));
            config.put("useSSL", true);
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, LATEST);
            listener.setSoTimeout(100);
            assertThrows(SocketTimeoutException.class, listener::accept);
        }
    }

    @Test
    void stalledHandshakeReturnsUnknownWithinTheHostBudget() throws Throwable {
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            DataMap config = endpoint(listener.getLocalPort());
            // acceptsURL skips the driver's first handshake. Warm it up off the measured listener.
            try (ServerSocket warmup = new ServerSocket(0, 1, listener.getInetAddress())) {
                MysqlConfig parsed = new MysqlConfig().load(endpoint(warmup.getLocalPort()));
                parsed.setExtParams("connectTimeout=350&socketTimeout=50&autoReconnect=false");
                Properties credentials = new Properties();
                credentials.setProperty("user", parsed.getUser());
                Throwable cause = assertThrows(SQLException.class,
                        () -> new Driver().connect(parsed.getDatabaseUrl(), credentials));
                while (cause.getCause() != null) {
                    cause = cause.getCause();
                }
                assertInstanceOf(SocketTimeoutException.class, cause);
                warmup.setSoTimeout(500);
                warmup.accept().close();
            }

            DataMap slow = new DataMap() {
                private boolean delayed;

                @Override
                public Object get(Object key) {
                    if (!delayed && "deploymentMode".equals(key)) {
                        delayed = true;
                        try {
                            TimeUnit.MILLISECONDS.sleep(600);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(interrupted);
                        }
                    }
                    return super.get(key);
                }
            };
            slow.putAll(config);
            assertUnknown(slow, CdcEventCapabilitiesRequest.STREAM_READ, LATEST);
            listener.setSoTimeout(100);
            assertThrows(SocketTimeoutException.class, listener::accept);

            // With the full budget available the driver must connect and close the stalled socket.
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, LATEST);
            listener.setSoTimeout(500);
            try (java.net.Socket peer = listener.accept()) {
                peer.setSoTimeout(500);
                assertEquals(-1, peer.getInputStream().read());
            }
        }
    }

    private static DataMap endpoint(int port) {
        return DataMap.create().kv("host", "127.0.0.1").kv("port", port).kv("database", "probe").kv("user", "probe");
    }

    private static void assertUnknown(DataMap config, String variant, CdcStartPosition position) throws Throwable {
        TapConnectorContext context = new TapConnectorContext(new TapNodeSpecification(), config, DataMap.create(), new TapLog());
        ConnectorFunctions functions = new ConnectorFunctions();
        new MysqlConnector().registerCapabilities(functions, TapCodecsRegistry.create());
        CdcEventCapabilitiesRequest request = new CdcEventCapabilitiesRequest(List.of("Mixed.Name"), variant, position, Map.of());
        Map<String, CdcEventCapability> events =
                assertTimeout(Duration.ofMillis(1800), () -> functions.getCdcEventCapabilitiesFunction().probe(context, request))
                        .getDefaultCapabilities();
        assertEquals(Set.of("UPDATE", "DELETE"), events.keySet());
        events.values().forEach(event -> {
            assertEquals(CdcEventEmission.UNKNOWN, event.getEmission());
            assertEquals(CdcBeforeImage.UNKNOWN, event.getBefore());
        });
    }
}
