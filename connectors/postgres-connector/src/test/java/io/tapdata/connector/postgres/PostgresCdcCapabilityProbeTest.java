package io.tapdata.connector.postgres;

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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class PostgresCdcCapabilityProbeTest {
    private static final CdcStartPosition LATEST = new CdcStartPosition(CdcStartPositionKind.LATEST, null, null);

    @Test
    void registrationIsOptInForDerivedConnectors() {
        ConnectorFunctions functions = new ConnectorFunctions();
        new PostgresConnector() { }.registerCapabilities(functions, TapCodecsRegistry.create());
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
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, new CdcStartPosition(CdcStartPositionKind.EARLIEST, null, null));
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, new CdcStartPosition(CdcStartPositionKind.TIMESTAMP, 0L, null));
            config.put("logPluginName", "walminer");
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, LATEST);
            config.put("logPluginName", "pgoutput");
            config.put("useSSL", true);
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, LATEST);
            listener.setSoTimeout(100);
            assertThrows(java.net.SocketTimeoutException.class, listener::accept);
        }
    }

    @Test
    void stalledHandshakeReturnsUnknownWithinTheHostBudget() throws Throwable {
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            DataMap config = endpoint(listener.getLocalPort());
            assertUnknown(config, CdcEventCapabilitiesRequest.STREAM_READ, LATEST);
            listener.setSoTimeout(500);
            try (java.net.Socket peer = listener.accept()) {
                peer.setSoTimeout(500);
                while (peer.getInputStream().read() != -1) {
                    // Drain the startup packet until the driver closes its end.
                }
            }
        }
    }

    private static DataMap endpoint(int port) {
        return DataMap.create().kv("host", "127.0.0.1").kv("port", port).kv("schema", "public")
                .kv("customSlotName", "probe").kv("database", "probe").kv("user", "probe");
    }

    private static void assertUnknown(DataMap config, String variant, CdcStartPosition position) throws Throwable {
        TapConnectorContext context = new TapConnectorContext(new TapNodeSpecification(), config, DataMap.create(), new TapLog());
        ConnectorFunctions functions = new ConnectorFunctions();
        new PostgresConnector().registerCapabilities(functions, TapCodecsRegistry.create());
        CdcEventCapabilitiesRequest request = new CdcEventCapabilitiesRequest(List.of("Mixed.Name"), variant, position, Map.of());
        Map<String, CdcEventCapability> events =
                assertTimeout(Duration.ofMillis(1800), () -> functions.getCdcEventCapabilitiesFunction().probe(context, request)).getDefaultCapabilities();
        assertEquals(Set.of("UPDATE", "DELETE"), events.keySet());
        events.values().forEach(event -> {
            assertEquals(CdcEventEmission.UNKNOWN, event.getEmission());
            assertEquals(CdcBeforeImage.UNKNOWN, event.getBefore());
        });
    }
}
