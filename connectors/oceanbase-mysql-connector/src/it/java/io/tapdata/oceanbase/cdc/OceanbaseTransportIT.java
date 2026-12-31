package io.tapdata.oceanbase.cdc;

import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.tapdata.data.ob.ControlResponse;
import io.tapdata.data.ob.ObReadLogServerGrpc;
import io.tapdata.data.ob.StopReadLogRequest;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import io.tapdata.oceanbase.runtime.OceanbaseCdcRuntime;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static org.junit.jupiter.api.Assertions.*;

class OceanbaseTransportIT {
    @Test
    void failedStopReachesServerOnlyOnceAndClosesChannel() throws Throwable {
        List<String> requests = new CopyOnWriteArrayList<>();
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new ObReadLogServerGrpc.ObReadLogServerImplBase() {
                    @Override
                    public void stopReadLog(StopReadLogRequest request, StreamObserver<ControlResponse> response) {
                        requests.add(request.getTaskId());
                        response.onError(Status.UNAVAILABLE.asRuntimeException());
                    }
                }).build().start();
        try {
            OceanbaseConfig config = new OceanbaseConfig();
            config.setRawLogServerHost("127.0.0.1");
            config.setRawLogServerPort(server.getPort());
            OceanbaseReaderV2 reader = new OceanbaseReaderV2(config, "grpc-stop");
            reader.initSource();
            io.grpc.ManagedChannel channel = (io.grpc.ManagedChannel)
                    org.springframework.test.util.ReflectionTestUtils.getField(reader, "readChannel");
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class, reader::stop)
                    .getStatus().getCode());
            assertTrue(channel.awaitTermination(10, TimeUnit.SECONDS));
            reader.stop();
            reader.start(() -> true);
            assertEquals(List.of("grpc-stop"), requests);
        } finally {
            server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void helperAndRuntimeMatchBothLinuxArchitectures() throws Exception {
        String host = System.getProperty("os.arch");
        String selected = host.equals("amd64") || host.equals("x86_64") ? "x86_64" : "aarch64";
        String root = "/native/obcdc/" + OceanbaseCdcRuntime.VERSION + "/linux-";
        assertEquals(root + selected + "/obcdc-helper", OceanbaseCdcRuntime.resourcePath("obcdc-helper"));
        assertEquals(root + selected + "/runtime.zip", OceanbaseCdcRuntime.RESOURCE);
        for (String arch : List.of("x86_64", "aarch64")) {
            String path = root + arch + "/";
            int machine = arch.equals("x86_64") ? 62 : 183;
            try (InputStream helper = getClass().getResourceAsStream(path + "obcdc-helper")) {
                assertElf(helper, machine);
            }
            try (ZipInputStream zip = new ZipInputStream(getClass().getResourceAsStream(path + "runtime.zip"))) {
                ZipEntry entry;
                while ((entry = zip.getNextEntry()) != null && !entry.getName().startsWith("lib64/libobcdc.so.")) {
                    zip.closeEntry();
                }
                assertNotNull(entry, path);
                assertElf(zip, machine);
            }
        }
    }

    private void assertElf(InputStream stream, int machine) throws Exception {
        assertNotNull(stream);
        byte[] header = stream.readNBytes(20);
        assertEquals(20, header.length);
        assertArrayEquals(new byte[]{127, 'E', 'L', 'F', 2, 1}, java.util.Arrays.copyOf(header, 6));
        assertEquals(machine, (header[18] & 255) | (header[19] << 8));
    }
}
