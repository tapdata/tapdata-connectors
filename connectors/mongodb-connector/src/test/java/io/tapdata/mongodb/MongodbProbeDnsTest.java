package io.tapdata.mongodb;

import com.mongodb.MongoConfigurationException;
import com.mongodb.spi.dns.DnsClient;
import com.mongodb.spi.dns.DnsClientProvider;
import com.mongodb.spi.dns.DnsException;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.*;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class MongodbProbeDnsTest {
    @TempDir
    Path root;

    @Test
    void boundsTxtLookupBeforeClientCreationAndReleasesSrvMonitor() throws Exception {
        Path service = root.resolve("META-INF/services/" + DnsClientProvider.class.getName());
        Files.createDirectories(service.getParent());
        Files.write(service, Collections.singletonList(Provider.class.getName()));
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try (URLClassLoader loader = new URLClassLoader(new URL[]{root.toUri().toURL()}, original)) {
            Thread.currentThread().setContextClassLoader(loader);
            checkTimeout("txt");
            checkTimeout("srv");
            assertThrows(MongoConfigurationException.class, () -> probe("invalid"));
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    private static void checkTimeout(String mode) throws Exception {
        Provider.finished = new CountDownLatch(1);
        Provider.lookups.set(0);
        long begin = System.nanoTime();
        CdcEventCapabilitiesResult result = probe(mode);
        assertTrue(System.nanoTime() - begin < TimeUnit.MILLISECONDS.toNanos(1800));
        assertTrue(Provider.finished.await(1, TimeUnit.SECONDS));
        assertEquals(1, Provider.lookups.get());
        for (String event : Arrays.asList("UPDATE", "DELETE")) {
            CdcEventCapability value = result.getDefaultCapabilities().get(event);
            assertEquals(CdcEventEmission.UNKNOWN, value.getEmission());
            assertEquals(CdcBeforeImage.UNKNOWN, value.getBefore());
        }
    }

    private static CdcEventCapabilitiesResult probe(String host) {
        DataMap connection = DataMap.create();
        connection.put("uri", "mongodb+srv://" + host + ".example.invalid/db");
        TapConnectorContext cold = new TapConnectorContext(new TapNodeSpecification(), connection, DataMap.create(), new TapLog());
        return MongodbCdcCapabilityProbe.probe(cold, new CdcEventCapabilitiesRequest(
                Collections.singletonList("a"), CdcEventCapabilitiesRequest.STREAM_READ,
                new CdcStartPosition(CdcStartPositionKind.LATEST, null, null), Collections.emptyMap()));
    }

    public static final class Provider implements DnsClientProvider {
        static CountDownLatch finished;
        static final AtomicInteger lookups = new AtomicInteger();

        @Override
        public DnsClient create() {
            return (host, type) -> {
                if ("TXT".equals(type)) {
                    lookups.incrementAndGet();
                    if (host.startsWith("invalid.")) {
                        return Arrays.asList("replicaSet=a", "replicaSet=b");
                    }
                    if (host.startsWith("srv.")) {
                        return Collections.emptyList();
                    }
                }
                try {
                    TimeUnit.MILLISECONDS.sleep(2200);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    finished.countDown();
                }
                throw new DnsException("Simulated DNS timeout", null);
            };
        }
    }
}
