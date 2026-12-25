package io.tapdata.connector.paimon;

import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.service.PaimonService;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonConnectorStopTest {

    @Test
    void closeFailureMustBePropagatedAndServiceReferenceCleared() throws Exception {
        PaimonConnector connector = new PaimonConnector();
        PaimonService service = mock(PaimonService.class);
        IOException failure = new IOException("flush failed");
        doThrow(failure).when(service).close();
        setService(connector, service);

        TapConnectionContext context = mock(TapConnectionContext.class);
        when(context.getLog()).thenReturn(mock(Log.class));

        Throwable thrown = assertThrows(Throwable.class, () -> connector.onStop(context));

        assertEquals(failure, thrown);
        assertNull(getService(connector));
    }

    @Test
    void concurrentStopDuringInitMustCloseServiceAndNeverPublish() throws Throwable {
        CountDownLatch initEntered = new CountDownLatch(1);
        CountDownLatch releaseInit = new CountDownLatch(1);
        AtomicInteger closeCalls = new AtomicInteger();
        PaimonService mockService = mock(PaimonService.class);
        doAnswer(invocation -> {
            initEntered.countDown();
            assertTrue(releaseInit.await(5, TimeUnit.SECONDS));
            return null;
        }).when(mockService).init();
        doAnswer(invocation -> {
            closeCalls.incrementAndGet();
            return null;
        }).when(mockService).close();

        PaimonConnector connector = new PaimonConnector() {
            @Override
            PaimonService createService(PaimonConfig loadedConfig, Log log) {
                return mockService;
            }
        };

        TapConnectionContext context = validContext();
        AtomicReference<Throwable> startFailure = new AtomicReference<>();
        Thread starter = new Thread(() -> {
            try {
                connector.init(context);
            } catch (Throwable t) {
                startFailure.set(t);
            }
        }, "connector-init-race");
        starter.setDaemon(true);
        starter.start();

        try {
            assertTrue(initEntered.await(5, TimeUnit.SECONDS), "init must enter service.init()");
            // Invoke ConnectorBase.stop() concurrently while service.init() is still running.
            connector.stop(context);
            releaseInit.countDown();
            starter.join(5000);
            assertTrue(!starter.isAlive(), "starter thread must finish promptly");
            assertTrue(startFailure.get() instanceof IllegalStateException,
                    "Required #5: onStart must abort instead of publishing after concurrent stop");
            assertNull(getService(connector),
                    "Required #5: paimonService must remain null after stop wins publication");
            assertTrue(closeCalls.get() >= 1,
                    "Required #5: service.close() must be invoked when stop races init()");
        } finally {
            releaseInit.countDown();
            starter.join(5000);
        }
    }

    @Test
    void stopArrivingBeforeOnStartEntersMustPreventServicePublication() throws Throwable {
        AtomicInteger createdCount = new AtomicInteger();
        PaimonConnector connector = new PaimonConnector() {
            @Override
            PaimonService createService(PaimonConfig loadedConfig, Log log) {
                createdCount.incrementAndGet();
                return mock(PaimonService.class);
            }
        };
        TapConnectionContext context = validContext();

        // Simulate OS preemption between ConnectorBase.init() flipping isAlive=true and onStart() entering.
        connector.onStop(context);

        assertThrows(IllegalStateException.class, () -> connector.onStart(context));
        assertNull(getService(connector));
        assertEquals(0, createdCount.get(), "preempted onStart must abort before creating PaimonService");
    }

    @Test
    void overlappingInitStopSequencesMustNeverPublishStoppedServices() throws Throwable {
        CountDownLatch init1Entered = new CountDownLatch(1);
        CountDownLatch releaseInit1 = new CountDownLatch(1);
        CountDownLatch init2Entered = new CountDownLatch(1);
        CountDownLatch releaseInit2 = new CountDownLatch(1);
        AtomicInteger close1Count = new AtomicInteger();
        AtomicInteger close2Count = new AtomicInteger();

        PaimonService service1 = mock(PaimonService.class);
        PaimonService service2 = mock(PaimonService.class);
        doAnswer(inv -> {
            init1Entered.countDown();
            assertTrue(releaseInit1.await(5, TimeUnit.SECONDS));
            return null;
        }).when(service1).init();
        doAnswer(inv -> {
            close1Count.incrementAndGet();
            return null;
        }).when(service1).close();
        doAnswer(inv -> {
            init2Entered.countDown();
            assertTrue(releaseInit2.await(5, TimeUnit.SECONDS));
            return null;
        }).when(service2).init();
        doAnswer(inv -> {
            close2Count.incrementAndGet();
            return null;
        }).when(service2).close();

        AtomicInteger createSeq = new AtomicInteger();
        PaimonConnector connector = new PaimonConnector() {
            @Override
            PaimonService createService(PaimonConfig loadedConfig, Log log) {
                return createSeq.incrementAndGet() == 1 ? service1 : service2;
            }
        };

        TapConnectionContext context = validContext();
        AtomicReference<Throwable> start1Err = new AtomicReference<>();
        AtomicReference<Throwable> start2Err = new AtomicReference<>();
        Thread starter1 = new Thread(() -> {
            try { connector.init(context); } catch (Throwable t) { start1Err.set(t); }
        }, "overlap-init-1");
        Thread starter2 = new Thread(() -> {
            try { connector.init(context); } catch (Throwable t) { start2Err.set(t); }
        }, "overlap-init-2");
        starter1.setDaemon(true);
        starter2.setDaemon(true);

        try {
            // 1. Start attempt #1 and pause inside service1.init()
            starter1.start();
            assertTrue(init1Entered.await(5, TimeUnit.SECONDS));

            // 2. STOP #1 while init #1 is still blocked
            connector.stop(context);

            // 3. Start attempt #2 while init #1 is STILL unwinding
            starter2.start();
            assertTrue(init2Entered.await(5, TimeUnit.SECONDS));

            // 4. Release init #1: MUST NOT publish service1 even though init #2 is active!
            releaseInit1.countDown();
            starter1.join(5000);
            assertTrue(start1Err.get() instanceof IllegalStateException,
                    "Required #1 (Round 3): stopped init #1 must abort even when init #2 overlaps");
            assertNull(getService(connector), "stopped service1 must never be published");

            // 5. STOP #2 while init #2 is blocked, then release init #2
            connector.stop(context);
            releaseInit2.countDown();
            starter2.join(5000);
            assertTrue(start2Err.get() instanceof IllegalStateException,
                    "Required #1 (Round 3): stopped init #2 must abort after STOP #2");
            assertNull(getService(connector), "stopped service2 must never be published");
            assertTrue(!connector.isAlive());
            assertTrue(close1Count.get() >= 1, "service1.close() must be invoked");
            assertTrue(close2Count.get() >= 1, "service2.close() must be invoked");
        } finally {
            releaseInit1.countDown();
            releaseInit2.countDown();
            starter1.join(5000);
            starter2.join(5000);
        }
    }

    private static TapConnectionContext validContext() {
        TapConnectionContext context = mock(TapConnectionContext.class);
        DataMap connConfig = new DataMap();
        connConfig.put("storageType", "local");
        connConfig.put("warehouse", "/tmp/paimon-connector-stop-test");
        connConfig.put("database", "default");
        when(context.getConnectionConfig()).thenReturn(connConfig);
        when(context.getLog()).thenReturn(mock(Log.class));
        return context;
    }

    private static void setService(PaimonConnector connector, PaimonService service)
            throws Exception {
        Field field = PaimonConnector.class.getDeclaredField("paimonService");
        field.setAccessible(true);
        field.set(connector, service);
    }

    private static PaimonService getService(PaimonConnector connector) throws Exception {
        Field field = PaimonConnector.class.getDeclaredField("paimonService");
        field.setAccessible(true);
        return (PaimonService) field.get(connector);
    }
}
