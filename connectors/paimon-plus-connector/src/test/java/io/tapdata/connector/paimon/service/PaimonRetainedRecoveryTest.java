package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.entity.logger.Log;
import org.apache.paimon.fs.Path;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PaimonRetainedRecoveryTest {
    @Test void recoveryMustKeepOwnerUntilCleanupSucceedsAndNeverReopenBusinessGate() throws Exception {
        PaimonService service = service(), contender = service();
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.location()).thenReturn(new Path("file:///tmp/recovery-" + UUID.randomUUID()));
        register(service, table);
        PaimonStopController controller = field(service, "stopController");
        PaimonStopResources resources = field(service, "stopResources");
        PaimonStopResources.Scope scope = resources.scope("failed constructor", controller);
        scope.reserve("native resource").bind(new Object());
        AtomicInteger firstClose = new AtomicInteger(), failingClose = new AtomicInteger();
        PaimonCleanupPlan plan = new PaimonCleanupPlan()
                .add(() -> firstClose.incrementAndGet())
                .add(() -> { if (failingClose.incrementAndGet() == 1) { throw new IOException("close failed"); } })
                .add(scope::completed);
        scope.recovery(plan::run);
        IOException diskFull = new IOException("No space left on device");
        controller.retain(diskFull, service);
        service.recoverRetainedResources();
        assertSame(service, PaimonStopResources.retainedRoot(controller));
        assertThrows(java.lang.reflect.InvocationTargetException.class, () -> register(contender, table));
        service.recoverRetainedResources();
        assertNull(PaimonStopResources.retainedRoot(controller));
        assertTrue(resources.isEmpty());
        assertEquals(1, firstClose.get());
        assertEquals(2, failingClose.get());
        assertSame(diskFull, controller.failure());
        assertTrue(controller.terminal().retained, "original STOP result must remain immutable");
        assertThrows(PaimonStopController.FrozenException.class, () -> controller.run("write", () -> fail()));
        register(contender, table);
        contender.close();
    }

    @Test void activeActionAndLateWorkerMustBlockRecovery() throws Exception {
        PaimonStopController controller = new PaimonStopController("inflight", 30, 20, 5);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        Thread worker = new Thread(() -> {
            try { controller.run("native call", () -> { entered.countDown(); release.await(); }); }
            catch (Exception failure) { throw new AssertionError(failure); }
        });
        worker.start();
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        controller.retain(new IOException("timeout"), new Object());
        try { assertFalse(controller.beginRecovery()); }
        finally { release.countDown(); worker.join(5000); }
        controller.worker = Thread.currentThread();
        assertFalse(controller.beginRecovery());
        controller.worker = worker;
        assertTrue(controller.beginRecovery());
        AtomicInteger rejected = new AtomicInteger();
        Thread other = new Thread(() -> {
            try { controller.checkAction("write"); } catch (PaimonStopController.FrozenException expected) { rejected.incrementAndGet(); }
        });
        other.start(); other.join(5000);
        assertEquals(1, rejected.get());
        controller.endRecovery(true);
    }

    @Test void unknownAllocationMustRemainFenced() throws Exception {
        PaimonService service = service();
        PaimonStopController controller = field(service, "stopController");
        PaimonStopResources resources = field(service, "stopResources");
        PaimonStopResources.Scope scope = resources.scope("unfinished", controller);
        scope.reserve("native resource").bind(new Object());
        controller.retain(new IOException("construction failed"), service);
        service.recoverRetainedResources();
        assertSame(service, PaimonStopResources.retainedRoot(controller));
        // The test owns this synthetic handle and can provide its close proof.
        scope.recovery(scope::completed);
        service.recoverRetainedResources();
        assertNull(PaimonStopResources.retainedRoot(controller));
    }

    @Test void retainedServiceMustBeReclaimedAutomaticallyWithoutAnotherCloseCall() throws Exception {
        PaimonService service = service();
        PaimonStopController controller = field(service, "stopController");
        PaimonStopResources resources = field(service, "stopResources");
        PaimonStopResources.Scope scope = resources.scope("automatic", controller);
        scope.reserve("handle").bind(new Object());
        CountDownLatch closed = new CountDownLatch(1);
        java.util.concurrent.atomic.AtomicReference<ClassLoader> cleanupLoader = new java.util.concurrent.atomic.AtomicReference<>();
        scope.recovery(() -> {
            cleanupLoader.set(Thread.currentThread().getContextClassLoader());
            scope.completed(); closed.countDown();
        });
        controller.retain(new IOException("disk full"), service);
        assertTrue(closed.await(15, TimeUnit.SECONDS), "background reclaimer did not run");
        assertSame(service.getClass().getClassLoader(), cleanupLoader.get());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (PaimonStopResources.retainedRoot(controller) != null && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertNull(PaimonStopResources.retainedRoot(controller));
    }

    @Test void cleanupRetryGetsItsOwnBudgetButCannotPrepareOrCommit() throws Exception {
        java.util.concurrent.atomic.AtomicLong nanos = new java.util.concurrent.atomic.AtomicLong();
        PaimonStopController controller = new PaimonStopController("retry-budget", 10, 5, 2, nanos::get);
        controller.start(); nanos.set(TimeUnit.SECONDS.toNanos(10));
        controller.retain(controller.timeoutFailure(), new Object());
        assertTrue(controller.beginRecovery());
        controller.checkAction("close resource");
        assertThrows(PaimonStopController.FrozenException.class, () -> controller.beginFinal("t", 0, null));
        assertThrows(PaimonStopController.FrozenException.class, () -> controller.admitFinalCommit(null));
        nanos.addAndGet(TimeUnit.SECONDS.toNanos(2));
        assertThrows(PaimonStopController.FrozenException.class, () -> controller.checkAction("next close"));
        controller.endRecovery(false);
        assertTrue(controller.beginRecovery());
        controller.checkAction("retry close");
        controller.endRecovery(true);
        assertThrows(PaimonStopController.FrozenException.class, () -> controller.checkAction("write"));
    }

    static PaimonService service() { return new PaimonService(new PaimonConfig(), mock(Log.class), System::currentTimeMillis, () -> {}); }
    static void register(PaimonService service, FileStoreTable table) throws Exception {
        Method method = PaimonService.class.getDeclaredMethod("registerPhysicalTableOwner", String.class, FileStoreTable.class);
        method.setAccessible(true); method.invoke(service, "default.t", table);
    }
    @SuppressWarnings("unchecked") static <T> T field(Object owner, String name) throws Exception {
        Field field = owner.getClass().getDeclaredField(name); field.setAccessible(true); return (T) field.get(owner);
    }
}
