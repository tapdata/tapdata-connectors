package io.tapdata.connector.paimon.util;

import io.tapdata.connector.paimon.service.PaimonCleanupPlan;
import io.tapdata.connector.paimon.service.PaimonStopController;
import io.tapdata.connector.paimon.service.PaimonStopResources;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PaimonSpillRegistrationRecoveryTest {
    @TempDir Path temp;

    @Test void missingSpillRootMustRetainLeaseUntilManagerCloseSucceeds() throws Exception {
        verifyRecovery(false);
    }

    @Test void stopDuringRegistrationMustStillCloseManagerAndRetireLease() throws Exception {
        verifyRecovery(true);
    }

    private void verifyRecovery(boolean stopBeforeRegistration) throws Exception {
        PaimonStopController controller = new PaimonStopController("registration", 30, 20, 5);
        PaimonStopResources resources = new PaimonStopResources();
        PaimonStopResources.Scope scope = resources.scope("construction", controller);
        PaimonSpillLease lease = scope.create("lease",
                () -> PaimonSpillLease.provision(Collections.singletonList(temp.toString()), "db.table"));
        PaimonSpillLease.Root root = lease.roots().get(0);
        IOManagerImpl manager = scope.create("manager", () -> mock(IOManagerImpl.class));
        when(manager.getSpillingDirectories()).thenReturn(new File[0]);
        doThrow(new IOException("transient close failure")).doNothing().when(manager).close();
        if (stopBeforeRegistration) { scope.retain(new IOException("stop")); }
        Method register = PaimonSpillDirCleaner.class.getDeclaredMethod("registerCreatedIOManager",
                IOManager.class, PaimonSpillLease.class, PaimonStopResources.Scope.class);
        register.setAccessible(true);
        assertThrows(InvocationTargetException.class, () -> register.invoke(null, manager, lease, scope));
        // Both caller cleanup plans start with these prerequisites, even though they received no manager.
        PaimonCleanupPlan rollback = new PaimonCleanupPlan()
                .add(scope::recoverPrerequisites).add(scope::completed);
        scope.recovery(rollback::run);
        assertThrows(PaimonStopController.FrozenException.class, rollback::run);
        verify(manager, never()).close();
        assertFalse(resources.isEmpty());
        assertLeaseHeld(root);

        Method begin = PaimonStopController.class.getDeclaredMethod("beginRecovery");
        Method end = PaimonStopController.class.getDeclaredMethod("endRecovery", boolean.class);
        begin.setAccessible(true);
        end.setAccessible(true);
        assertEquals(true, begin.invoke(controller));
        try {
            assertThrows(IOException.class, () -> resources.recoverExcept(null));
            assertFalse(resources.isEmpty(), "failed close must not publish completion");
            assertLeaseHeld(root);
            resources.recoverExcept(null);
            assertTrue(resources.isEmpty());
            assertFalse(Files.exists(root.lease));
            java.lang.reflect.Field lock = PaimonSpillLease.Root.class.getDeclaredField("lock");
            java.lang.reflect.Field channel = PaimonSpillLease.Root.class.getDeclaredField("channel");
            lock.setAccessible(true);
            channel.setAccessible(true);
            assertFalse(((FileLock) lock.get(root)).isValid());
            assertFalse(((FileChannel) channel.get(root)).isOpen());
            resources.recoverExcept(null);
            verify(manager, times(2)).close();
        } finally {
            end.invoke(controller, true);
            root.retire();
        }
    }

    private static void assertLeaseHeld(PaimonSpillLease.Root root) throws Exception {
        assertTrue(Files.exists(root.lockFile));
        java.lang.reflect.Field lock = PaimonSpillLease.Root.class.getDeclaredField("lock");
        lock.setAccessible(true);
        assertTrue(((FileLock) lock.get(root)).isValid());
    }
}
