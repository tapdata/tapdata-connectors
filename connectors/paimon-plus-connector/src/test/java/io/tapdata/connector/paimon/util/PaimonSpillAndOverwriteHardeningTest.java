package io.tapdata.connector.paimon.util;

import io.tapdata.entity.logger.Log;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.AsyncPositionOutputStream;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.utils.ThreadUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/**
 * Regression suite for Slice 1 TLA+-verified fixes:
 * F1 (staging atomic publish), F7 (ThreadUtils root ThreadGroup), F10 (shared audit rate limit),
 * F11 (bounded inspection budget), P132-AsyncOut (interrupt-safe AsyncPositionOutputStream),
 * and P132-IOMgr (GuardedIOManager post-close fence).
 */
class PaimonSpillAndOverwriteHardeningTest {

    @Test
    void asyncPositionOutputStreamCloseOnInterruptedThreadMustCloseDelegateAndExitWorker() throws Exception {
        AtomicBoolean closed = new AtomicBoolean(false);
        CountDownLatch closedLatch = new CountDownLatch(1);
        ByteArrayOutputStream sink = new ByteArrayOutputStream();
        PositionOutputStream raw = new PositionOutputStream() {
            @Override public long getPos() { return sink.size(); }
            @Override public void write(int b) { sink.write(b); }
            @Override public void write(byte[] b) { sink.write(b, 0, b.length); }
            @Override public void write(byte[] b, int off, int len) { sink.write(b, off, len); }
            @Override public void flush() { }
            @Override public void close() {
                closed.set(true);
                closedLatch.countDown();
            }
        };

        AsyncPositionOutputStream async = new AsyncPositionOutputStream(raw);
        async.write(new byte[1024]);
        Thread.currentThread().interrupt();
        try {
            RuntimeException thrown = assertThrows(RuntimeException.class, async::close);
            assertTrue(thrown.getCause() instanceof InterruptedException);
            assertTrue(Thread.interrupted(), "caller interrupt status must be restored");
            assertTrue(closedLatch.await(3, TimeUnit.SECONDS),
                    "AsyncOutputStream worker must close delegate instead of spinning forever");
            assertTrue(closed.get());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void threadUtilsMustAttachPoolThreadsToRootThreadGroup() throws Exception {
        ThreadGroup taskGroup = new ThreadGroup("transient-tapdata-task-group");
        AtomicReference<ThreadGroup> capturedGroup = new AtomicReference<>();
        AtomicReference<Thread> spawned = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        Thread taskThread = new Thread(taskGroup, () -> {
            ThreadFactory factory = ThreadUtils.newDaemonThreadFactory("paimon-test-pool");
            Thread poolThread = factory.newThread(() -> {
                capturedGroup.set(Thread.currentThread().getThreadGroup());
                started.countDown();
                try { release.await(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) { }
            });
            spawned.set(poolThread);
            poolThread.start();
        }, "task-launcher");
        taskThread.start();
        taskThread.join(3000);
        try {
            assertTrue(started.await(3, TimeUnit.SECONDS));
            assertNotNull(capturedGroup.get());
            assertNotSame(taskGroup, capturedGroup.get(), "pool thread must not join transient task ThreadGroup");
            assertNull(capturedGroup.get().getParent(), "pool thread must reside in root ThreadGroup");
            // Because poolThread is outside taskGroup, taskGroup can be destroyed immediately!
            assertDoesNotThrow(taskGroup::destroy);
        } finally {
            release.countDown();
            if (spawned.get() != null) {
                spawned.get().join(3000);
            }
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void guardedIoManagerMustRejectCreateChannelAfterClose(@TempDir Path root) throws Exception {
        PaimonSpillDirCleaner.IOManagerBuildResult built =
                PaimonSpillDirCleaner.resolveAndCreateIOManager(root.toString(), "default.guarded");
        IOManager manager = built.ioManager();
        try {
            assertNotNull(manager.createChannel());
            manager.close();
            assertThrows(IllegalStateException.class, manager::createChannel,
                    "P132-IOMgr: post-close createChannel must be fenced instead of resurrecting paimon-io-* dir");
            assertThrows(IllegalStateException.class, () -> manager.createChannel("prefix"));
            assertDoesNotThrow(manager::close, "repeat close must remain idempotent");
        } finally {
            PaimonSpillDirCleaner.releaseAfterClose(built.spillDirs(), true);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void provisionStagesUnderHiddenDirectoryBeforeAtomicPublish(@TempDir Path root) throws Exception {
        String jvmId = PaimonJvmIdentity.derive(9991L, 1700000000001L);
        AtomicBoolean stagingInvisibleToLeasePattern = new AtomicBoolean(false);
        PaimonSpillLease.ProvisionHook observer = new PaimonSpillLease.ProvisionHook() {
            @Override
            public void afterLeaseDirectory(Path dir) {
                String name = dir.getFileName().toString();
                stagingInvisibleToLeasePattern.set(
                        name.startsWith(PaimonSpillLease.STAGING_PREFIX)
                                && !PaimonSpillLease.LEASE_NAME.matcher(name).matches());
            }
        };
        PaimonSpillLease lease = PaimonSpillLease.provision(
                Collections.singletonList(root.toString()), "default.atomic",
                () -> jvmId, PaimonSpillAudit.defaultAudit(), observer);
        try {
            assertTrue(stagingInvisibleToLeasePattern.get(),
                    "F1: unlocked staging dir must never match LEASE_NAME");
            PaimonSpillLease.Root owned = lease.roots().get(0);
            assertTrue(PaimonSpillLease.LEASE_NAME.matcher(owned.lease.getFileName().toString()).matches());
            assertTrue(Files.isRegularFile(owned.lockFile));
            assertTrue(Files.isDirectory(owned.io));
        } finally {
            assertNull(lease.roots().get(0).retire());
        }
    }

    @Test
    void spillAuditWithTaskLogSharesRateLimitAcrossStartups() {
        AtomicInteger emissions = new AtomicInteger();
        PaimonSpillAudit.Sink sink = (event, fields, failure) -> emissions.incrementAndGet();
        String uniqueKey = "rate-limit-test-" + UUID.randomUUID();

        PaimonSpillAudit first = PaimonSpillAudit.withTaskLog(mock(Log.class), sink);
        PaimonSpillAudit second = PaimonSpillAudit.withTaskLog(mock(Log.class), sink);

        assertTrue(first.recordRateLimited(PaimonSpillAudit.Event.ADMISSION_DENIED, uniqueKey,
                PaimonSpillAudit.details("root", "/test")));
        assertFalse(second.recordRateLimited(PaimonSpillAudit.Event.ADMISSION_DENIED, uniqueKey,
                PaimonSpillAudit.details("root", "/test")),
                "F10: second startup withTaskLog must honor shared 10-min rate limit");
        assertEquals(1, emissions.get());
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void reclaimerBoundsInspectionsOnNonReclaimableLeases(@TempDir Path root) throws Exception {
        String self = PaimonJvmIdentity.derive(1001L, 1700000000000L);
        String foreign = PaimonJvmIdentity.derive(2002L, 1700000000000L);
        Path ns = Files.createDirectories(root.resolve(PaimonSpillLease.SUBROOT).resolve(foreign));
        // Create 12 lockless non-empty leases (cannot be reclaimed, would bypass reclaimed-only budget)
        for (int i = 0; i < 12; i++) {
            String name = PaimonSpillLease.tag("t" + i) + "-" + UUID.randomUUID();
            Files.createDirectories(ns.resolve(name).resolve("io"));
        }
        List<PaimonSpillAudit.Event> events = new CopyOnWriteArrayList<>();
        PaimonSpillAudit audit = new PaimonSpillAudit(
                (event, fields, failure) -> events.add(event), System::nanoTime, k -> null);
        // budget = 2 -> maxInspections = 8 (< 12)
        PaimonSpillReclaimer reclaimer = new PaimonSpillReclaimer(
                () -> self, p -> "apfs", PaimonSpillReclaimer.DEFAULT_OPENER,
                PaimonSpillFiles.FILES_DELETE, audit, 2);

        PaimonSpillReclaimer.Result result = reclaimer.reclaim(Collections.singletonList(root.toString()));

        assertTrue(result.budgetExhausted, "F11: non-reclaimable leases must be bounded by inspection budget");
        assertEquals(8, result.inspected);
        assertTrue(events.contains(PaimonSpillAudit.Event.RECLAIM_BUDGET_EXHAUSTED));
    }

    @Test
    void asyncPositionOutputStreamCloseMustWaitForSlowDelegateCloseBeforeReturning() throws Exception {
        CountDownLatch closeEntered = new CountDownLatch(1);
        CountDownLatch releaseDelegateClose = new CountDownLatch(1);
        AtomicBoolean delegateCloseCompleted = new AtomicBoolean(false);
        ByteArrayOutputStream sink = new ByteArrayOutputStream();
        PositionOutputStream raw = new PositionOutputStream() {
            @Override public long getPos() { return sink.size(); }
            @Override public void write(int b) { sink.write(b); }
            @Override public void write(byte[] b) { sink.write(b, 0, b.length); }
            @Override public void write(byte[] b, int off, int len) { sink.write(b, off, len); }
            @Override public void flush() { }
            @Override public void close() {
                closeEntered.countDown();
                try {
                    releaseDelegateClose.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    // Simulate slow non-interruptible close (e.g., S3 abort/close)
                    try { releaseDelegateClose.await(5, TimeUnit.SECONDS); } catch (InterruptedException ignored2) { }
                }
                delegateCloseCompleted.set(true);
            }
        };

        AsyncPositionOutputStream async = new AsyncPositionOutputStream(raw);
        async.write(new byte[512]);
        CountDownLatch closeReturned = new CountDownLatch(1);
        AtomicReference<Throwable> closeError = new AtomicReference<>();
        Thread closer = new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                async.close();
            } catch (Throwable t) {
                closeError.set(t);
            } finally {
                closeReturned.countDown();
            }
        }, "async-close-latched-delegate");
        closer.setDaemon(true);
        closer.start();
        try {
            assertTrue(closeEntered.await(3, TimeUnit.SECONDS), "worker must enter delegate.close()");
            assertFalse(closeReturned.await(150, TimeUnit.MILLISECONDS),
                    "Codex #1: async.close() MUST NOT return on CancellationException while delegate.close() is still running");
            assertFalse(delegateCloseCompleted.get());
            releaseDelegateClose.countDown();
            assertTrue(closeReturned.await(3, TimeUnit.SECONDS));
            assertTrue(delegateCloseCompleted.get(), "delegate.close() must have completed before async.close() returned");
            assertNotNull(closeError.get(), "interrupted close must surface interruption");
            assertTrue(closeError.get().getCause() instanceof InterruptedException);
        } finally {
            releaseDelegateClose.countDown();
            closer.join(3000);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void reclaimerRecoversCrashedForeignStagingDirectoriesBeforeAndAfterLock(@TempDir Path root) throws Exception {
        String self = PaimonJvmIdentity.derive(1001L, 1700000000000L);
        String foreign = PaimonJvmIdentity.derive(2002L, 1700000000000L);
        Path ns = Files.createDirectories(root.resolve(PaimonSpillLease.SUBROOT).resolve(foreign));

        // Crash 1: empty .staging-<uuid> before lock file created
        Path emptyStaging = Files.createDirectory(ns.resolve(PaimonSpillLease.STAGING_PREFIX + UUID.randomUUID()));
        // Crash 2: .staging-<uuid> with unlocked owner.lock + io/ data before atomic rename
        Path lockedStaging = Files.createDirectory(ns.resolve(PaimonSpillLease.STAGING_PREFIX + UUID.randomUUID()));
        Files.write(lockedStaging.resolve(PaimonSpillLease.LOCK_FILE), new byte[0]);
        Files.write(Files.createDirectories(lockedStaging.resolve(PaimonSpillLease.IO_DIR)).resolve("spill.channel"),
                new byte[] {1, 2, 3, 4});

        PaimonSpillReclaimer reclaimer = new PaimonSpillReclaimer(
                () -> self, p -> "apfs", PaimonSpillReclaimer.DEFAULT_OPENER,
                PaimonSpillFiles.FILES_DELETE,
                new PaimonSpillAudit((e, f, t) -> { }, System::nanoTime, k -> null), 64);

        PaimonSpillReclaimer.Result result = reclaimer.reclaim(Collections.singletonList(root.toString()));

        assertEquals(1, result.reclaimed.size(), "Codex #6: crashed staging with lock+io must be reclaimed");
        assertEquals(4L, result.reclaimed.get(0).bytes);
        assertFalse(Files.exists(emptyStaging), "empty crashed staging dir must be removed");
        assertFalse(Files.exists(lockedStaging), "locked crashed staging dir must be removed");
        assertFalse(Files.exists(ns), "foreign namespace must be removable after staging recovery");
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void reclaimerContinuationCursorPreventsStarvationBehindNonReclaimablePrefix(@TempDir Path root) throws Exception {
        String self = PaimonJvmIdentity.derive(1001L, 1700000000000L);
        String foreign = PaimonJvmIdentity.derive(2002L, 1700000000000L);
        Path ns = Files.createDirectories(root.resolve(PaimonSpillLease.SUBROOT).resolve(foreign));

        // Populate 10 non-reclaimable lockless non-empty leases plus 2 valid reclaimable orphans.
        for (int i = 0; i < 10; i++) {
            String name = PaimonSpillLease.tag("blocked" + i) + "-" + UUID.randomUUID();
            Files.createDirectories(ns.resolve(name).resolve("io"));
        }
        Path orphan1 = Files.createDirectories(ns.resolve(PaimonSpillLease.tag("ok1") + "-" + UUID.randomUUID()));
        Files.write(orphan1.resolve(PaimonSpillLease.LOCK_FILE), new byte[0]);
        Files.write(Files.createDirectories(orphan1.resolve("io")).resolve("a.channel"), new byte[] {9});

        Path orphan2 = Files.createDirectories(ns.resolve(PaimonSpillLease.tag("ok2") + "-" + UUID.randomUUID()));
        Files.write(orphan2.resolve(PaimonSpillLease.LOCK_FILE), new byte[0]);
        Files.write(Files.createDirectories(orphan2.resolve("io")).resolve("b.channel"), new byte[] {8});

        PaimonSpillReclaimer reclaimer = new PaimonSpillReclaimer(
                () -> self, p -> "apfs", PaimonSpillReclaimer.DEFAULT_OPENER,
                PaimonSpillFiles.FILES_DELETE,
                new PaimonSpillAudit((e, f, t) -> { }, System::nanoTime, k -> null), 2);

        // Run up to 3 bounded passes (maxInspections=8 per pass across 12 total entries):
        // continuation cursor MUST advance past the non-reclaimable entries and reclaim both orphans.
        int totalReclaimed = 0;
        for (int pass = 0; pass < 3; pass++) {
            totalReclaimed += reclaimer.reclaim(Collections.singletonList(root.toString())).reclaimed.size();
        }
        assertEquals(2, totalReclaimed, "Codex #8: continuation cursor must eventually reach orphans behind non-reclaimable prefix");
        assertFalse(Files.exists(orphan1));
        assertFalse(Files.exists(orphan2));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void provisionRootClosesOpenedChannelWhenReclaimerUnlinksBeforeReadAttributes(@TempDir Path root) throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        AtomicReference<java.nio.channels.FileChannel> racedChannel = new AtomicReference<>();
        PaimonSpillLease.ProvisionHook hook = new PaimonSpillLease.ProvisionHook() {
            @Override
            public void afterLockFileOpen(Path stagingLockFile, java.nio.channels.FileChannel channel)
                    throws IOException {
                if (attempts.incrementAndGet() == 1) {
                    racedChannel.set(channel);
                    // Simulate a foreign reclaimer unlinking owner.lock between FileChannel.open()
                    // and Files.readAttributes() before lock acquisition.
                    Files.deleteIfExists(stagingLockFile);
                }
            }
        };

        PaimonSpillLease lease = PaimonSpillLease.provision(
                Collections.singletonList(root.toString()),
                "r2-fd-leak-test",
                PaimonJvmIdentity::current,
                new PaimonSpillAudit((e, f, t) -> { }, System::nanoTime, k -> null),
                hook);
        try {
            assertEquals(2, attempts.get(), "provision must retry once after ENOENT race");
            assertNotNull(racedChannel.get());
            assertFalse(racedChannel.get().isOpen(),
                    "Required #2 (Round 2): channel opened on attempt 1 MUST be closed before retry (zero FD leak)");
        } finally {
            assertNull(lease.roots().get(0).retire());
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void reclaimerAdvancesAcrossNamespacesAtExactInspectionBudgetBoundary(@TempDir Path root) throws Exception {
        String self = PaimonJvmIdentity.derive(1001L, 1700000000000L);
        String foreignA = PaimonJvmIdentity.derive(2101L, 1700000000000L);
        String foreignB = PaimonJvmIdentity.derive(2102L, 1700000000000L);
        Path subroot = Files.createDirectories(root.resolve(PaimonSpillLease.SUBROOT));
        Path nsA = Files.createDirectory(subroot.resolve(foreignA));
        Path nsB = Files.createDirectory(subroot.resolve(foreignB));

        // Discover the actual DirectoryStream iteration order on this filesystem so nsFirst is
        // guaranteed to be visited before nsSecond (100% deterministic across APFS/ext4).
        Path nsFirst = null;
        Path nsSecond = null;
        try (java.nio.file.DirectoryStream<Path> stream = Files.newDirectoryStream(subroot)) {
            for (Path p : stream) {
                if (nsFirst == null) {
                    nsFirst = p;
                } else {
                    nsSecond = p;
                }
            }
        }
        assertNotNull(nsFirst);
        assertNotNull(nsSecond);

        // budget = 2 -> maxInspections = 8. Populate nsFirst with EXACTLY 8 permanently
        // non-reclaimable entries and nsSecond with 1 reclaimable orphan.
        for (int i = 0; i < 8; i++) {
            String name = PaimonSpillLease.tag("exact" + i) + "-" + UUID.randomUUID();
            Files.createDirectories(nsFirst.resolve(name).resolve("io"));
        }
        Path orphan = Files.createDirectories(nsSecond.resolve(PaimonSpillLease.tag("target") + "-" + UUID.randomUUID()));
        Files.write(orphan.resolve(PaimonSpillLease.LOCK_FILE), new byte[0]);
        Files.write(Files.createDirectories(orphan.resolve("io")).resolve("spill.dat"), new byte[] {7, 7});

        PaimonSpillReclaimer reclaimer = new PaimonSpillReclaimer(
                () -> self, p -> "apfs", PaimonSpillReclaimer.DEFAULT_OPENER,
                PaimonSpillFiles.FILES_DELETE,
                new PaimonSpillAudit((e, f, t) -> { }, System::nanoTime, k -> null), 2);

        // Pass 1 hits maxInspections (8) right at the boundary between nsFirst and nsSecond.
        PaimonSpillReclaimer.Result pass1 = reclaimer.reclaim(Collections.singletonList(root.toString()));
        assertTrue(pass1.budgetExhausted, "pass 1 must hit budget right before nsSecond");
        assertEquals(8, pass1.inspected);
        assertEquals(0, pass1.reclaimed.size());
        assertTrue(Files.exists(orphan), "orphan in nsSecond should not be reached yet in pass 1");

        // Pass 2 MUST resume at nsSecond via RootCursor instead of re-spending 8 inspections on nsFirst!
        PaimonSpillReclaimer.Result pass2 = reclaimer.reclaim(Collections.singletonList(root.toString()));
        assertEquals(1, pass2.reclaimed.size(),
                "Required #3 (Round 2): pass 2 must advance past nsFirst and reclaim nsSecond without starvation");
        assertEquals(1, pass2.inspected);
        assertFalse(pass2.budgetExhausted);
        assertFalse(Files.exists(orphan));
        assertFalse(Files.exists(nsSecond));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void reclaimerRotatesAcrossMultipleRootsWhenFirstRootExhaustsBudget(
            @TempDir Path root1, @TempDir Path root2) throws Exception {
        String self = PaimonJvmIdentity.derive(1001L, 1700000000000L);
        String foreign = PaimonJvmIdentity.derive(2201L, 1700000000000L);
        Path ns1 = Files.createDirectories(root1.resolve(PaimonSpillLease.SUBROOT).resolve(foreign));
        for (int i = 0; i < 8; i++) {
            String name = PaimonSpillLease.tag("blk" + i) + "-" + UUID.randomUUID();
            Files.createDirectories(ns1.resolve(name).resolve("io"));
        }
        Path ns2 = Files.createDirectories(root2.resolve(PaimonSpillLease.SUBROOT).resolve(foreign));
        Path orphan = Files.createDirectories(ns2.resolve(PaimonSpillLease.tag("r2ok") + "-" + UUID.randomUUID()));
        Files.write(orphan.resolve(PaimonSpillLease.LOCK_FILE), new byte[0]);
        Files.write(Files.createDirectories(orphan.resolve("io")).resolve("x.dat"), new byte[] {3});

        PaimonSpillReclaimer reclaimer = new PaimonSpillReclaimer(
                () -> self, p -> "apfs", PaimonSpillReclaimer.DEFAULT_OPENER,
                PaimonSpillFiles.FILES_DELETE,
                new PaimonSpillAudit((e, f, t) -> { }, System::nanoTime, k -> null), 2);

        int totalReclaimed = 0;
        for (int pass = 0; pass < 2; pass++) {
            totalReclaimed += reclaimer.reclaim(
                    java.util.Arrays.asList(root1.toString(), root2.toString())).reclaimed.size();
        }
        assertEquals(1, totalReclaimed, "Required #3 (Round 2): multi-root rotation must reach root2 without starvation");
        assertFalse(Files.exists(orphan));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void startupReclaimAtomicallyHandsOffPendingRootsAcrossConcurrentStartups(@TempDir Path base) throws Exception {
        String foreign = PaimonJvmIdentity.derive(99999999L, 1700000000000L);
        int rootCount = 8;
        List<Path> orphans = new java.util.ArrayList<>();
        List<String> rootStrings = new java.util.ArrayList<>();
        for (int i = 0; i < rootCount; i++) {
            Path r = Files.createDirectory(base.resolve("r" + i));
            Path ns = Files.createDirectories(r.resolve(PaimonSpillLease.SUBROOT).resolve(foreign));
            Path orphan = Files.createDirectories(ns.resolve(PaimonSpillLease.tag("h" + i) + "-" + UUID.randomUUID()));
            Files.write(orphan.resolve(PaimonSpillLease.LOCK_FILE), new byte[0]);
            Path io = Files.createDirectories(orphan.resolve("io"));
            for (int f = 0; f < 10; f++) {
                Files.write(io.resolve("f" + f + ".tmp"), new byte[] {1, 2, 3});
            }
            orphans.add(orphan);
            rootStrings.add(r.toString());
        }

        // Fire all 8 distinct startups simultaneously without any follow-up startup.
        CountDownLatch ready = new CountDownLatch(rootCount);
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> starters = new java.util.ArrayList<>();
        for (String rootStr : rootStrings) {
            Thread t = new Thread(() -> {
                ready.countDown();
                try {
                    go.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                PaimonSpillDirCleaner.reclaimForStartup(Collections.singletonList(rootStr), mock(Log.class));
            }, "concurrent-startup-reclaim");
            t.setDaemon(true);
            t.start();
            starters.add(t);
        }
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        go.countDown();
        for (Thread t : starters) {
            t.join(5000);
        }

        // Wait up to 5 seconds for the shared worker to finish draining every handed-off root.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            boolean allReclaimed = true;
            for (Path orphan : orphans) {
                if (Files.exists(orphan)) {
                    allReclaimed = false;
                    break;
                }
            }
            if (allReclaimed) {
                break;
            }
            Thread.sleep(20);
        }
        for (Path orphan : orphans) {
            assertFalse(Files.exists(orphan),
                    "Required #4 (Round 2): concurrent startup root handoff must never be lost: " + orphan);
        }
    }

    @Test
    void asyncPositionOutputStreamInterruptedCloseWaitsWhileDelegateBlockedInWrite() throws Exception {
        CountDownLatch writeEntered = new CountDownLatch(1);
        CountDownLatch releaseWrite = new CountDownLatch(1);
        AtomicBoolean writeFinished = new AtomicBoolean(false);
        AtomicBoolean delegateClosed = new AtomicBoolean(false);
        ByteArrayOutputStream sink = new ByteArrayOutputStream();
        PositionOutputStream raw = new PositionOutputStream() {
            @Override public long getPos() { return sink.size(); }
            @Override public void write(int b) { sink.write(b); }
            @Override public void write(byte[] b) { write(b, 0, b.length); }
            @Override public void write(byte[] b, int off, int len) {
                writeEntered.countDown();
                try {
                    releaseWrite.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    // Simulate non-interruptible I/O inside delegate.write()
                    try { releaseWrite.await(5, TimeUnit.SECONDS); } catch (InterruptedException ignored2) { }
                }
                sink.write(b, off, len);
                writeFinished.set(true);
            }
            @Override public void flush() { }
            @Override public void close() {
                delegateClosed.set(true);
            }
        };

        AsyncPositionOutputStream async = new AsyncPositionOutputStream(raw);
        // Write > 64KB BUFFER_SIZE so the first full buffer is flushed immediately to the worker.
        async.write(new byte[AsyncPositionOutputStream.BUFFER_SIZE + 16]);
        assertTrue(writeEntered.await(3, TimeUnit.SECONDS), "worker must enter delegate.write()");

        CountDownLatch closeReturned = new CountDownLatch(1);
        AtomicReference<Throwable> closeError = new AtomicReference<>();
        Thread closer = new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                async.close();
            } catch (Throwable t) {
                closeError.set(t);
            } finally {
                closeReturned.countDown();
            }
        }, "async-close-latched-write");
        closer.setDaemon(true);
        closer.start();
        try {
            assertFalse(closeReturned.await(150, TimeUnit.MILLISECONDS),
                    "Optional #1: interrupted close() MUST NOT return while worker is still inside delegate.write()");
            assertFalse(writeFinished.get());
            releaseWrite.countDown();
            assertTrue(closeReturned.await(3, TimeUnit.SECONDS));
            assertTrue(writeFinished.get());
            assertTrue(delegateClosed.get(), "delegate.close() must complete before async.close() returns");
            assertNotNull(closeError.get());
            assertTrue(closeError.get().getCause() instanceof InterruptedException);
        } finally {
            releaseWrite.countDown();
            closer.join(3000);
        }
    }

    @Test
    void asyncPositionOutputStreamCloseBeforeWorkerStartsStillClosesDelegateExactlyOnce() throws Exception {
        java.util.concurrent.ExecutorService singleThread = java.util.concurrent.Executors.newSingleThreadExecutor();
        CountDownLatch blockerEntered = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);
        AtomicInteger closeCount = new AtomicInteger();
        PositionOutputStream raw = new PositionOutputStream() {
            @Override public long getPos() { return 0; }
            @Override public void write(int b) { }
            @Override public void write(byte[] b) { }
            @Override public void write(byte[] b, int off, int len) { }
            @Override public void flush() { }
            @Override public void close() { closeCount.incrementAndGet(); }
        };
        try {
            // Park the single executor thread so the AsyncPositionOutputStream worker stays queued
            // and guaranteed NOT to have entered execute() when close() aborts it.
            singleThread.submit(() -> {
                blockerEntered.countDown();
                try { releaseBlocker.await(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) { }
            });
            assertTrue(blockerEntered.await(3, TimeUnit.SECONDS));

            AsyncPositionOutputStream async = new AsyncPositionOutputStream(raw, singleThread);
            Thread.currentThread().interrupt();
            try {
                Throwable thrown = assertThrows(RuntimeException.class, async::close);
                assertTrue(thrown.getCause() instanceof InterruptedException);
            } finally {
                Thread.interrupted();
            }
            assertEquals(1, closeCount.get(),
                    "Optional #1: caller-thread close must close delegate directly when worker cancelled before entry");
            releaseBlocker.countDown();
            singleThread.shutdown();
            assertTrue(singleThread.awaitTermination(3, TimeUnit.SECONDS));
            assertEquals(1, closeCount.get(),
                    "Optional #1: late worker wakeup must NOT double-close delegate");
        } finally {
            releaseBlocker.countDown();
            singleThread.shutdownNow();
        }
    }

    @Test
    void asyncPositionOutputStreamPreservesDelegateCloseAssertionErrorAfterWriteInterruption() throws Exception {
        CountDownLatch writeEntered = new CountDownLatch(1);
        AssertionError closeHardFailure = new AssertionError("delegate close corruption");
        PositionOutputStream raw = new PositionOutputStream() {
            @Override public long getPos() { return 0; }
            @Override public void write(int b) { }
            @Override public void write(byte[] b) throws IOException { write(b, 0, b.length); }
            @Override public void write(byte[] b, int off, int len) throws IOException {
                writeEntered.countDown();
                try {
                    new CountDownLatch(1).await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new java.io.InterruptedIOException("write interrupted");
                }
            }
            @Override public void flush() { }
            @Override public void close() {
                throw closeHardFailure;
            }
        };

        AsyncPositionOutputStream async = new AsyncPositionOutputStream(raw);
        async.write(new byte[AsyncPositionOutputStream.BUFFER_SIZE + 16]);
        assertTrue(writeEntered.await(3, TimeUnit.SECONDS), "worker must enter delegate.write()");

        Thread.currentThread().interrupt();
        try {
            AssertionError thrown = assertThrows(AssertionError.class, async::close,
                    "Required #2 (Round 3): delegate.close() AssertionError must NOT be dropped after write interruption");
            assertSame(closeHardFailure, thrown);
            assertTrue(thrown.getSuppressed().length >= 1,
                    "write/close interruption context must be preserved as suppressed");
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void reclaimerFairlyRotatesRootSetEvenWhenInterleavedWithUnrelatedRootScans(@TempDir Path base) throws Exception {
        String self = PaimonJvmIdentity.derive(1001L, 1700000000000L);
        String foreign = PaimonJvmIdentity.derive(2301L, 1700000000000L);
        Path rootA = Files.createDirectory(base.resolve("A"));
        Path rootB = Files.createDirectory(base.resolve("B"));
        Path rootC = Files.createDirectory(base.resolve("C"));
        Path rootD = Files.createDirectory(base.resolve("D"));

        // rootA has exactly 8 permanently non-reclaimable entries (maxInspections = budget*4 = 8).
        Path nsA = Files.createDirectories(rootA.resolve(PaimonSpillLease.SUBROOT).resolve(foreign));
        for (int i = 0; i < 8; i++) {
            String name = PaimonSpillLease.tag("starve" + i) + "-" + UUID.randomUUID();
            Files.createDirectories(nsA.resolve(name).resolve("io"));
        }
        // rootB has 1 reclaimable orphan.
        Path nsB = Files.createDirectories(rootB.resolve(PaimonSpillLease.SUBROOT).resolve(foreign));
        Path orphanB = Files.createDirectories(nsB.resolve(PaimonSpillLease.tag("okB") + "-" + UUID.randomUUID()));
        Files.write(orphanB.resolve(PaimonSpillLease.LOCK_FILE), new byte[0]);
        Files.write(Files.createDirectories(orphanB.resolve("io")).resolve("b.dat"), new byte[] {4, 2});

        PaimonSpillReclaimer reclaimer = new PaimonSpillReclaimer(
                () -> self, p -> "apfs", PaimonSpillReclaimer.DEFAULT_OPENER,
                PaimonSpillFiles.FILES_DELETE,
                new PaimonSpillAudit((e, f, t) -> { }, System::nanoTime, k -> null), 2);

        List<String> pairAB = java.util.Arrays.asList(rootA.toString(), rootB.toString());
        List<String> pairCD = java.util.Arrays.asList(rootC.toString(), rootD.toString());

        // Pass 1 on [A, B] starts at A (index 0) and spends all 8 inspections on A.
        PaimonSpillReclaimer.Result ab1 = reclaimer.reclaim(pairAB);
        assertEquals(0, ab1.reclaimed.size());
        assertTrue(ab1.budgetExhausted);

        // Interleave an unrelated [C, D] scan: MUST NOT perturb [A, B]'s own rotation counter!
        reclaimer.reclaim(pairCD);

        // Pass 2 on [A, B] MUST start at B (index 1) and reclaim orphanB!
        PaimonSpillReclaimer.Result ab2 = reclaimer.reclaim(pairAB);
        assertEquals(1, ab2.reclaimed.size(),
                "Required #3 (Round 3): unrelated [C, D] scan must not reset [A, B] root rotation back to A");
        assertFalse(Files.exists(orphanB));
    }
}
