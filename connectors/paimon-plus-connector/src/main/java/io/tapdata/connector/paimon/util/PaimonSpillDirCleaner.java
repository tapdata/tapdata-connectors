package io.tapdata.connector.paimon.util;

import io.tapdata.connector.paimon.service.PaimonStopResources;
import io.tapdata.connector.paimon.service.PaimonCleanupPlan;
import org.apache.paimon.disk.BufferFileReader;
import org.apache.paimon.disk.BufferFileWriter;
import org.apache.paimon.disk.FileIOChannel;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/**
 * Paimon spill 目录的外观（SPEC-paimon-spill-owner-isolation §7）。
 *
 * <p>owner 侧：{@link #resolveAndCreateIOManager} 先以 {@link PaimonSpillLease} 建立进程命名空间中的租约并持有
 * OS 记录锁，再以各租约的 {@code io/} 为根创建 Paimon IOManager；{@link #releaseAfterClose} 在 IOManager 关闭
 * 成功之后退役租约。owner 索引只供本 ClassLoader 的退役使用，回收者从不读取（INV-01、INV-03）。
 */
public final class PaimonSpillDirCleaner {

    /** Prefix of spill directories created by Paimon IOManager: {@code paimon-io-<uuid>}. */
    static final String SPILL_DIR_PREFIX = "paimon-io-";


    /**
     * owner 索引：{@code paimon-io-*} 规范路径 → 所属租约根。强引用保证锁对象可达性不短于租约（INV-02）；
     * 只供本 ClassLoader 的 {@link #releaseAfterClose} 使用，不参与任何删除判定。
     */
    private static final Map<String, PaimonSpillLease.Root> OWNERS = new ConcurrentHashMap<>();

    private PaimonSpillDirCleaner() {
    }

    /**
     * Returns the sum of {@code left} and {@code right} unless it would overflow {@link Long#MAX_VALUE},
     * in which case {@code Long.MAX_VALUE} is returned. {@code right <= 0} is returned as {@code left + right}
     * (the non-overflowing direction).
     */
    public static long saturatedAdd(long left, long right) {
        if (right > 0L && left > Long.MAX_VALUE - right) {
            return Long.MAX_VALUE;
        }
        return left + right;
    }

    /**
     * Resolve and validate the complete list before any caller creates directories.
     * Blank configuration uses the JVM temporary directory, then /tmp; never the working directory.
     * Absolute local paths are a connector contract: Paimon itself accepts relative roots.
     */
    public static String resolveTmpDirs(String configuredTmpDirs) {
        String resolved = configuredTmpDirs;
        if (resolved == null || resolved.trim().isEmpty()) {
            resolved = System.getProperty("java.io.tmpdir");
            if (resolved == null || resolved.trim().isEmpty()) { resolved = "/tmp"; }
        }
        // Match Paimon 1.3.2 separators but preserve empty entries so trailing separators fail too.
        // Source: https://github.com/apache/paimon/blob/release-1.3.2/paimon-core/src/main/java/org/apache/paimon/disk/IOManagerImpl.java
        String[] roots = resolved.split(",|" + java.util.regex.Pattern.quote(File.pathSeparator), -1);
        for (int i = 0; i < roots.length; i++) {
            String root = roots[i].trim();
            try {
                if (root.isEmpty() || !java.nio.file.Paths.get(root).isAbsolute()
                        || root.chars().anyMatch(Character::isISOControl)) {
                    throw new IllegalArgumentException("Invalid temporary directory");
                }
            } catch (IllegalArgumentException invalid) {
                // Do not echo the value: an accidentally pasted configuration may contain secrets.
                throw new IllegalArgumentException("diskTmpDir entry " + (i + 1)
                        + " must be an absolute local directory, not table properties, a URI or a relative path");
            }
            roots[i] = root;
        }
        // Hadoop S3A accepts comma-separated roots; use one normalized representation for both users.
        // Source: https://hadoop.apache.org/docs/r3.3.6/hadoop-aws/tools/hadoop-aws/index.html#Buffering_upload_data_on_disk_fs.s3a.fast.upload.buffer.3Ddisk
        return String.join(",", roots);
    }

    /**
     * Splits a resolved temporary-directory list (as produced by {@link #resolveTmpDirs(String)}) into
     * individual roots. This is a thin wrapper over Paimon's {@link IOManagerImpl#splitPaths}: it
     * splits on comma / path-separator and does not trim whitespace or drop empty segments, so
     * callers that need clean roots must sanitize the entries themselves.
     */
    public static String[] splitTmpDirRoots(String resolvedTmpDirs) {
        return IOManagerImpl.splitPaths(resolvedTmpDirs);
    }

    /** 独立调用者（测试、诊断）使用的版本：以独立 scope 记账。 */
    public static IOManagerBuildResult resolveAndCreateIOManager(String configuredTmpDirs, String ownerLabel) {
        try {
            return resolveAndCreateIOManager(configuredTmpDirs, ownerLabel,
                    PaimonStopResources.Scope.standalone("spill-build"));
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    /**
     * Provision 租约（Spec §4.4），以各租约的 {@code io/} 为根创建 IOManager，物化目录并登记 owner 索引。
     * 租约在 IOManager 之前绑定进 scope，超时冻结时迟到的资源同样被强引用保留。
     */
    public static IOManagerBuildResult resolveAndCreateIOManager(String configuredTmpDirs, String ownerLabel,
            PaimonStopResources.Scope scope) throws Exception {
        String[] roots = splitTmpDirRoots(resolveTmpDirs(configuredTmpDirs));
        PaimonSpillLease lease;
        try {
            lease = scope.create("provision spill lease",
                    () -> PaimonSpillLease.provision(Arrays.asList(roots), ownerLabel));
        } catch (PaimonSpillLease.UnretiredRollbackException unretired) {
            // F8 (INV-02): Pin unretired FileLocks in scope until JVM exit; never allow GC release.
            scope.reserve("unretired spill lease").bind(unretired.retainedRoots());
            scope.retain(unretired);
            throw unretired;
        }
        IOManager[] created = new IOManager[1];
        IOManager manager;
        try {
            // IOManager 的目录是懒创建的；先绑定原始对象，再物化目录/登记 owner。
            // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/disk/IOManagerImpl.java#L60
            manager = scope.create("allocate IOManager", () -> created[0] = IOManager.create(lease.ioRoots()));
        } catch (Exception | Error failure) {
            if (created[0] == null) {
                PaimonSpillAudit.defaultAudit().record(PaimonSpillAudit.Event.IO_MANAGER_BUILD_FAILED,
                        PaimonSpillAudit.details("owner", ownerLabel, "roots",
                                Arrays.asList(lease.ioRoots()), "directoryState",
                                PaimonLocalDirectories.describeRoots(Arrays.asList(lease.ioRoots()))), failure);
                // 尚无 IOManager，也就没有任何使用者：立即退役全部根（Spec §4.4 第 4 步）。
                boolean rollbackIncomplete = false;
                for (PaimonSpillLease.Root root : lease.roots()) {
                    Throwable rollback = root.retire();
                    if (rollback != null) {
                        failure.addSuppressed(rollback);
                        rollbackIncomplete = true;
                    }
                }
                if (rollbackIncomplete) {
                    // F8 (INV-02): Unretired root must remain strongly reachable until JVM exit.
                    scope.retain(failure);
                }
            }
            throw failure;
        }
        return registerCreatedIOManager(manager, lease, scope);
    }

    private static IOManagerBuildResult registerCreatedIOManager(IOManager ioManager, PaimonSpillLease lease,
            PaimonStopResources.Scope scope) {
        try {
            scope.check("materialize spill directories");
            List<String> paths = spillDirPaths(ioManager);
            Map<String, PaimonSpillLease.Root> owned = ownedRoots(paths, lease);
            scope.run("register spill owners", () -> OWNERS.putAll(owned));
            PaimonSpillAudit.defaultAudit().record(PaimonSpillAudit.Event.IO_MANAGER_CREATED,
                    PaimonSpillAudit.details("owner", lease.ownerLabel(), "spillDirs", paths));
            return new IOManagerBuildResult(new GuardedIOManager(ioManager), paths);
        } catch (Exception | Error failure) {
            // The caller never receives this manager on failure. Keep its cleanup as a
            // prerequisite of both preflight and writer rollback, before either can publish proof.
            // Do not close inline: retain first and let the guarded recovery thread retry.
            PaimonCleanupPlan cleanup = new PaimonCleanupPlan()
                    .add(() -> scope.run("close unregistered IOManager", ioManager::close));
            for (PaimonSpillLease.Root root : lease.roots()) {
                cleanup.add(() -> {
                    Throwable retireFailure = scope.call("retire unregistered spill lease", root::retire);
                    if (retireFailure != null) {
                        throw new IllegalStateException("Spill lease retirement incomplete", retireFailure);
                    }
                    scope.check("publish unregistered spill close proof");
                    OWNERS.entrySet().removeIf(entry -> entry.getValue() == root);
                });
            }
            scope.recoveryPrerequisite(cleanup::run);
            List<java.util.Map<String, Object>> state =
                    PaimonLocalDirectories.describeRoots(Arrays.asList(lease.ioRoots()));
            failure.addSuppressed(new IOException("Paimon spill directory evidence: owner="
                    + lease.ownerLabel() + ", directoryState=" + state));
            PaimonSpillAudit.defaultAudit().record(PaimonSpillAudit.Event.SPILL_REGISTRATION_INCOMPLETE,
                    PaimonSpillAudit.details("owner", lease.ownerLabel(), "directoryState", state), failure);
            scope.retain(failure);
            if (failure instanceof Error) { throw (Error) failure; }
            throw new IllegalStateException("Paimon spill registration incomplete; lease retained", failure);
        }
    }

    /**
     * 每个租约根必须恰好对应一个位于其 {@code io/} 之下的 {@code paimon-io-*}。Paimon 1.3.2 mkdir 失败时会静默
     * 跳过该根，构造之后也不再补建（FileChannelManagerImpl#createFiles）。
     * https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/disk/FileChannelManagerImpl.java#L72
     */
    private static Map<String, PaimonSpillLease.Root> ownedRoots(List<String> paths, PaimonSpillLease lease) {
        Map<String, PaimonSpillLease.Root> owned = new LinkedHashMap<>();
        Set<PaimonSpillLease.Root> covered = Collections.newSetFromMap(new IdentityHashMap<>());
        for (String path : paths) {
            Path parent = Paths.get(path).getParent();
            PaimonSpillLease.Root match = null;
            for (PaimonSpillLease.Root root : lease.roots()) {
                if (root.io.equals(parent)) {
                    match = root;
                }
            }
            if (match == null || !covered.add(match)) {
                throw new IllegalStateException("Paimon spill directory is outside its lease: " + path);
            }
            owned.put(path, match);
        }
        if (covered.size() != lease.roots().size()) {
            throw new IllegalStateException("Paimon did not materialize every spill lease root: " + paths);
        }
        return owned;
    }

    /** {@link #resolveAndCreateIOManager} 的产物：IOManager 与已登记的 {@code paimon-io-*} 规范路径。 */
    public static final class IOManagerBuildResult {
        private final IOManager ioManager;
        private final List<String> spillDirs;

        private IOManagerBuildResult(IOManager ioManager, List<String> spillDirs) {
            this.ioManager = ioManager;
            this.spillDirs = spillDirs;
        }

        public IOManager ioManager() {
            return ioManager;
        }

        public List<String> spillDirs() {
            return spillDirs;
        }
    }

    /**
     * Delegating {@link IOManager} whose {@link IOManager#tempDirs()} reports the canonical
     * spill directories instead of the raw configured roots. Paimon 1.3.2's
     * {@code GlobalIndexAssigner} picks {@code ioManager.tempDirs()} to create its
     * {@code rocksdb-<uuid>} index directory; without this confinement that directory is a
     * sibling of the lease under the raw root — outside the owner lock's protection, never
     * deleted by the IOManager close barrier, and never reclaimed after a crash. Spill channels
     * keep flowing through the delegate's FileChannelManager (real {@code paimon-io-*}
     * directories inside the lease) unchanged.
     *
     * <p>Source: {@code paimon-core/src/main/java/org/apache/paimon/crosspartition/
     * GlobalIndexAssigner.java#open}, lines 136-142. Baseline:
     * 已与 Paimon 1.3.2 sources JAR 逐字节核对。
     * https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/crosspartition/GlobalIndexAssigner.java#L136
     */
    public static IOManager withConfinedTempDirs(IOManager delegate, List<String> spillDirs) {
        return new ConfinedTempDirsIOManager(delegate, spillDirs);
    }

    private static final class ConfinedTempDirsIOManager implements IOManager {
        private final IOManager delegate;
        private final String[] confinedDirs;

        private ConfinedTempDirsIOManager(IOManager delegate, List<String> spillDirs) {
            this.delegate = Objects.requireNonNull(delegate, "delegate");
            if (spillDirs == null || spillDirs.isEmpty()) {
                throw new IllegalArgumentException("Confined temp dirs must not be empty");
            }
            this.confinedDirs = spillDirs.toArray(new String[0]);
        }

        @Override
        public FileIOChannel.ID createChannel() {
            return delegate.createChannel();
        }

        @Override
        public FileIOChannel.ID createChannel(String prefix) {
            return delegate.createChannel(prefix);
        }

        @Override
        public String[] tempDirs() {
            return confinedDirs.clone();
        }

        @Override
        public FileIOChannel.Enumerator createChannelEnumerator() {
            return delegate.createChannelEnumerator();
        }

        @Override
        public BufferFileWriter createBufferFileWriter(FileIOChannel.ID channelID)
                throws IOException {
            return delegate.createBufferFileWriter(channelID);
        }

        @Override
        public BufferFileReader createBufferFileReader(FileIOChannel.ID channelID)
                throws IOException {
            return delegate.createBufferFileReader(channelID);
        }

        @Override
        public void close() throws Exception {
            delegate.close();
        }
    }

    /**
     * Fences Apache Paimon 1.3.2 {@link IOManagerImpl#close()} against post-close lazy directory
     * resurrection (P132-IOMgr) while preserving full {@link IOManagerImpl} subtype compatibility.
     * Upstream {@code IOManagerImpl} has no {@code closed} flag and performs unsynchronized close
     * against {@code lazyChannelManager}, so a late thread invoking {@code createChannel()} after
     * {@code close()} would lazily recreate an untracked {@code paimon-io-<uuid>} directory that
     * is never deleted.
     */
    static final class GuardedIOManager extends IOManagerImpl {
        private final IOManager delegate;
        private boolean closed;
        private boolean delegateClosed;
        private File[] cachedSpillingDirs;
        private String[] cachedSpillingDirPaths;

        GuardedIOManager(IOManager delegate) {
            super(Objects.requireNonNull(delegate, "delegate").tempDirs());
            this.delegate = delegate;
        }

        private synchronized void ensureOpen() {
            if (closed) {
                throw new IllegalStateException("Paimon IOManager is already closed");
            }
        }

        @Override
        public String[] tempDirs() {
            return delegate.tempDirs();
        }

        @Override
        public synchronized FileIOChannel.ID createChannel() {
            ensureOpen();
            return delegate.createChannel();
        }

        @Override
        public synchronized FileIOChannel.ID createChannel(String prefix) {
            ensureOpen();
            return delegate.createChannel(prefix);
        }

        @Override
        public synchronized FileIOChannel.Enumerator createChannelEnumerator() {
            ensureOpen();
            return delegate.createChannelEnumerator();
        }

        @Override
        public synchronized BufferFileWriter createBufferFileWriter(FileIOChannel.ID channelID)
                throws IOException {
            ensureOpen();
            return delegate.createBufferFileWriter(channelID);
        }

        @Override
        public synchronized BufferFileReader createBufferFileReader(FileIOChannel.ID channelID)
                throws IOException {
            ensureOpen();
            return delegate.createBufferFileReader(channelID);
        }

        @Override
        public synchronized File[] getSpillingDirectories() {
            if (closed) {
                return cachedSpillingDirs == null ? new File[0] : cachedSpillingDirs.clone();
            }
            if (delegate instanceof IOManagerImpl) {
                File[] dirs = ((IOManagerImpl) delegate).getSpillingDirectories();
                cachedSpillingDirs = dirs == null ? new File[0] : dirs.clone();
                return cachedSpillingDirs.clone();
            }
            return new File[0];
        }

        @Override
        public synchronized String[] getSpillingDirectoriesPaths() {
            if (closed) {
                return cachedSpillingDirPaths == null ? new String[0] : cachedSpillingDirPaths.clone();
            }
            if (delegate instanceof IOManagerImpl) {
                String[] paths = ((IOManagerImpl) delegate).getSpillingDirectoriesPaths();
                cachedSpillingDirPaths = paths == null ? new String[0] : paths.clone();
                return cachedSpillingDirPaths.clone();
            }
            return new String[0];
        }

        @Override
        public synchronized void close() throws Exception {
            if (delegateClosed) {
                return;
            }
            if (delegate instanceof IOManagerImpl && cachedSpillingDirs == null) {
                // Capture paths only if already materialized or empty; close() deletes them.
                cachedSpillingDirs = new File[0];
                cachedSpillingDirPaths = new String[0];
            }
            // 首次 close 即封锁新 channel；delegate 尚未取得关闭证明，后续 close（recovery 重试）
            // 必须再次调用原生 close，不能直接返回伪造成功。
            closed = true;
            delegate.close();
            delegateClosed = true;
        }
    }

    /**
     * 调用者已证明没有访问者、且 IOManager 已关闭后退役租约。退役失败保留锁直到进程退出；
     * 访问者仍可能存在时不能调用。Paimon IOManager.close 的目录删除可抛 IOException。
     * https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/disk/FileChannelManagerImpl.java#L125
     */
    public static ReleaseResult releaseAfterClose(List<String> spillDirs, boolean deleted) {
        return releaseAfterClose(spillDirs, deleted, null);
    }

    public static ReleaseResult releaseAfterClose(List<String> spillDirs, boolean deleted,
            io.tapdata.connector.paimon.service.PaimonStopController controller) {
        List<String> retained = new ArrayList<>();
        Throwable failure = null;
        if (spillDirs != null) {
            for (String path : spillDirs) {
                PaimonSpillLease.Root root = OWNERS.get(path);
                if (root == null) {
                    // 生产中的 IOManager 都经租约创建；未登记即调用方不变量被破坏，不能静默报告成功（Spec D5）。
                    PaimonSpillAudit.defaultAudit().record(PaimonSpillAudit.Event.UNREGISTERED_SPILL_DIR,
                            PaimonSpillAudit.details("dir", path));
                    retained.add(path);
                    failure = PaimonFailures.append(failure,
                            new IllegalStateException("Unregistered Paimon spill directory: " + path));
                    continue;
                }
                if (!deleted) {
                    retained.add(path);
                    continue;
                }
                Throwable retireFailure;
                boolean retiredPhysically = false;
                try {
                    retireFailure = controller == null ? root.retire()
                            : controller.call("retire spill lease " + path, root::retire);
                    if (retireFailure == null) {
                        retiredPhysically = true;
                        OWNERS.remove(path, root);
                    }
                    if (controller != null) { controller.checkAction("publish spill owner close proof"); }
                } catch (Exception | Error rejected) { retireFailure = rejected; }
                if (retireFailure != null) {
                    if (!retiredPhysically) {
                        retained.add(path);
                    }
                    failure = PaimonFailures.append(failure, retireFailure);
                    continue;
                }
            }
        }
        if (!retained.isEmpty() && failure == null) {
            PaimonSpillAudit.defaultAudit().record(PaimonSpillAudit.Event.RELEASE_INCOMPLETE,
                    PaimonSpillAudit.details("retained", retained, "reason", "missing-close-proof"));
            failure = new IOException("Paimon spill release lacks close proof: " + retained);
        }
        return new ReleaseResult(retained, failure);
    }

    public static final class ReleaseResult {
        private final List<String> retained;
        private final Throwable failure;
        private ReleaseResult(List<String> retained, Throwable failure) {
            this.retained = java.util.Collections.unmodifiableList(retained);
            this.failure = failure;
        }
        public boolean complete() { return retained.isEmpty() && failure == null; }
        public List<String> retainedPaths() { return retained; }
        public Throwable failure() { return failure; }
    }

    private static List<String> spillDirPaths(IOManager ioManager) {
        List<String> paths = new ArrayList<>();
        if (ioManager instanceof IOManagerImpl) {
            // Note: getSpillingDirectories() lazily creates the dirs if absent, which is what we want
            // so the dir exists and is protected from the moment a sibling cleanup could observe it.
            File[] dirs = ((IOManagerImpl) ioManager).getSpillingDirectories();
            if (dirs != null) {
                for (File dir : dirs) {
                    paths.add(canonical(dir));
                }
            }
        }
        return paths;
    }

    /**
     * 启动时回收其他 JVM 已终止后遗留的租约（Spec §4.5–4.6）。本 JVM 的命名空间按名称跳过、不打开任何文件；
     * 旧平铺布局只计数，不打开、不删除（INV-09）。
     *
     * @param roots       已规范化的根目录
     * @param onReclaimed 每个被回收的租约回调 (lease 路径, 删除的普通文件字节数)，在其锁释放之后调用
     */
    public static ReclaimSummary reclaimOrphanedLeases(Collection<String> roots, BiConsumer<String, Long> onReclaimed) {
        PaimonSpillReclaimer.Result result = PaimonSpillReclaimer.standard().reclaim(roots);
        if (onReclaimed != null) {
            for (PaimonSpillReclaimer.Reclaimed reclaimed : result.reclaimed) {
                onReclaimed.accept(reclaimed.lease, reclaimed.bytes);
            }
        }
        return new ReclaimSummary(result.reclaimed.size(), result.failed, result.legacyDirectories,
                result.budgetExhausted);
    }

    private static final PaimonBackgroundThreads RECLAIM_THREADS =
            new PaimonBackgroundThreads("paimon-spill-reclaim");

    /**
     * Shared scans run outside task groups so task teardown cannot interrupt deletion.
     * The worker retains its creator's TCCL until its 30-second idle timeout.
     */
    static Thread newReclaimThread(Runnable task) {
        return RECLAIM_THREADS.newThread(task);
    }

    private static final java.util.concurrent.ThreadPoolExecutor RECLAIM_WORKER = createSharedReclaimWorker();

    private static java.util.concurrent.ThreadPoolExecutor createSharedReclaimWorker() {
        java.util.concurrent.ThreadPoolExecutor executor = new java.util.concurrent.ThreadPoolExecutor(
                1, 1, 30, java.util.concurrent.TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(), PaimonSpillDirCleaner::newReclaimThread);
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    private static final int MAX_PENDING_STARTUP_ROOTS = 256;
    private static final Object RECLAIM_COORDINATION_LOCK = new Object();
    private static final Set<String> PENDING_STARTUP_ROOTS = new java.util.LinkedHashSet<>();
    private static boolean sharedReclaimRunning;

    /**
     * Bound task startup waiting to 200 ms. At most one scan per ClassLoader is in flight;
     * concurrent startups atomically coalesce distinct roots under {@link #RECLAIM_COORDINATION_LOCK}
     * so handoff to the shared worker can never be lost (Required #4). A running scan is never
     * cancelled: its OS lock and the cross-ClassLoader monitor protect deletion to completion.
     */
    public static void reclaimForStartup(Collection<String> roots, io.tapdata.entity.logger.Log log) {
        reclaimForStartup(roots, log, RECLAIM_WORKER, 200);
    }

    static void reclaimForStartup(Collection<String> roots, io.tapdata.entity.logger.Log log,
            java.util.concurrent.ExecutorService worker, long waitMillis) {
        final List<String> snapshot = new ArrayList<>(roots);
        final boolean isSharedWorker = (worker == RECLAIM_WORKER);
        java.util.concurrent.Future<?> scan;
        if (isSharedWorker) {
            synchronized (RECLAIM_COORDINATION_LOCK) {
                if (sharedReclaimRunning) {
                    enqueuePendingStartupRootsLocked(snapshot);
                    io.tapdata.connector.paimon.service.PaimonStopLog.offer(log,
                            "Paimon spill reclaim deferred: another scan is running; roots=" + snapshot, null);
                    return;
                }
                sharedReclaimRunning = true;
            }
            boolean submitted = false;
            try {
                scan = worker.submit(() -> runStartupReclaimLoop(snapshot, log, true));
                submitted = true;
            } catch (java.util.concurrent.RejectedExecutionException rejected) {
                io.tapdata.connector.paimon.service.PaimonStopLog.offerWarn(log,
                        "Paimon spill reclaim skipped: reclaim worker unavailable; roots=" + snapshot, null);
                return;
            } finally {
                if (!submitted) {
                    synchronized (RECLAIM_COORDINATION_LOCK) {
                        sharedReclaimRunning = false;
                    }
                }
            }
        } else {
            try {
                scan = worker.submit(() -> runStartupReclaimLoop(snapshot, log, false));
            } catch (java.util.concurrent.RejectedExecutionException busy) {
                if (worker.isShutdown()) {
                    io.tapdata.connector.paimon.service.PaimonStopLog.offerWarn(log,
                            "Paimon spill reclaim skipped: reclaim worker unavailable; roots=" + snapshot, null);
                    return;
                }
                io.tapdata.connector.paimon.service.PaimonStopLog.offer(log,
                        "Paimon spill reclaim deferred: another scan is running; roots=" + snapshot, null);
                return;
            }
        }
        try {
            scan.get(waitMillis, java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException pending) {
            // 正常路径：慢盘或多任务同时启动时每次都会走到这里，不应记 WARN。
            io.tapdata.connector.paimon.service.PaimonStopLog.offer(log,
                    "Paimon spill reclaim continues in background after " + waitMillis
                            + " ms; task startup proceeds; roots=" + snapshot, null);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            io.tapdata.connector.paimon.service.PaimonStopLog.offerWarn(log,
                    "Paimon spill reclaim wait interrupted; scan keeps its lock until finished", interrupted);
        } catch (java.util.concurrent.ExecutionException failure) {
            io.tapdata.connector.paimon.service.PaimonStopLog.offerError(log,
                    "Paimon spill reclaim failed: roots=" + snapshot, failure.getCause());
        }
    }

    private static void enqueuePendingStartupRootsLocked(List<String> roots) {
        for (String root : roots) {
            if (PENDING_STARTUP_ROOTS.size() >= MAX_PENDING_STARTUP_ROOTS) {
                break;
            }
            if (root != null) {
                PENDING_STARTUP_ROOTS.add(root);
            }
        }
    }

    private static void runStartupReclaimLoop(List<String> initialRoots, io.tapdata.entity.logger.Log log,
            boolean drainPending) {
        List<String> batch = initialRoots;
        try {
            do {
                try {
                    PaimonSpillReclaimer.Result result = PaimonSpillReclaimer
                            .standard(PaimonSpillAudit.withTaskLog(log)).reclaim(batch);
                    io.tapdata.connector.paimon.service.PaimonStopLog.offer(log,
                            "Paimon spill reclaim finished: roots=" + batch + ", reclaimed="
                                    + result.reclaimed.size() + ", failed=" + result.failed
                                    + ", legacyDirectories=" + result.legacyDirectories
                                    + ", budgetExhausted=" + result.budgetExhausted, null);
                    if (result.legacyDirectories > 0) {
                        io.tapdata.connector.paimon.service.PaimonStopLog.offer(log,
                                "Legacy Paimon spill directories remain under " + batch
                                        + "; observedBytes=" + result.legacyBytes
                                        + ", sizeIncomplete=" + result.legacySizeIncomplete
                                        + "; upgrade does not free their disk space. Stop all engines and old tasks "
                                        + "using these roots, inspect du -sh -- <root>/paimon-io-*, then remove only "
                                        + "confirmed unused directories. See connector documentation.", null);
                    }
                } catch (Throwable failure) {
                    // The caller may already have timed out: the Future alone is not a log outlet.
                    io.tapdata.connector.paimon.service.PaimonStopLog.offerError(log,
                            "Paimon spill background reclaim failed: roots=" + batch, failure);
                    if (failure instanceof VirtualMachineError) {
                        throw (VirtualMachineError) failure;
                    }
                }
                if (!drainPending) {
                    return;
                }
                synchronized (RECLAIM_COORDINATION_LOCK) {
                    if (PENDING_STARTUP_ROOTS.isEmpty()) {
                        sharedReclaimRunning = false;
                        return;
                    }
                    batch = new ArrayList<>(PENDING_STARTUP_ROOTS);
                    PENDING_STARTUP_ROOTS.clear();
                }
            } while (true);
        } catch (Throwable fatal) {
            if (drainPending) {
                synchronized (RECLAIM_COORDINATION_LOCK) {
                    sharedReclaimRunning = false;
                }
            }
            throw fatal;
        }
    }

    /** 一次启动回收的摘要，供任务 TapLog 输出；逐条审计已写入引擎日志。 */
    public static final class ReclaimSummary {
        private final int reclaimed;
        private final int failed;
        private final int legacyDirectories;
        private final boolean budgetExhausted;

        private ReclaimSummary(int reclaimed, int failed, int legacyDirectories, boolean budgetExhausted) {
            this.reclaimed = reclaimed;
            this.failed = failed;
            this.legacyDirectories = legacyDirectories;
            this.budgetExhausted = budgetExhausted;
        }

        public int reclaimed() { return reclaimed; }
        public int failed() { return failed; }
        public int legacyDirectories() { return legacyDirectories; }
        public boolean budgetExhausted() { return budgetExhausted; }
    }

    static String canonical(File file) {
        try {
            return file.getCanonicalPath();
        } catch (IOException e) {
            return file.getAbsolutePath();
        }
    }
}
