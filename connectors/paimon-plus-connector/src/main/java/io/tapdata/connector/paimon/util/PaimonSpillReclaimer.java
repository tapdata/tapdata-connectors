package io.tapdata.connector.paimon.util;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/**
 * 回收其他 JVM 已终止后遗留的 Spill 租约（SPEC-paimon-spill-owner-isolation §4.5–4.6）。
 *
 * <p>安全性只依赖 OS 记录锁：本 JVM 的命名空间按目录名整体跳过，在任何文件打开之前完成（INV-01），因此本进程
 * 永不探测、也就永不会因关闭探测 channel 而释放自己的锁；外部 lease 只有在锁可取得、且持锁后路径与 fileKey
 * 复核一致时才删除（INV-04）。存活判断不读取 mtime 或时钟（INV-03）；单调时钟仅限制旧目录体积观察预算。
 */
final class PaimonSpillReclaimer {

    // String.intern is shared by all ClassLoaders in this JVM. A class-local monitor is
    // insufficient: closing ANY fd for an inode releases this process's POSIX locks on it.
    // Keep this key stable across connector releases using this protocol. Serialize the
    // entire attribute/open/lock/delete/close cycle, even when roots alias the same inode.
    private static final Object RECLAIM_MONITOR =
            "io.tapdata.connector.paimon.spill.v2.reclaimer.open-close".intern();

    static final int DEFAULT_BUDGET = 64;
    // The budget and the inspection bound count lease-shaped entries only. Other names in a
    // namespace are skipped without being charged, so they can never keep a dead lease behind
    // them from being reached; the cost is that a namespace full of unrelated names is listed in
    // full. Charging them was tried and reverted: it starved leases on fresh JVMs, whose first
    // scan starts without a cursor.
    private static final int MAX_CONTINUATION_CURSORS = 1024;
    /**
     * Required #3 (Round 2): Composite continuation cursor per canonical root tracking BOTH
     * (namespaceName, entryName) so exhausting the inspection budget at the exact end of one
     * namespace (or across roots) resumes cleanly at the next namespace instead of repeating the
     * first namespace forever.
     *
     * <p>{@code DirectoryStream} order is defined by the filesystem and may change between scans,
     * so the cursor is a best-effort resume rather than a guarantee: an entry that moves ahead of
     * the cursor is picked up by the next full scan, and a vanished cursor entry restarts the
     * namespace scan.
     */
    private static final java.util.Map<String, RootCursor> ROOT_CURSORS =
            new java.util.concurrent.ConcurrentHashMap<>();
    /** Required #3 (Round 3): Fair per-root-set rotation so unrelated startup scans cannot starve a root. */
    private static final java.util.Map<List<Path>, java.util.concurrent.atomic.AtomicInteger> ROOT_SET_ROTATIONS =
            new java.util.concurrent.ConcurrentHashMap<>();
    static final Set<String> SUPPORTED_FILE_STORE_TYPES = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "ext2", "ext3", "ext4", "xfs", "btrfs", "zfs", "tmpfs", "overlay", "apfs")));
    private static final String LEGACY_PREFIX = "paimon-io-";

    @FunctionalInterface
    interface FileStoreTypeProbe {
        String type(Path path) throws IOException;
    }

    @FunctionalInterface
    interface LockFileOpener {
        FileChannel open(Path lockFile) throws IOException;
    }

    /** {@code FileStore.type()} 的格式依实现而定，只用作白名单匹配。 */
    static final FileStoreTypeProbe DEFAULT_TYPE_PROBE = path -> Files.getFileStore(path).type();

    /** 不带 CREATE：回收者永不创建或重建锁文件（INV-04，PaimonSpillPlatformContractTest C6）。 */
    static final LockFileOpener DEFAULT_OPENER = lockFile -> FileChannel.open(lockFile,
            StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);

    private final Supplier<String> selfIdentity;
    private final FileStoreTypeProbe typeProbe;
    private final LockFileOpener opener;
    private final PaimonSpillFiles.DeleteAction deleteAction;
    private final PaimonSpillAudit audit;
    private final int budget;

    PaimonSpillReclaimer(Supplier<String> selfIdentity, FileStoreTypeProbe typeProbe, LockFileOpener opener,
            PaimonSpillFiles.DeleteAction deleteAction, PaimonSpillAudit audit, int budget) {
        this.selfIdentity = selfIdentity;
        this.typeProbe = typeProbe;
        this.opener = opener;
        this.deleteAction = deleteAction;
        this.audit = audit;
        this.budget = budget;
    }

    static PaimonSpillReclaimer standard() {
        return standard(PaimonSpillAudit.defaultAudit());
    }

    static PaimonSpillReclaimer standard(PaimonSpillAudit audit) {
        return new PaimonSpillReclaimer(PaimonJvmIdentity::current, DEFAULT_TYPE_PROBE, DEFAULT_OPENER,
                PaimonSpillFiles.FILES_DELETE, audit, DEFAULT_BUDGET);
    }

    Result reclaim(Collection<String> roots) {
        Result result = new Result();
        String self;
        try {
            self = selfIdentity.get();
        } catch (RuntimeException failure) {
            // 身份不可用时不知道哪些命名空间属于本进程，必须完全关闭回收（Spec §4.2）。
            audit.record(PaimonSpillAudit.Event.ADMISSION_DENIED,
                    PaimonSpillAudit.details("reason", "identity-unavailable"), failure);
            return result;
        }
        if (!PaimonJvmIdentity.isNamespaceName(self)) {
            audit.record(PaimonSpillAudit.Event.ADMISSION_DENIED,
                    PaimonSpillAudit.details("reason", "identity-malformed"));
            return result;
        }
        java.util.Map<Path, Path> uniqueRoots = new java.util.LinkedHashMap<>();
        for (String configured : roots) {
            Path path = Paths.get(configured);
            Path dedupKey;
            try {
                dedupKey = Files.exists(path) ? path.toRealPath() : path.toAbsolutePath().normalize();
            } catch (IOException fallback) {
                dedupKey = path.toAbsolutePath().normalize();
            }
            uniqueRoots.putIfAbsent(dedupKey, path);
        }
        int maxInspections = budget <= 0 ? 0 : (budget > Integer.MAX_VALUE / 4 ? Integer.MAX_VALUE : budget * 4);
        List<Path> rootList = new ArrayList<>(uniqueRoots.values());
        int rootCount = rootList.size();
        int startIndex = 0;
        if (rootCount > 1) {
            List<Path> rootSetKey = new ArrayList<>(uniqueRoots.keySet());
            if (ROOT_SET_ROTATIONS.size() >= MAX_CONTINUATION_CURSORS
                    && !ROOT_SET_ROTATIONS.containsKey(rootSetKey)) {
                ROOT_SET_ROTATIONS.clear();
            }
            java.util.concurrent.atomic.AtomicInteger rotation = ROOT_SET_ROTATIONS.computeIfAbsent(
                    rootSetKey, ignored -> new java.util.concurrent.atomic.AtomicInteger());
            startIndex = Math.floorMod(rotation.getAndIncrement(), rootCount);
        }
        for (int offset = 0; offset < rootCount; offset++) {
            if (result.budgetExhausted) {
                break;
            }
            reclaimRoot(rootList.get((startIndex + offset) % rootCount), self, result, maxInspections);
        }
        return result;
    }

    private void reclaimRoot(Path root, String self, Result result, int maxInspections) {
        reportLegacyLayout(root, result);
        Path subroot = root.resolve(PaimonSpillLease.SUBROOT);
        if (!Files.isDirectory(subroot, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        if (!admitted(root, subroot)) {
            return;
        }
        String rootKey = subroot.toAbsolutePath().normalize().toString();
        RootCursor cursor = ROOT_CURSORS.get(rootKey);
        if (scanSubroot(root, subroot, self, result, maxInspections, cursor, rootKey)) {
            return;
        }
        // If the saved cursor namespace disappeared externally before we matched it, wrap around once.
        if (cursor != null) {
            ROOT_CURSORS.remove(rootKey);
            scanSubroot(root, subroot, self, result, maxInspections, null, rootKey);
        }
    }

    /**
     * Streams foreign namespaces and lease entries lazily via {@link DirectoryStream} (zero
     * unbounded list materialization) and persists a composite {@link RootCursor} across both
     * namespaces and entries whenever the budget is hit.
     *
     * @return {@code true} if traversal made progress (or hit budget) and requires no wrap-around retry
     */
    private boolean scanSubroot(Path root, Path subroot, String self, Result result,
            int maxInspections, RootCursor cursor, String rootKey) {
        boolean skippingNamespaces = (cursor != null);
        boolean matchedCursorNamespace = false;

        try (DirectoryStream<Path> namespaces = Files.newDirectoryStream(subroot)) {
            for (Path namespace : namespaces) {
                String nsName = namespace.getFileName().toString();
                if (skippingNamespaces) {
                    if (!nsName.equals(cursor.namespaceName)) {
                        continue;
                    }
                    skippingNamespaces = false;
                    matchedCursorNamespace = true;
                }
                if (nsName.equals(self)
                        || !PaimonJvmIdentity.isNamespaceName(nsName)
                        || !Files.isDirectory(namespace, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                if (result.reclaimed.size() >= budget || result.inspected >= maxInspections) {
                    result.budgetExhausted = true;
                    saveRootCursor(rootKey, new RootCursor(nsName, null));
                    audit.record(PaimonSpillAudit.Event.RECLAIM_BUDGET_EXHAUSTED, PaimonSpillAudit.details(
                            "root", root, "budget", budget, "inspected", result.inspected));
                    return true;
                }
                String entryResumeAfter = (matchedCursorNamespace && cursor != null
                        && nsName.equals(cursor.namespaceName)) ? cursor.entryName : null;
                boolean hitBudget = reclaimNamespaceBounded(root, namespace, nsName, result,
                        maxInspections, entryResumeAfter, rootKey);
                if (hitBudget) {
                    return true;
                }
                PaimonSpillFiles.removeEmptyDirectory(namespace);
            }
        } catch (IOException | RuntimeException unreadable) {
            audit.recordRateLimited(PaimonSpillAudit.Event.NAMESPACE_LIST_FAILED, subroot.toString(),
                    PaimonSpillAudit.details("directory", subroot), unreadable);
            return true;
        }
        if (skippingNamespaces) {
            return false;
        }
        ROOT_CURSORS.remove(rootKey);
        return true;
    }

    private boolean reclaimNamespaceBounded(Path root, Path namespace, String nsName, Result result,
            int maxInspections, String resumeAfterEntry, String rootKey) {
        boolean skipping = (resumeAfterEntry != null);
        String lastSeen = null;
        boolean inspectedAny = false;

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(namespace)) {
            for (Path entry : stream) {
                String entryName = entry.getFileName().toString();
                if (skipping) {
                    if (entryName.equals(resumeAfterEntry)) {
                        skipping = false;
                    }
                    continue;
                }
                if (result.reclaimed.size() >= budget || result.inspected >= maxInspections) {
                    result.budgetExhausted = true;
                    saveRootCursor(rootKey, new RootCursor(nsName, lastSeen != null ? lastSeen : resumeAfterEntry));
                    audit.record(PaimonSpillAudit.Event.RECLAIM_BUDGET_EXHAUSTED, PaimonSpillAudit.details(
                            "root", root, "budget", budget, "inspected", result.inspected));
                    return true;
                }
                lastSeen = entryName;
                inspectedAny = true;
                if (PaimonSpillLease.isReclaimableEntryName(entryName)
                        && Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
                    result.inspected++;
                    reclaimLease(root, entry, result);
                }
            }
        } catch (IOException | RuntimeException unreadable) {
            audit.recordRateLimited(PaimonSpillAudit.Event.NAMESPACE_LIST_FAILED, namespace.toString(),
                    PaimonSpillAudit.details("directory", namespace), unreadable);
            return false;
        }
        if (skipping && !inspectedAny) {
            return reclaimNamespaceBounded(root, namespace, nsName, result, maxInspections, null, rootKey);
        }
        return false;
    }

    private static void saveRootCursor(String rootKey, RootCursor cursor) {
        if (ROOT_CURSORS.size() >= MAX_CONTINUATION_CURSORS && !ROOT_CURSORS.containsKey(rootKey)) {
            ROOT_CURSORS.clear();
        }
        ROOT_CURSORS.put(rootKey, cursor);
    }

    private static final class RootCursor {
        final String namespaceName;
        final String entryName;

        RootCursor(String namespaceName, String entryName) {
            this.namespaceName = namespaceName;
            this.entryName = entryName;
        }
    }

    private boolean admitted(Path root, Path subroot) {
        String type;
        Throwable probeFailure = null;
        try {
            type = typeProbe.type(subroot);
        } catch (IOException | RuntimeException failure) {
            type = null;
            probeFailure = failure;
        }
        String normalized = type == null ? "unknown" : type.trim().toLowerCase(Locale.ROOT);
        if (SUPPORTED_FILE_STORE_TYPES.contains(normalized)) {
            return true;
        }
        audit.recordRateLimited(PaimonSpillAudit.Event.ADMISSION_DENIED, root.toString(),
                PaimonSpillAudit.details("root", root, "fileStoreType", normalized), probeFailure);
        return false;
    }

    private void reclaimLease(Path root, Path lease, Result result) {
        Outcome outcome;
        synchronized (RECLAIM_MONITOR) {
            outcome = reclaimLeaseExclusively(lease);
        }
        // F11: 全部审计日志与目录收尾都在 JVM 级 RECLAIM_MONITOR 锁外执行，避免慢 SLF4J appender 阻塞其他 ClassLoader。
        switch (outcome.kind) {
            case RECLAIMED:
                if (PaimonSpillFiles.removeEmptyDirectory(lease) == PaimonSpillFiles.EmptyDirectoryRemoval.KEPT) {
                    audit.record(PaimonSpillAudit.Event.LEASE_RESIDUE,
                            PaimonSpillAudit.details("root", root, "lease", lease, "reason", "lease-directory-not-removed"));
                }
                result.reclaimed.add(new Reclaimed(lease.toString(), outcome.bytes));
                audit.record(PaimonSpillAudit.Event.LEASE_RECLAIMED,
                        PaimonSpillAudit.details("root", root, "lease", lease, "bytes", outcome.bytes));
                break;
            case FAILED:
                result.failed++;
                audit.record(PaimonSpillAudit.Event.RECLAIM_FAILED,
                        PaimonSpillAudit.details("root", root, "lease", lease), outcome.failure);
                break;
            case INSPECTION_FAILED:
                inspectionFailed(root, lease, outcome.reason, outcome.failure, result);
                break;
            case NO_LOCK_KEPT:
                audit.recordRateLimited(PaimonSpillAudit.Event.LEASE_RESIDUE, lease.toString(),
                        PaimonSpillAudit.details("root", root, "lease", lease, "reason", "lockless-non-empty-lease"));
                break;
            case NO_LOCK_REMOVED:
                break;
            case LIVE:
                result.live++;
                break;
            default:
                skip(root, lease, outcome.reason != null ? outcome.reason
                        : outcome.kind.name().toLowerCase(Locale.ROOT), result);
                break;
        }
    }

    private Outcome reclaimLeaseExclusively(Path lease) {
        Path lockFile = lease.resolve(PaimonSpillLease.LOCK_FILE);
        BasicFileAttributes before;
        try {
            before = Files.readAttributes(lockFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (NoSuchFileException noLock) {
            // PROVISIONING 或 owner 退役中途崩溃：只允许 rmdir 空目录（Spec §4.3）。
            return PaimonSpillFiles.removeEmptyDirectory(lease) == PaimonSpillFiles.EmptyDirectoryRemoval.KEPT
                    ? Outcome.of(Kind.NO_LOCK_KEPT)
                    : Outcome.of(Kind.NO_LOCK_REMOVED);
        } catch (IOException | RuntimeException failure) {
            return Outcome.inspectionFailed("lock-attributes-unreadable", failure);
        }
        if (!before.isRegularFile() || before.fileKey() == null) {
            return Outcome.skipped("lock-file-unsupported");
        }
        FileChannel channel;
        try {
            channel = opener.open(lockFile);
        } catch (NoSuchFileException retiredMeanwhile) {
            return Outcome.of(Kind.NO_LOCK_REMOVED);
        } catch (IOException | RuntimeException failure) {
            return Outcome.inspectionFailed("lock-open-failed", failure);
        }
        try {
            return reclaimLocked(lease, lockFile, before, channel);
        } finally {
            try {
                // JVM-wide monitor prevents another reclaimer from opening/closing this inode until here.
                channel.close();
            } catch (IOException ignored) {
                // 关闭失败不改变已完成的删除，也不会影响 owner。
            }
        }
    }

    private Outcome reclaimLocked(Path lease, Path lockFile, BasicFileAttributes before, FileChannel channel) {
        FileLock lock;
        try {
            lock = channel.tryLock();
        } catch (OverlappingFileLockException otherReclaimerInThisJvm) {
            return Outcome.of(Kind.OVERLAPPING);
        } catch (IOException | RuntimeException failure) {
            return Outcome.failed(failure);
        }
        if (lock == null) {
            return Outcome.of(Kind.LIVE);
        }
        BasicFileAttributes after;
        try {
            after = Files.readAttributes(lockFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (NoSuchFileException retired) {
            // owner 已持锁 unlink 并退役；本回收者锁住的是旧 inode（C7）。
            return Outcome.of(Kind.RETIRED);
        } catch (IOException | RuntimeException failure) {
            return Outcome.failed(failure);
        }
        // fileKey 只能在文件存续期间保证唯一（BasicFileAttributes#fileKey 文档）；协议中无人会在同一路径重建
        // 锁文件，故此处只用于识别“已被替换”的异常情况。
        if (!Objects.equals(before.fileKey(), after.fileKey())) {
            return Outcome.of(Kind.REPLACED);
        }
        PaimonSpillFiles.DeletionResult io = PaimonSpillFiles.deleteTreeIfPresent(
                lease.resolve(PaimonSpillLease.IO_DIR), deleteAction);
        if (!io.success) {
            String failedEntries = String.join("; ", io.failureSummaries());
            return Outcome.failed(new IOException("Cannot delete orphaned Paimon spill io under " + lease
                    + (failedEntries.isEmpty() ? "" : ": " + failedEntries)));
        }
        try {
            Files.deleteIfExists(lockFile);
        } catch (IOException | RuntimeException failure) {
            return Outcome.failed(failure);
        }
        return Outcome.reclaimed(io.bytesDeleted);
    }

    private void inspectionFailed(Path root, Path lease, String reason, Throwable failure, Result result) {
        result.failed++;
        audit.recordRateLimited(PaimonSpillAudit.Event.RECLAIM_INSPECTION_FAILED, root + "|" + reason,
                PaimonSpillAudit.details("root", root, "lease", lease, "reason", reason,
                        "directoryState", PaimonLocalDirectories.describe(root)), failure);
    }

    private void skip(Path root, Path lease, String reason, Result result) {
        result.skipped++;
        audit.recordRateLimited(PaimonSpillAudit.Event.RECLAIM_SKIPPED, root + "|" + reason,
                PaimonSpillAudit.details("root", root, "lease", lease, "reason", reason));
    }

    /** 旧平铺布局只列清单，不打开、不删除（INV-09）。 */
    private void reportLegacyLayout(Path root, Result result) {
        int legacy = 0;
        PaimonLegacySpillSize size = new PaimonLegacySpillSize();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(root, LEGACY_PREFIX + "*")) {
            for (Path entry : entries) {
                if (Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
                    legacy++;
                    size.inspect(entry);
                }
            }
        } catch (IOException | RuntimeException unreadable) {
            return;
        }
        if (legacy > 0) {
            result.legacyDirectories += legacy;
            result.legacyBytes += size.bytes;
            result.legacySizeIncomplete |= size.incomplete;
            audit.recordRateLimited(PaimonSpillAudit.Event.LEGACY_LAYOUT_FOUND, root.toString(),
                    PaimonSpillAudit.details("root", root, "legacyDirectories", legacy,
                            "observedBytes", size.bytes, "sizeIncomplete", size.incomplete));
        }
    }

    private enum Kind {
        RECLAIMED, FAILED, INSPECTION_FAILED, LIVE, OVERLAPPING, RETIRED, REPLACED,
        SKIPPED, NO_LOCK_REMOVED, NO_LOCK_KEPT
    }

    private static final class Outcome {
        final Kind kind;
        final long bytes;
        final String reason;
        final Throwable failure;

        private Outcome(Kind kind, long bytes, String reason, Throwable failure) {
            this.kind = kind;
            this.bytes = bytes;
            this.reason = reason;
            this.failure = failure;
        }

        static Outcome of(Kind kind) {
            return new Outcome(kind, 0L, null, null);
        }

        static Outcome skipped(String reason) {
            return new Outcome(Kind.SKIPPED, 0L, reason, null);
        }

        static Outcome reclaimed(long bytes) {
            return new Outcome(Kind.RECLAIMED, bytes, null, null);
        }

        static Outcome failed(Throwable failure) {
            return new Outcome(Kind.FAILED, 0L, null, failure);
        }

        static Outcome inspectionFailed(String reason, Throwable failure) {
            return new Outcome(Kind.INSPECTION_FAILED, 0L, reason, failure);
        }
    }

    static final class Reclaimed {
        final String lease;
        final long bytes;

        Reclaimed(String lease, long bytes) {
            this.lease = lease;
            this.bytes = bytes;
        }
    }

    static final class Result {
        final List<Reclaimed> reclaimed = new ArrayList<>();
        int inspected;
        int live;
        int skipped;
        int failed;
        int legacyDirectories;
        long legacyBytes;
        boolean legacySizeIncomplete;
        boolean budgetExhausted;
    }
}
