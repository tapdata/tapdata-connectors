package io.tapdata.connector.paimon.util;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Spill 租约的 owner 侧协议（SPEC-paimon-spill-owner-isolation §4.1、§4.3、§4.4 + TLA+ F1/F8 加强）。
 *
 * <pre>
 * &lt;root&gt;/tapdata-paimon-v2/&lt;jvmId&gt;/&lt;tag&gt;-&lt;uuid&gt;/owner.lock   存活证明：owner 进程持有的 POSIX 记录锁
 *                                                  /io/          传给 Paimon IOManager.create 的根
 * </pre>
 *
 * <p>Provision 采用“隐藏 staging 目录加锁 + 锁后 fileKey 复核 + ATOMIC_MOVE 发布”协议：
 * 1. 先在隐藏名 {@code .staging-<uuid>}（不匹配 {@link #LEASE_NAME}）下建目录并 {@code CREATE_NEW} 锁文件；
 * 2. 取得 POSIX {@code tryLock()} 后复核路径上的 {@code fileKey} 与建锁前一致（杜绝 F1 跨 JVM 抢锁 unlink
 *    后仍在孤立 inode 上建 {@code io/} 的永久泄漏）；
 * 3. 在 staging 目录内创建 {@code io/}，最后用 {@code Files.move(..., ATOMIC_MOVE)} 原子发布为正式 lease 名。
 * 外部回收者永不会观测到尚未持锁的正式 lease。
 */
final class PaimonSpillLease {

    static final String SUBROOT = "tapdata-paimon-v2";
    static final String LOCK_FILE = "owner.lock";
    static final String IO_DIR = "io";
    static final String STAGING_PREFIX = ".staging-";
    static final int MAX_PROVISION_ATTEMPTS = 3;
    static final Pattern LEASE_NAME = Pattern.compile(
            "[0-9a-f]{12}-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    static final Pattern STAGING_NAME = Pattern.compile(
            "\\.staging-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    static boolean isReclaimableEntryName(String name) {
        return LEASE_NAME.matcher(name).matches() || STAGING_NAME.matcher(name).matches();
    }

    /** 仅供测试在 Provision 的竞态窗口插入外部动作；生产使用 {@link #NO_HOOK}。 */
    interface ProvisionHook {
        default void beforeLeaseDirectory(Path namespace) throws IOException {
        }

        default void afterLeaseDirectory(Path lease) throws IOException {
        }

        default void afterLockFileOpen(Path stagingLockFile, FileChannel channel) throws IOException {
        }

        default void afterOwnerLock(Path lease) throws IOException {
        }
    }

    /** 仅供测试在 Retire 释放锁之后、rmdir 之前插入外部动作。 */
    interface RetireHook {
        default void afterRelease(Path lease) throws IOException {
        }
    }

    static final ProvisionHook NO_HOOK = new ProvisionHook() { };
    static final RetireHook NO_RETIRE_HOOK = new RetireHook() { };

    /**
     * Signals that rollback during provision could not retire one or more already-locked roots.
     * Callers MUST pin {@link #retainedRoots()} in their stop scope until JVM exit (INV-02).
     */
    static final class UnretiredRollbackException extends IOException {
        private final List<Root> retainedRoots;

        UnretiredRollbackException(String message, Throwable cause, List<Root> retainedRoots) {
            super(message, cause);
            this.retainedRoots = Collections.unmodifiableList(new ArrayList<>(retainedRoots));
        }

        List<Root> retainedRoots() {
            return retainedRoots;
        }
    }

    private final String ownerLabel;
    private final String tag;
    private final List<Root> roots;

    private PaimonSpillLease(String ownerLabel, String tag, List<Root> roots) {
        this.ownerLabel = ownerLabel;
        this.tag = tag;
        this.roots = Collections.unmodifiableList(roots);
    }

    static PaimonSpillLease provision(List<String> configuredRoots, String ownerLabel) throws IOException {
        return provision(configuredRoots, ownerLabel, PaimonJvmIdentity::current,
                PaimonSpillAudit.defaultAudit(), NO_HOOK);
    }

    /**
     * Provision（Spec §4.4 + F1/F8）。jvmId 获取失败时在创建任何协议目录之前抛出。任一根失败时，
     * 已就绪的根立即退役；若任一根退役失败，抛出 {@link UnretiredRollbackException} 携带未退役根，
     * 由调用方强引用保留至 JVM 退出（INV-02）。
     */
    static PaimonSpillLease provision(List<String> configuredRoots, String ownerLabel, Supplier<String> jvmId,
            PaimonSpillAudit audit, ProvisionHook hook) throws IOException {
        List<Path> roots;
        String namespace;
        try {
            roots = normalizeRoots(configuredRoots);
            namespace = jvmId.get();
            if (!PaimonJvmIdentity.isNamespaceName(namespace)) {
                throw new IllegalStateException("Invalid Paimon spill namespace identity");
            }
        } catch (IOException | RuntimeException failure) {
            audit.record(PaimonSpillAudit.Event.PROVISION_FAILED, PaimonSpillAudit.details(
                    "owner", ownerLabel, "stage", "normalize-roots-or-identity", "roots", configuredRoots,
                    "directoryState", configuredRoots == null ? null
                            : PaimonLocalDirectories.describeRoots(configuredRoots)), failure);
            throw failure;
        }
        String label = ownerLabel == null ? "unlabeled" : ownerLabel;
        String tag = tag(label);
        List<Root> provisioned = new ArrayList<>(roots.size());
        try {
            for (Path root : roots) {
                provisioned.add(provisionRoot(root, namespace, tag, hook, audit));
            }
        } catch (IOException | RuntimeException | Error failure) {
            audit.record(PaimonSpillAudit.Event.PROVISION_ROLLED_BACK, PaimonSpillAudit.details(
                    "roots", roots, "rolledBack", provisioned.size(), "tag", tag, "owner", label,
                    "directoryState", roots.stream().map(PaimonLocalDirectories::describe)
                            .collect(java.util.stream.Collectors.toList())), failure);
            List<Root> unretired = new ArrayList<>();
            if (failure instanceof UnretiredRollbackException) {
                unretired.addAll(((UnretiredRollbackException) failure).retainedRoots());
            }
            for (Root ready : provisioned) {
                Throwable rollback = ready.retire(PaimonSpillFiles.FILES_DELETE, NO_RETIRE_HOOK);
                if (rollback != null) {
                    failure.addSuppressed(rollback);
                    unretired.add(ready);
                }
            }
            if (!unretired.isEmpty()) {
                if (failure instanceof UnretiredRollbackException) {
                    throw new UnretiredRollbackException(failure.getMessage(), failure.getCause(), unretired);
                }
                throw new UnretiredRollbackException(
                        "Paimon spill provision rollback failed to retire lock(s); retaining until JVM exit",
                        failure, unretired);
            }
            throw failure;
        }
        PaimonSpillLease lease = new PaimonSpillLease(label, tag, provisioned);
        for (Root root : provisioned) {
            audit.record(PaimonSpillAudit.Event.LEASE_CREATED, PaimonSpillAudit.details(
                    "root", root.root, "lease", root.lease.getFileName(), "tag", tag, "owner", label));
        }
        return lease;
    }

    private static Root provisionRoot(Path root, String namespace, String tag, ProvisionHook hook,
            PaimonSpillAudit audit) throws IOException {
        Path subroot = root.resolve(SUBROOT);
        Path namespaceDir = subroot.resolve(namespace);
        NoSuchFileException lastRace = null;
        for (int attempt = 1; attempt <= MAX_PROVISION_ATTEMPTS; attempt++) {
            String leaseUuid = UUID.randomUUID().toString();
            Path staging = namespaceDir.resolve(STAGING_PREFIX + leaseUuid);
            Path lease = namespaceDir.resolve(tag + "-" + leaseUuid);
            Path stagingLockFile = staging.resolve(LOCK_FILE);
            FileChannel channel = null;
            Object createdFileKey;
            try {
                ensureRealDirectory(subroot);
                ensureRealDirectory(namespaceDir);
                hook.beforeLeaseDirectory(namespaceDir);
                Files.createDirectory(staging);
                hook.afterLeaseDirectory(staging);
                channel = FileChannel.open(stagingLockFile,
                        StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                hook.afterLockFileOpen(stagingLockFile, channel);
                BasicFileAttributes attrs = Files.readAttributes(
                        stagingLockFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                createdFileKey = attrs.fileKey();
            } catch (NoSuchFileException removedByReclaimer) {
                // Required #2 (Round 2): Close already-opened channel if a foreign reclaimer
                // unlinked stagingLockFile between FileChannel.open() and Files.readAttributes().
                if (channel != null) {
                    closeQuietly(channel);
                }
                PaimonSpillFiles.removeEmptyDirectory(staging);
                audit.record(PaimonSpillAudit.Event.PROVISION_RETRY, PaimonSpillAudit.details(
                        "root", root, "attempt", attempt, "reason", "enoent-race"));
                lastRace = removedByReclaimer;
                continue;
            } catch (IOException | RuntimeException | Error openFailure) {
                if (channel != null) {
                    closeQuietly(channel);
                    deleteUnpublishedStagingQuietly(stagingLockFile, staging);
                }
                throw openFailure;
            }
            Root provisioned = null;
            boolean published = false;
            try {
                FileLock lock = channel.tryLock();
                if (lock == null) {
                    // External reclaimer briefly raced our newly created .staging-* lock before
                    // acquire: close channel and retry with a fresh UUID (F1 + #6 safe convergence).
                    closeQuietly(channel);
                    audit.record(PaimonSpillAudit.Event.PROVISION_RETRY, PaimonSpillAudit.details(
                            "root", root, "attempt", attempt, "reason", "staging-lock-contended"));
                    lastRace = new NoSuchFileException(stagingLockFile.toString());
                    continue;
                }
                // F1 防线：持锁后复核锁文件仍在原路径且 fileKey 一致，杜绝在已 unlink inode 上继续建 io/。
                BasicFileAttributes afterLock;
                try {
                    afterLock = Files.readAttributes(
                            stagingLockFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                } catch (NoSuchFileException unlinkedBeforeLock) {
                    releaseQuietly(lock, channel);
                    PaimonSpillFiles.removeEmptyDirectory(staging);
                    audit.record(PaimonSpillAudit.Event.PROVISION_RETRY, PaimonSpillAudit.details(
                            "root", root, "attempt", attempt, "reason", "lock-unlinked-before-acquire"));
                    lastRace = unlinkedBeforeLock;
                    continue;
                }
                if (createdFileKey != null && !Objects.equals(createdFileKey, afterLock.fileKey())) {
                    releaseQuietly(lock, channel);
                    audit.record(PaimonSpillAudit.Event.PROVISION_RETRY, PaimonSpillAudit.details(
                            "root", root, "attempt", attempt, "reason", "lock-filekey-changed"));
                    lastRace = new NoSuchFileException(stagingLockFile.toString());
                    continue;
                }
                provisioned = new Root(root, staging, channel, lock, audit);
                Files.createDirectory(provisioned.io);
                publishStagingToLease(staging, lease);
                published = true;
                Root publishedRoot = new Root(root, lease, channel, lock, audit);
                provisioned = publishedRoot;
                hook.afterOwnerLock(lease);
                return publishedRoot;
            } catch (IOException | RuntimeException | Error failure) {
                if (provisioned == null) {
                    closeQuietly(channel);
                    deleteUnpublishedStagingQuietly(stagingLockFile, staging);
                } else {
                    Throwable rollback = provisioned.retire(PaimonSpillFiles.FILES_DELETE, NO_RETIRE_HOOK);
                    if (rollback != null) {
                        failure.addSuppressed(rollback);
                        throw new UnretiredRollbackException(
                                "Failed to retire Paimon spill lease during provision rollback: "
                                        + (published ? lease : staging),
                                failure, Collections.singletonList(provisioned));
                    }
                }
                throw failure;
            }
        }
        audit.record(PaimonSpillAudit.Event.PROVISION_EXHAUSTED, PaimonSpillAudit.details(
                "root", root, "attempts", MAX_PROVISION_ATTEMPTS), lastRace);
        throw new IOException("Cannot provision a Paimon spill lease under " + root + " after "
                + MAX_PROVISION_ATTEMPTS + " attempts", lastRace);
    }

    private static void publishStagingToLease(Path staging, Path lease) throws IOException {
        try {
            Files.move(staging, lease, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException fallback) {
            Files.move(staging, lease);
        }
    }

    /**
     * Ensures {@code directory} exists as a real (non-symlink) directory without following a
     * pre-existing symlink during creation.
     */
    private static void ensureRealDirectory(Path directory) throws IOException {
        if (Files.isSymbolicLink(directory)) {
            throw new IOException("Paimon spill protocol directory must be a real directory: " + directory);
        }
        if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
            try {
                Files.createDirectory(directory);
            } catch (java.nio.file.FileAlreadyExistsException concurrent) {
                // Re-verified below via NOFOLLOW_LINKS.
            }
        }
        requireRealDirectory(directory);
    }

    /** 创建并规范化根目录，按真实路径去重且保持原顺序（Spec D3；Paimon 自身不去重，见 C9）。 */
    static List<Path> normalizeRoots(List<String> configuredRoots) throws IOException {
        if (configuredRoots == null || configuredRoots.isEmpty()) {
            throw new IllegalArgumentException("Paimon spill roots must not be empty");
        }
        Set<Path> unique = new LinkedHashSet<>();
        for (String configured : configuredRoots) {
            Path root = Paths.get(configured);
            if (!root.isAbsolute()) {
                throw new IllegalArgumentException("Paimon spill root must be absolute");
            }
            // 跟随符号链接：目录或指向目录的符号链接允许，普通文件仍抛出异常
            if (!Files.isDirectory(root)) {
                Files.createDirectories(root);
            }
            unique.add(root.toRealPath());
        }
        return new ArrayList<>(unique);
    }

    static String tag(String ownerLabel) {
        byte[] digest;
        try {
            digest = MessageDigest.getInstance("SHA-256").digest(ownerLabel.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
        StringBuilder tag = new StringBuilder(12);
        for (int i = 0; i < 6; i++) {
            tag.append(Character.forDigit((digest[i] >> 4) & 0xF, 16)).append(Character.forDigit(digest[i] & 0xF, 16));
        }
        return tag.toString();
    }

    private static void requireRealDirectory(Path directory) throws IOException {
        if (Files.isSymbolicLink(directory) || !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Paimon spill protocol directory must be a real directory: " + directory);
        }
    }

    private static void closeQuietly(FileChannel channel) {
        try {
            channel.close();
        } catch (IOException ignored) {
            // 新建且未加锁的 channel；失败不影响任何既有锁。
        }
    }

    private static void releaseQuietly(FileLock lock, FileChannel channel) {
        try {
            lock.release();
        } catch (IOException | RuntimeException ignored) {
            // Best effort cleanup for unlinked staging lock.
        }
        closeQuietly(channel);
    }

    private static void deleteUnpublishedStagingQuietly(Path lockFile, Path staging) {
        try {
            Files.deleteIfExists(lockFile);
        } catch (IOException | RuntimeException ignored) {
            // Best effort cleanup of unlocked staging file.
        }
        PaimonSpillFiles.removeEmptyDirectory(staging);
    }

    String ownerLabel() {
        return ownerLabel;
    }

    String tag() {
        return tag;
    }

    List<Root> roots() {
        return roots;
    }

    /** 传给 {@code IOManager.create(String[])} 的根目录，顺序与 {@link #roots()} 一致。 */
    String[] ioRoots() {
        String[] ioRoots = new String[roots.size()];
        for (int i = 0; i < ioRoots.length; i++) {
            ioRoots[i] = roots.get(i).io.toString();
        }
        return ioRoots;
    }

    /** 一个根目录下的 lease；锁对象由本实例强引用，直到 Retire 成功（INV-02）。 */
    static final class Root {
        final Path root;
        final Path lease;
        final Path lockFile;
        final Path io;
        private final FileChannel channel;
        private final FileLock lock;
        private final PaimonSpillAudit audit;
        private boolean retired;

        private Root(Path root, Path lease, FileChannel channel, FileLock lock, PaimonSpillAudit audit) {
            this.root = root;
            this.lease = lease;
            this.lockFile = lease.resolve(LOCK_FILE);
            this.io = lease.resolve(IO_DIR);
            this.channel = channel;
            this.lock = lock;
            this.audit = audit;
        }

        Throwable retire() {
            return retire(PaimonSpillFiles.FILES_DELETE, NO_RETIRE_HOOK);
        }

        /**
         * Retire（Spec §4.4）：删除 io → 持锁 unlink 锁文件 → 释放锁 → rmdir lease。只在 IOManager 关闭成功
         * 之后调用。释放锁之前任一步失败都保留锁并返回失败；释放之后的 rmdir 只尽力而为，ENOENT 视为完成。
         *
         * @return null 表示已完成；否则为失败原因（锁仍被持有或状态未知，调用方必须保留）。
         */
        synchronized Throwable retire(PaimonSpillFiles.DeleteAction deleteAction, RetireHook hook) {
            if (retired) {
                return null;
            }
            PaimonSpillFiles.DeletionResult ioDeletion = PaimonSpillFiles.deleteTreeIfPresent(io, deleteAction);
            if (!ioDeletion.success) {
                IOException failure = new IOException("Cannot delete Paimon spill io directory " + io);
                audit.record(PaimonSpillAudit.Event.LEASE_RETAINED,
                        PaimonSpillAudit.details("lease", lease, "reason", "io-deletion-failed",
                                "failedEntries", ioDeletion.failureSummaries()), failure);
                return failure;
            }
            try {
                // 持锁 unlink：已打开旧 inode 的迟到回收者随后即使取得锁，也会在路径复核时退出（C7）。
                Files.deleteIfExists(lockFile);
            } catch (IOException | RuntimeException failure) {
                audit.record(PaimonSpillAudit.Event.LEASE_RETAINED,
                        PaimonSpillAudit.details("lease", lease, "reason", "unlink-failed"), failure);
                return failure;
            }
            Throwable releaseFailure = null;
            try {
                lock.release();
            } catch (IOException | RuntimeException failure) {
                releaseFailure = failure;
            }
            try {
                channel.close();
            } catch (IOException | RuntimeException failure) {
                releaseFailure = PaimonFailures.append(releaseFailure, failure);
            }
            if (releaseFailure != null) {
                audit.record(PaimonSpillAudit.Event.LEASE_RETAINED,
                        PaimonSpillAudit.details("lease", lease, "reason", "release-failed"), releaseFailure);
                return releaseFailure;
            }
            retired = true;
            try {
                hook.afterRelease(lease);
            } catch (IOException | RuntimeException ignored) {
                // 仅测试钩子。
            }
            // 锁已释放、目录已空：外部回收者可能已先 rmdir（PROVISIONING → ABSENT），ENOENT 视为完成。
            if (PaimonSpillFiles.removeEmptyDirectory(lease) == PaimonSpillFiles.EmptyDirectoryRemoval.KEPT) {
                audit.record(PaimonSpillAudit.Event.LEASE_RESIDUE,
                        PaimonSpillAudit.details("lease", lease, "reason", "lease-directory-not-removed"));
            } else {
                // 正常停止不留空目录：命名空间与子根为空时一并移除（rmdir 只删空目录）；本进程并发中的
                // Provision 会因此得到 ENOENT 并重试（Spec §4.4）。
                Path namespace = lease.getParent();
                if (PaimonSpillFiles.removeEmptyDirectory(namespace) == PaimonSpillFiles.EmptyDirectoryRemoval.REMOVED) {
                    PaimonSpillFiles.removeEmptyDirectory(namespace.getParent());
                }
                audit.record(PaimonSpillAudit.Event.LEASE_RETIRED, PaimonSpillAudit.details(
                        "lease", lease, "bytes", ioDeletion.bytesDeleted));
            }
            return null;
        }

        /** JDK 视角的锁状态；不能证明 OS 锁仍被持有（C1），仅用于诊断。 */
        boolean lockValidInJvm() {
            return lock.isValid();
        }
    }
}
