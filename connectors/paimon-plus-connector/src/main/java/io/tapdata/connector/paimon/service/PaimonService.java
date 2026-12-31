package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.util.PaimonFailures;
import io.tapdata.connector.paimon.config.PaimonExpireMode;
import io.tapdata.connector.paimon.write.PaimonNativeCommitterClose;

import io.tapdata.connector.paimon.commit.PaimonAsyncCommitScheduler;
import io.tapdata.connector.paimon.commit.PaimonCommitStateStore;
import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator;
import io.tapdata.connector.paimon.commit.PaimonServiceLifecycle;

import io.tapdata.PDKExCode_10;
import io.tapdata.connector.paimon.write.PaimonCompactionExecutor;
import io.tapdata.connector.paimon.write.PaimonTableWriteContext;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyFactory;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContractResolver;
import io.tapdata.connector.paimon.schema.PaimonDataTypeConverter;
import io.tapdata.connector.paimon.schema.PaimonGeneratedFieldDependencies;
import io.tapdata.connector.paimon.schema.PaimonDmlImageValidator;
import io.tapdata.connector.paimon.schema.PaimonRowKindField;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.config.PaimonWriteOptions;
import io.tapdata.connector.paimon.exception.PaimonDynamicBucketPollutedException;
import io.tapdata.connector.paimon.exception.PaimonFatalWriteException;
import io.tapdata.connector.paimon.util.PaimonSpillDirCleaner;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.exception.TapCodeException;
import io.tapdata.kit.EmptyKit;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.WriteListResult;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.*;
import org.apache.paimon.data.*;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.*;
import org.apache.paimon.table.source.*;
import org.apache.paimon.table.source.TableScan.Plan;
import org.apache.paimon.types.*;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SnapshotManager;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Service class for Paimon operations
 *
 * @author Tapdata
 */
public class PaimonService implements AutoCloseable {

    /** Hadoop S3A fast-upload scratch directory; also settable from S3 advanced properties. */
    static final String S3A_BUFFER_DIR = "fs.s3a.buffer.dir";


    /** 日志和异常信息中使用的当前 Service 类标识。 */
    private static final String TAG = PaimonService.class.getName();
    /** 原始主键字段过多且启用 hashKey 时，在目标表中使用的合成主键字段名。 */
    private static final String HASH_KEY = "_hash_key";
    /**
     * 当前 JVM 内物理表写入所有权注册表。
     *
     * <p>Key 为规范化物理表路径的摘要，Value 为 Service 实例和逻辑表组成的 owner；用于阻止同一
     * JVM 中多个 writer 同时写同一物理表。任务可以迁移到另一个 Engine，但此静态表不跨进程共享；
     * 新 Engine 开始写入前，宿主必须证明旧实例已停止提交，或提供真正的分布式 fencing。
     * Spill 目录锁只保护本地删除，不能作为远端表写入的租约。
     */
    /**
     * CL 脑裂修复：委托给 JVM 级跨 ClassLoader 物理表注册表（仅存储 JDK 引导类），
     * 防止同 JVM 新旧 JAR 共存的两个 DependencyURLClassLoader 同时持有同一物理表写入权。
     */
    private static final Map<String, String> ACTIVE_PHYSICAL_TABLE_OWNERS =
            PaimonJvmPhysicalTableRegistry.activeOwners();
    /** 启用 hashKey 时，原始主键数量超过该阈值才改用合成 _hash_key，避免主键列过多。 */
    private static final int HASH_KEY_PRIMARY_KEY_THRESHOLD = 5;
    /** 合成 _hash_key 列的宽度（MD5 摘要的十六进制长度）。 */
    private static final int HASH_KEY_COLUMN_LENGTH = 32;
    /** commit 重试次数上限。 */
    private static final int COMMIT_RETRY_LIMIT = 3;
    /** Commit trigger of the STOP drain; the offset callback of such a commit waits for commitFinalCompaction. */
    private static final String STOP_DRAIN_TRIGGER = "stop";
    /** 关闭等待的 INFO 观察间隔，不是停止的总时限。 */
    private static final long STOP_PROGRESS_INTERVAL_SECONDS = 5L;
    /** close worker 脱离短生命周期 PDK 任务 ThreadGroup，保持 UGI/TCCL 的创建上下文。 */
    private static final ThreadGroup CLOSE_WORKER_THREAD_GROUP = createCloseWorkerThreadGroup();
    /** batch read 消费线程从事件队列拉取事件的超时。 */
    private static final int BATCH_READ_EVENT_POLL_TIMEOUT_MILLIS = 100;
    /** stream read 无新数据时的回退等待。 */
    private static final int STREAM_READ_IDLE_WAIT_MILLIS = 1000;
    /** 查询未显式指定批大小时的默认值。 */
    private static final int DEFAULT_QUERY_BATCH_SIZE = 1000;
    /** Key 为表名，Value 表示该表写入时是否需要计算 {@link #HASH_KEY} 合成主键。 */
    private final Map<String, Boolean> computeHashKey = new ConcurrentHashMap<>();
    /** Key 为表名，Value 为生成合成主键时参与计算的原始主键字段集合。 */
    private final Map<String, Collection<String>> primaryKeyMap = new ConcurrentHashMap<>();
    /** 当前连接解析后的 Paimon 配置，提供仓库、Catalog、写入和提交相关参数。 */
    private final PaimonConfig config;
    /** Paimon Catalog 实例，负责数据库、表元数据和 FileStoreTable 的访问。 */
    private volatile Catalog catalog;
    private boolean catalogClosed;

    /**
     * 表级规范写上下文，Key 为 {@code database.tableName}。
     *
     * <p>每个物理表只允许一个上下文持有 writer、committer、动态桶 router 和 commit identifier，
     * 避免同表不同写入对象的路由索引或提交状态相互分离。多表任务因此是“一表一写入、一表一提交器”；
     * Scheduler 可以有界并发不同表，但每张表仍生成独立 snapshot，不构成跨表原子事务。
     * Paimon 每次 {@code AbstractFileStore#newCommit} 都创建独立 {@code FileStoreCommitImpl}：
     * Source: {@code paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#newCommit},
     * lines 264-304. Baseline:
     * {@code apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e}.
     */
    private final Map<String, PaimonTableWriteContext> tableWriteContexts = new ConcurrentHashMap<>();
    /** Required #1 (Round 2): Contexts detached by in-progress DDL stay visible to STOP cancellation broadcast. */
    private final Set<PaimonTableWriteContext> closingContexts = ConcurrentHashMap.newKeySet();
    /** 资源清理证明尚未成立的物理表；不启动后台回收者或定时放行。 */
    private final Set<String> unsafeResourceOwners = ConcurrentHashMap.newKeySet();
    /** Key 为逻辑表标识，Value 为其物理表路径摘要，用于释放 JVM 内的物理表 owner。 */
    private final Map<String, String> physicalTableByLogicalTable = new ConcurrentHashMap<>();
    /** 当前 Service 实例的唯一写入 owner 标识，用于区分同 JVM 内的不同连接或任务。 */
    private final String serviceWriterOwner = UUID.randomUUID().toString();

    /**
     * 表级写入生命周期锁；串行化同一表的写入、prepare/commit、DDL drain 和资源关闭操作。
     *
     * <p>Paimon 1.3.2 的 {@code TableWriteImpl} 和 {@code FileStoreCommitImpl} 都保存可变的
     * writer/scan/commit 状态，未定义同实例并发进入契约，因此 Scheduler 只能并发不同物理表，
     * 不能绕过该锁并发进入同表 writer/committer。
     * Source: {@code paimon-core/src/main/java/org/apache/paimon/table/sink/
     * TableWriteImpl.java}, lines 60-90, and {@code paimon-core/src/main/java/org/apache/paimon/
     * operation/FileStoreCommitImpl.java}, lines 121-145.
     * Baseline: {@code apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e}.
     */
    private final Map<String, Object> commitLocks = new ConcurrentHashMap<>();
    /** 正在执行 DDL drain 的逻辑表集合；集合中的表禁止创建或继续使用写上下文。 */
    private final Set<String> drainingTables = ConcurrentHashMap.newKeySet();
    // ===== Micro-batch, offset barrier, scheduler, and lifecycle =====
    private final PaimonMicroBatchCoordinator microBatchCoordinator;
    private final PaimonServiceLifecycle lifecycle = new PaimonServiceLifecycle();
    private final PaimonAsyncCommitScheduler asyncCommitScheduler;
    private final LongSupplier clock;
    private final RetryWaiter retryWaiter;
    /** 只保护 close operation 的创建、失败聚合与最终发布，不在等待期间持有。 */
    private final Object closeCoordinationLock = new Object();
    /** 第一次 close 创建后永久复用，保证并发、重复关闭只执行一次清理。 */
    private volatile PaimonStopController closeOperation;
    private final Object serviceStopCancelToken = new Object();
    private final java.util.concurrent.atomic.AtomicBoolean stopCompactionBroadcasted =
            new java.util.concurrent.atomic.AtomicBoolean(false);
    private final PaimonStopController stopController;
    private final PaimonStopResources stopResources = new PaimonStopResources();
    private volatile PaimonStopResources.Scope catalogScope;
    private final Object callbackExecutionLock = new Object();
    private final Object bindLock = new Object();
    private final AtomicReference<InterruptedException> cleanupInterruption =
            new AtomicReference<>();
    /** Connector 注入的 offset 回调；只允许在 NEW 状态绑定，运行后不可替换。 */
    private volatile Consumer<Object> flushOffsetCallback;
    /** 最近一次执行写入的任务上下文，供兼容的异步线程取得任务日志；跨线程读取需要 volatile。 */
    private volatile TapConnectorContext activeConnectorContext;
    /**
     * 与当前 Service 绑定的任务状态 Map，用于持久化稳定 commitUser 和下一个 commit identifier。
     * 一个 Service 生命周期内禁止切换到另一个任务状态 Map。
     */
    private volatile KVMap<Object> boundTaskStateMap;
    /**
     * 写入侧粘滞故障栅栏。首次不可安全继续的异常会保存在这里，后续写入统一失败并要求重启，
     * 防止复用已经部分推进的 writer、router 或提交状态。
     */
    private final AtomicReference<Throwable> stickyWriteFailure = new AtomicReference<>();
    /**
     * 动态桶表的源事件入口保护器，Key 为逻辑表标识。
     *
     * <p>PDK 2.0.8 不提供可排序的 source sequence，因此禁止同一动态桶表的重叠入口把锁竞争顺序
     * 误当成事件顺序；不同表以及 fixed/append 表仍可保持原有并发能力。注意后者只表示桶路由允许
     * 并发，不证明无 sequence.field 的主键更新可以乱序到达；同一主键若被重叠 callback 更新，
     * commitLocks 的抢锁顺序仍可能不同于源事件顺序。
     */
    private final Map<String, DynamicIngressGuard> dynamicSourceIngressGuards = new ConcurrentHashMap<>();

    /**
     * save tapContext log
     */
    private Log log;

    public PaimonService(PaimonConfig config, Log log) {
        this(config, log, System::currentTimeMillis, RetryWaiter.INTERRUPTIBLE_ONE_SECOND);
    }

    PaimonService(
            PaimonConfig config,
            Log log,
            LongSupplier clock,
            RetryWaiter retryWaiter) {
        this(
                config,
                log,
                clock,
                retryWaiter,
                PaimonAsyncCommitScheduler::newDaemonExecutor);
    }

    PaimonService(
            PaimonConfig config,
            Log log,
            LongSupplier clock,
            RetryWaiter retryWaiter,
            PaimonAsyncCommitScheduler.ExecutorFactory schedulerExecutorFactory) {
        this(config, log, clock, retryWaiter, schedulerExecutorFactory, System::nanoTime);
    }

    PaimonService(
            PaimonConfig config,
            Log log,
            LongSupplier clock,
            RetryWaiter retryWaiter,
            PaimonAsyncCommitScheduler.ExecutorFactory schedulerExecutorFactory, LongSupplier stopClock) {
        this.log = log;
        this.config = config;
        config.validateStopBudgets();
        this.stopController = new PaimonStopController(serviceWriterOwner,
                config.getStopTimeoutSeconds(), config.getFinalCompactionTimeoutSeconds(),
                config.getCompactionCancelGraceSeconds(), stopClock);
        this.stopController.attachResourceRoot(this);
        this.clock = Objects.requireNonNull(clock, "clock");
        this.retryWaiter = Objects.requireNonNull(retryWaiter, "retryWaiter");
        this.microBatchCoordinator = new PaimonMicroBatchCoordinator(
                config.getBatchAccumulationSize(), config.getCommitIntervalMs());
        this.asyncCommitScheduler = new PaimonAsyncCommitScheduler(
                Boolean.TRUE.equals(config.getEnableAsyncCommit()) && config.getCommitIntervalMs() > 0,
                config.getAsyncCommitConcurrency(),
                microBatchCoordinator,
                clock::getAsLong,
                schedulerExecutorFactory,
                this::flushScheduledTable,
                this::recordStickyFailure);
    }

    /**
     * Initialize Paimon catalog
     *
     * @throws Exception if initialization fails
     */
    public void init() throws Exception {
        // H5: Calling init() on an already-RUNNING/STOPPING/CLOSED service must reject cleanly
        // without poisoning stickyWriteFailure or closing the live service.
        PaimonServiceLifecycle.State currentState = lifecycle.state();
        if (currentState != PaimonServiceLifecycle.State.NEW) {
            throw new IllegalStateException(
                    "Paimon service cannot initialize while lifecycle is " + currentState);
        }
        try { initializeCatalog(); }
        catch (Throwable failure) {
            recordStickyFailure(failure);
            PaimonStopResources.Scope scope = catalogScope;
            if (scope != null && !scope.hasResources()) { scope.completed(); catalogScope = null; }
            cleanupAfterInitializationFailure(failure);
            rethrow(failure);
        }
    }

    private synchronized void initializeCatalog() throws Exception {
        if (lifecycle.state() != PaimonServiceLifecycle.State.NEW) {
            throw new IllegalStateException(
                    "Paimon service cannot initialize while lifecycle is "
                            + lifecycle.state());
        }
            config.validate();

        // 回收其他 JVM 异常终止（OOM/crash/SIGKILL）后遗留的 Spill 租约，避免本地磁盘耗尽。本 JVM 的
        // 命名空间按名称跳过、不打开任何文件；外部租约只在 OS 锁可取得时回收（SPEC-paimon-spill-owner-isolation §4.5）。
        reclaimOrphanedSpillLeases();

        Options options = new Options();
        options.set("warehouse", config.getFullWarehousePath());

        // Configure storage based on type
        configureStorage(options);

        // Create catalog context with Hadoop configuration (for S3A, etc.)
        Configuration hadoopConf = buildHadoopConfiguration();
        CatalogContext context = CatalogContext.create(options, hadoopConf);

        // Create catalog
            catalogScope = stopResources.scope("catalog", stopController);
            catalog = catalogScope.create("create catalog", () -> CatalogFactory.createCatalog(context));
            stopController.checkAction("publish initialized service");
            lifecycle.publishRunning();
    }

    /** Package-private lifecycle publication for unit tests with injected table contexts. */
    void startForTest() {
        lifecycle.publishRunning();
    }

    /**
     * 回收覆盖运行时可能使用的全部根目录：全局 {@code diskTmpDir} 与表节点配置中的每个表级覆盖，
     * 因为写上下文与 HASH_DYNAMIC 预检按表级值解析 IOManager 根。尽力而为：失败只记日志，不抛出。
     * 逐条审计写入引擎日志（logger io.tapdata.connector.paimon.spill），任务日志只写摘要。
     */
    private void reclaimOrphanedSpillLeases() {
        try {
            Set<String> roots = new LinkedHashSet<>();
            collectTmpDirRoots(config.getDiskTmpDir(), roots);
            Map<String, DataMap> tableConfig = config.getTableConfig();
            if (tableConfig != null) {
                for (DataMap table : tableConfig.values()) {
                    if (table != null && table.get("diskTmpDir") instanceof String) {
                        collectTmpDirRoots((String) table.get("diskTmpDir"), roots);
                    }
                }
            }
            PaimonSpillDirCleaner.reclaimForStartup(roots, log);
        } catch (Exception e) {
            PaimonStopLog.offerWarn(log, "Failed to schedule Paimon spill reclaim", e);
        }
    }

    /**
     * Splits one configured tmp-dir list (comma / path-separator) into canonical scan roots.
     * Follows symlinked configured roots via {@code toRealPath()} to stay consistent with
     * {@code PaimonSpillLease#normalizeRoots} (e.g., macOS {@code /tmp -> /private/tmp} or
     * symlinked scratch mounts), while protocol subdirectories ({@code tapdata-paimon-v2},
     * {@code <jvmId>}, lease dirs) remain strictly guarded by {@code NOFOLLOW_LINKS}.
     */
    private void collectTmpDirRoots(String configuredTmpDirs, Set<String> roots) {
        for (String root : PaimonSpillDirCleaner.splitTmpDirRoots(
                PaimonSpillDirCleaner.resolveTmpDirs(configuredTmpDirs))) {
            java.nio.file.Path path = java.nio.file.Paths.get(root);
            try {
                if (java.nio.file.Files.exists(path)) {
                    roots.add(path.toRealPath().toString());
                } else {
                    roots.add(path.toAbsolutePath().normalize().toString());
                }
            } catch (java.io.IOException failure) {
                log.warn("Cannot canonicalize Paimon spill root {}: {}", root, failure.getMessage());
            }
        }
    }

    private Log getAsyncCommitLog() {
        TapConnectorContext connectorContext = activeConnectorContext;
        if (connectorContext != null) {
            connectorContext.configContext();
            Log currentLog = connectorContext.getLog();
            if (currentLog != null) {
                return currentLog;
            }
        }
        return log;
    }

    /**
     * Configure storage options based on storage type
     *
     * @param options Paimon options
     */
    private void configureStorage(Options options) {
        String storageType = config.getStorageType().toLowerCase();

        switch (storageType) {
            case "s3":
                options.set("s3.endpoint", config.getS3Endpoint());
                options.set("s3.access-key", config.getS3AccessKey());
                options.set("s3.secret-key", config.getS3SecretKey());
                if (config.getS3Region() != null && !config.getS3Region().isEmpty()) {
                    options.set("s3.region", config.getS3Region());
                }
                options.set("s3.path.style.access", "true");
                options.set("s3.upload.max-concurrency", "20");
                options.set("s3.upload.part-size", "16mb");
                options.set("s3.fast-upload", "true");
                options.set("s3.accelerate-mode", "true");
                // 解决连接重置：调低并发、增大超时
//				options.set("fs.s3a.connection.maximum", "32");
//				options.set("fs.s3a.connection.timeout", "300000");
//				options.set("fs.s3a.socket.timeout", "300000");
//				// 重试机制（解决临时连接失败）
//				options.set("fs.s3a.retry.limit", "5");
//				options.set("fs.s3a.retry.interval", "1000");

                break;
            case "hdfs":
                options.set("fs.defaultFS", "hdfs://" + config.getHdfsHost() + ":" + config.getHdfsPort());
                if (config.getHdfsUser() != null && !config.getHdfsUser().isEmpty()) {
                    options.set("hadoop.user.name", config.getHdfsUser());
                }
                break;
            case "oss":
                // REVIEW: these keys match Paimon OSSLoader, but this connector module does not
                // package paimon-oss 1.3.2, so options alone cannot register the oss:// FileIO.
                // Add the matching loader artifact (or remove the advertised storage type).
                // Source: paimon-filesystems/paimon-oss/src/main/java/org/apache/paimon/oss/
                // OSSLoader.java#load, lines 32-72.
                // Baseline: apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
                options.set("fs.oss.endpoint", config.getOssEndpoint());
                options.set("fs.oss.accessKeyId", config.getOssAccessKey());
                options.set("fs.oss.accessKeySecret", config.getOssSecretKey());
                break;
            case "local":
                // No additional configuration needed for local storage
                break;
            default:
                throw new IllegalArgumentException("Unsupported storage type: " + storageType);
        }
    }

    /**
     * Build Hadoop Configuration when needed (e.g., S3A)
     */
    private Configuration buildHadoopConfiguration() throws IOException {
        Configuration conf = new Configuration();
        String storageType = config.getStorageType() == null ? "" : config.getStorageType().toLowerCase();
        if ("s3".equals(storageType)) {
            String endpoint = config.getS3Endpoint();
            String accessKey = config.getS3AccessKey();
            String secretKey = config.getS3SecretKey();
            String region = config.getS3Region();

            if (endpoint != null && !endpoint.isEmpty()) {
                // Strip scheme for fs.s3a.endpoint, and set SSL flag accordingly
                String ep = endpoint.trim();
                boolean https = false;
                if (ep.startsWith("http://")) {
                    ep = ep.substring("http://".length());
                } else if (ep.startsWith("https://")) {
                    ep = ep.substring("https://".length());
                    https = true;
                }
                conf.set("fs.s3a.endpoint", ep);
                conf.setBoolean("fs.s3a.connection.ssl.enabled", https);
            }
            if (accessKey != null) {
                conf.set("fs.s3a.access.key", accessKey);
            }
            if (secretKey != null) {
                conf.set("fs.s3a.secret.key", secretKey);
            }
            if (region != null && !region.isEmpty()) {
                conf.set("fs.s3a.region", region);
            }
            // Path-style access is typically needed for MinIO
            conf.setBoolean("fs.s3a.path.style.access", true);
            // Use simple static credentials to avoid picking up instance profiles accidentally
            conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
            // Do NOT force-map s3 scheme to S3A here. Paimon S3 plugin shades Hadoop classes
            // and handles scheme registration internally. Forcing mappings can cause
            // NoClassDefFoundError due to classloader/version conflicts.
            // Ensure S3A filesystem is used when scheme is s3a
            conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
            conf.set("fs.s3a.impl.disable.cache", "true");
            conf.set("fs.AbstractFileSystem.s3a.impl", "org.apache.hadoop.fs.s3a.S3A");
            // S3A fast-upload buffers each upload block to a local directory before sending to S3.
            // Defaults to ${hadoop.tmp.dir}/s3a under /tmp, which can run out of space and fail with
            // "Could not find any valid local directory for s3ablock-...". Redirect the buffer to the
            // configured scratch dir (the same disk used for Paimon spill).
            conf.set(S3A_BUFFER_DIR, PaimonSpillDirCleaner.resolveTmpDirs(config.getDiskTmpDir()));
            if (EmptyKit.isNotEmpty(config.getS3Properties())) {
                config.getS3Properties().forEach(v -> conf.set(v.get("propKey"), v.get("propValue")));
            }
            // 用户属性可以覆盖 fs.s3a.buffer.dir，因此校验必须放在覆盖之后。
            // 若只在覆盖前建目录，被覆盖的路径既不会创建也不会验证，S3A 会一直用它并在
            // LocalDirAllocator 报 "max capacity ... is 0"，把配置/权限问题伪装成磁盘满（TAP-13250）。
            applyVerifiedS3ABufferDir(conf);
        }
        // 用户属性可覆盖缓存/认证选项；仅替换标准实现的初始化入口，不覆盖自定义 FS。
        // Paimon HadoopFileIO 按 authority 懒创建 FS，单独移动 Catalog 构造线程不足以覆盖该路径。
        // Source: https://github.com/apache/paimon/blob/release-1.3.2/paimon-common/src/main/java/org/apache/paimon/fs/hadoop/HadoopFileIO.java
        if (org.apache.hadoop.fs.FileSystem.getFileSystemClass("s3a", conf)
                == org.apache.hadoop.fs.s3a.S3AFileSystem.class) {
            conf.setClass("fs.s3a.impl",
                    io.tapdata.connector.paimon.fs.PaimonS3AFileSystem.class,
                    org.apache.hadoop.fs.FileSystem.class);
        }
        return conf;
    }

    /**
     * Validates the <em>effective</em> S3A fast-upload scratch directory, i.e. after user table
     * properties have been applied, because {@code fs.s3a.buffer.dir} is user-overridable.
     *
     * <p>Hadoop only rejects the buffer directory deep inside {@code LocalDirAllocator}, where a
     * missing, unwritable or full directory all surface as {@code max capacity ... is 0}. That
     * message cannot distinguish a bad path from a full disk, so an operator reading it tends to
     * chase capacity. Failing here reports the concrete path and the concrete reason instead.
     */
    private void applyVerifiedS3ABufferDir(Configuration conf) throws IOException {
        // Normalize a blank global value before a blank bucket override inherits it.
        if (StringUtils.isBlank(conf.getTrimmed(S3A_BUFFER_DIR))) {
            conf.set(S3A_BUFFER_DIR, PaimonSpillDirCleaner.resolveTmpDirs(config.getDiskTmpDir()));
        }
        String warehousePath = StringUtils.isBlank(config.getWarehouse()) ? null : config.getFullWarehousePath();
        if (warehousePath != null && warehousePath.regionMatches(true, 0, "s3a://", 0, 6)) {
            java.net.URI warehouse = java.net.URI.create(warehousePath);
            String bucketKey = "fs.s3a.bucket." + warehouse.getHost() + ".buffer.dir";
            if (warehouse.getHost() != null && conf.get(bucketKey) != null) {
                Configuration verified = io.tapdata.connector.paimon.fs.PaimonS3AFileSystem
                        .verifiedConfiguration(warehouse, conf);
                conf.set(bucketKey, verified.get(S3A_BUFFER_DIR));
                // Other buckets validate their effective directory when their filesystem opens.
                return;
            }
        }
        String configured = conf.getTrimmed(S3A_BUFFER_DIR);
        conf.set(S3A_BUFFER_DIR, verifyS3ABufferDirs(configured));
    }

    /**
     * Verifies every entry of a comma-separated S3A buffer directory list and returns the list to
     * configure. Paths are validated in full before anything is created so a rejected configuration
     * leaves no half-built directories behind, and each root gets a real write probe because
     * {@link File#canWrite()} cannot see read-only mounts, quotas or ACL denials.
     */
    static String verifyS3ABufferDirs(String configured) {
        return io.tapdata.connector.paimon.util.PaimonLocalDirectories.verifyS3ABufferDirs(configured);
    }

    /**
     * Test warehouse accessibility
     *
     * @return true if warehouse is accessible
     */
    public boolean testWarehouseAccess() {
        try {
            // Try to list databases
            catalog.listDatabases();
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Test write permission
     *
     * @return true if write permission is available
     */
    public boolean testWritePermission() {
        try {
            // Try to create a test database if it doesn't exist
            String testDb = config.getDatabase();
            try {
                catalog.getDatabase(testDb);
                // Database exists
            } catch (Catalog.DatabaseNotExistException e) {
                // Database does not exist, create it
                catalog.createDatabase(testDb, true);
            }
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Get table count in the database
     *
     * @return number of tables
     * @throws Exception if query fails
     */
    public int getTableCount() throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("getTableCount")) {
            return getTableCountAdmitted();
        }
    }

    private int getTableCountAdmitted() throws Exception {
        String database = config.getDatabase();

        // Check if database exists
        try {
            stopController.call("catalog getDatabase", () -> catalog.getDatabase(database));
        } catch (Catalog.DatabaseNotExistException e) {
            // Database does not exist
            return 0;
        }

        // Get all tables in database
        List<String> tables = stopController.call("catalog listTables", () -> catalog.listTables(database));
        return tables != null ? tables.size() : 0;
    }

    /**
     * Discover tables in Paimon
     *
     * @param tableNames list of table names to discover (null for all)
     * @return list of discovered tables
     * @throws Exception if discovery fails
     */
    public List<TapTable> discoverTables(List<String> tableNames) throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("discoverTables")) {
            return discoverTablesAdmitted(tableNames);
        }
    }

    private List<TapTable> discoverTablesAdmitted(List<String> tableNames) throws Exception {
        List<TapTable> tables = new ArrayList<>();
        String database = config.getDatabase();

        // Ensure database exists
        try {
            stopController.call("catalog getDatabase", () -> catalog.getDatabase(database));
        } catch (Catalog.DatabaseNotExistException e) {
            // Database does not exist
            return tables;
        }

        // Get all tables in database (M9: copy to mutable list before filtering)
        List<String> rawTables = stopController.call("catalog listTables", () -> catalog.listTables(database));
        List<String> allTables = rawTables == null ? new ArrayList<>() : new ArrayList<>(rawTables);

        // Filter tables if specific names provided
        if (tableNames != null && !tableNames.isEmpty()) {
            allTables.retainAll(tableNames);
        }

        // Load schema for each table
        for (String tableName : allTables) {
            try {
                Identifier identifier = Identifier.create(database, tableName);
                Table paimonTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));

                TapTable tapTable = convertToTapTable(tableName, paimonTable);
                tables.add(tapTable);
            } catch (PaimonStopController.FrozenException frozen) { throw frozen;
            } catch (Exception e) {
                // Skip tables that cannot be loaded
            }
        }

        return tables;
    }

    /**
     * Convert Paimon table to TapTable
     *
     * @param tableName   table name
     * @param paimonTable Paimon table
     * @return TapTable
     */
    private TapTable convertToTapTable(String tableName, Table paimonTable) {
        TapTable tapTable = new TapTable(tableName);

        // Convert fields
        List<DataField> fields = paimonTable.rowType().getFields();
        List<String> primaryKeys = paimonTable.primaryKeys();
        for (DataField field : fields) {
            TapField tapField = new TapField(field.name(), field.type().asSQLString().replace("NOT NULL", "").trim());
            tapField.setNullable(field.type().isNullable());
            if (primaryKeys.contains(field.name())) {
                tapField.setPrimaryKey(true);
                tapField.setPrimaryKeyPos(primaryKeys.indexOf(field.name()) + 1);
            }
            tapTable.add(tapField);
        }

        // Set primary keys
        if (primaryKeys != null && !primaryKeys.isEmpty()) {
            TapIndex tapIndex = new TapIndex().name("PRIMARY").unique(true).coreUnique(true).primary(true);
            tapIndex.setIndexFields(primaryKeys.stream().map(key -> new TapIndexField().name(key).fieldAsc(true)).collect(Collectors.toList()));
            tapTable.add(tapIndex);
        }

        return tapTable;
    }

    /**
     * Create table in Paimon
     *
     * @param tapTable table definition
     * @return true if created, false if already exists
     * @throws Exception if creation fails
     */
    public boolean createTable(TapTable tapTable) throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("createTable")) {
            return createTableInternal(tapTable);
        }
    }

    private boolean createTableInternal(TapTable tapTable) throws Exception {
        String database = config.getDatabase();
        String tableName = tapTable.getName();

        // Ensure database exists
        try {
            stopController.call("catalog getDatabase", () -> catalog.getDatabase(database));
        } catch (Catalog.DatabaseNotExistException e) {
            // Database does not exist, create it
            stopController.run("catalog createDatabase", () -> catalog.createDatabase(database, true));
        }

        Identifier identifier = Identifier.create(database, tableName);

        // Check if table already exists
        try {
            Table existingTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));
            if (existingTable instanceof FileStoreTable) {
                FileStoreTable existingFileStoreTable = requireWriteTable(identifier, existingTable);
                BucketMode existingMode = existingFileStoreTable.bucketMode();
                BucketMode configuredMode =
                        PaimonWriteSemanticContractResolver.deriveBucketMode(
                                existingFileStoreTable.schema(), resolveEffectiveBucket(tableName));

                if (existingMode != configuredMode) {
                    // Bucket mode mismatch is informational only. Paimon does not support changing
                    // the physical bucket model by recreating an already existing table here.
                    log.warn("Table {} already exists with Paimon bucket mode {}, but " +
                                    "effective config resolves to {}. Cannot switch bucket mode " +
                                    "for existing table. Using existing table configuration.",
                            tableName, existingMode, configuredMode);
                }
            }
            // Table exists, no need to recreate
            return false;
        } catch (Catalog.TableNotExistException e) {
            // Table does not exist, continue to create
        }

        // Build schema
        Schema.Builder schemaBuilder = Schema.newBuilder();

        // Set primary keys
        Collection<String> primaryKeys = tapTable.primaryKeys(true);
        boolean syntheticKey = usesSyntheticKey(tableName, primaryKeys);
        if (primaryKeys != null && !primaryKeys.isEmpty()) {
            if (syntheticKey) {
                schemaBuilder.primaryKey(Collections.singletonList(HASH_KEY));
            } else {
                schemaBuilder.primaryKey(new ArrayList<>(primaryKeys));
            }
        }

        // Add fields
        Map<String, TapField> fields = tapTable.getNameFieldMap();
        if (fields != null) {
            if (syntheticKey) {
                schemaBuilder.column(HASH_KEY, DataTypes.VARCHAR(HASH_KEY_COLUMN_LENGTH));
            }
            for (Map.Entry<String, TapField> entry : fields.entrySet()) {
                String fieldName = entry.getKey();
                TapField tapField = entry.getValue();
                DataType dataType = convertToPaimonDataType(tapField);
                schemaBuilder.column(fieldName, dataType);
            }
        }

        if (EmptyKit.isNotEmpty(config.getPartitionKey(tableName))) {
            schemaBuilder.partitionKeys(config.getPartitionKey(tableName));
        }

        // Resolve the Connector's first-class dynamic/postpone/fixed choice plus any later native
        // tableProperties.bucket override to Paimon's final bucket value. Paimon defines -1 as
        // dynamic, -2 as postpone, and positive values as fixed; PaimonConfig rejects every other
        // first-class combination instead of silently falling back. The generic tableProperties loop
        // below persists the same final override together with the remaining native options.
        // Sources: paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#BUCKET,
        // lines 100-112; paimon-common/src/main/java/org/apache/paimon/table/BucketMode.java,
        // lines 30-73; paimon-core/src/main/java/org/apache/paimon/KeyValueFileStore.java#bucketMode,
        // lines 100-109; and paimon-core/src/main/java/org/apache/paimon/AppendOnlyFileStore.java#bucketMode,
        // lines 73-75. Baseline: apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
        final int configuredBucket = config.resolveBucket(tableName);
        final List<LinkedHashMap<String, String>> tableProperties =
                config.getTableProperties(tableName);
        final int effectiveBucket = resolveEffectiveBucket(configuredBucket, tableProperties);
        schemaBuilder.option(
                CoreOptions.BUCKET.key(), Integer.toString(effectiveBucket));
        final String fileFormat = config.getFileFormat(tableName);
        if (EmptyKit.isNotBlank(fileFormat)) {
            // The final Schema is preflighted with Paimon's FileFormat provider discovery before
            // Catalog#createTable. Use the canonical option constant so first-class and
            // tableProperties values share the same final key.
            // Sources: paimon-core/src/main/java/org/apache/paimon/schema/
            // SchemaValidation.java#validateTableSchema, lines 160-162, and
            // paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#FILE_FORMAT, lines 229-238.
            // Baseline: apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
            schemaBuilder.option(
                    CoreOptions.FILE_FORMAT.key(), fileFormat);
        }
        final String compression = config.getCompression(tableName);
        if (EmptyKit.isNotBlank(compression)) {
            // Paimon 1.3.2 CoreOptions#fileCompression reads only FILE_COMPRESSION. Using the
            // canonical constant prevents the Connector field name "compression" from becoming an
            // unknown Schema option that Paimon silently ignores.
            // Source: paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#FILE_COMPRESSION,
            // lines 259-264, and #fileCompression, lines 2237-2240.
            // Baseline: apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
            schemaBuilder.option(
                    CoreOptions.FILE_COMPRESSION.key(), compression);
        }

        // ===== Performance Optimization Options =====

        // 1. Write buffer size - controls memory buffer for writes
        // Larger buffer = better performance but more memory usage
        if (config.getWriteBufferSize() != null && config.getWriteBufferSize() > 0) {
            schemaBuilder.option("write-buffer-size", config.getWriteBufferSize() + "mb");
        }

        if (Boolean.TRUE.equals(config.getDiskOverflowWrite())
                && config.getDiskMaxSize() != null && config.getDiskMaxSize() > 0) {
            schemaBuilder.option("write-buffer-spill.max-disk-size", config.getDiskMaxSize() + "gb");
        }

        // 2. Target file size - Paimon will try to create files of this size
        // Larger files = fewer files but slower compaction
        final Integer targetFileSize = config.getTargetFileSize(tableName);
        if (targetFileSize != null && targetFileSize > 0) {
            schemaBuilder.option("target-file-size", targetFileSize + "mb");
        }

        // 3. Compaction settings
        final Boolean enableAutoCompaction = config.getEnableAutoCompaction(tableName);
        if (enableAutoCompaction != null) {
            if (enableAutoCompaction) {
                // Enable full compaction for better query performance
                final Integer compactionIntervalMinutes =
                        config.getCompactionIntervalMinutes(tableName);
                if (compactionIntervalMinutes != null && compactionIntervalMinutes > 0) {
                    schemaBuilder.option(
                            "compaction.optimization-interval", compactionIntervalMinutes + "min");
                }

                // Compact small files more aggressively
                schemaBuilder.option("num-sorted-run.compaction-trigger", "30");
                schemaBuilder.option("num-sorted-run.stop-trigger", "2147483647");
            } else {
                // Disable auto compaction
                schemaBuilder.option("write-only", "true");
            }
        }

        // These are on-disk snapshot-expiration bounds, not an in-memory cache. The hard-coded
        // 2..5 / 30-minute window also bounds how long commit-user snapshot reconciliation and
        // streaming-read offsets can rely on old snapshots after a prolonged outage.
        schemaBuilder.option("snapshot.num-retained.min", "2");
        schemaBuilder.option("snapshot.num-retained.max", "5");
        schemaBuilder.option("snapshot.time-retained", "30min");

        // 5. Commit settings
        // Force compact on commit for better read performance
        schemaBuilder.option("commit.force-compact", "false");

        // 6. Scan settings for better read performance
        schemaBuilder.option("scan.plan-sort-partition", "true");

        // 7. Changelog settings for CDC scenarios
        schemaBuilder.option("changelog-producer.lookup-wait", "false"); // Don't wait for lookup

        if (EmptyKit.isNotEmpty(tableProperties)) {
            tableProperties.forEach(v -> {
                if (StringUtils.isEmpty(v.get("propKey"))
                    || StringUtils.isEmpty(v.get("propValue"))
                ) {
                    log.warn("tapdata paimon config error: {}", "key or value exists null in tableProperties");
                } else {
                    schemaBuilder.option(v.get("propKey"), v.get("propValue"));
                }
            });
        }
        if (syntheticKey) {
            schemaBuilder.option(PaimonSyntheticHashKey.VERSION_OPTION, PaimonSyntheticHashKey.VERSION);
        }
        Schema finalSchema = schemaBuilder.build();
        // Paimon 1.3.2 AbstractCatalog#createTable copies Catalog table-default options into
        // Schema#options with putIfAbsent immediately before creating the table. Mirror that exact
        // mutation order so the connector validates the same effective options, while preserving
        // explicit tableProperties overrides and rejecting before Catalog state is changed.
        // Sources: paimon-core/src/main/java/org/apache/paimon/catalog/
        // CatalogUtils.java#tableDefaultOptions, lines 99-101, and
        // AbstractCatalog.java#createTable/#copyTableDefaultOptions, lines 380-405 and 649-650.
        // Baseline: apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
        CatalogUtils.tableDefaultOptions(catalog.options())
                .forEach(finalSchema.options()::putIfAbsent);
        // 界面开关在属性合并后生效，避免 false 被原生默认 true 或自定义属性覆盖。
        log.info("Paimon write-buffer spill options for new table {}: spillable={}, maxDiskSize={}gb",
                identifier.getFullName(), PaimonWriteOptions.spillValue(config),
                Boolean.TRUE.equals(config.getDiskOverflowWrite()) ? config.getDiskMaxSize() : null);
        finalSchema.options().put(
                CoreOptions.WRITE_BUFFER_SPILLABLE.key(), PaimonWriteOptions.spillValue(config));
        PaimonWriteSemanticContractResolver.warnIgnoredFlinkSinkParallelism(
                identifier.getFullName(), finalSchema.options(), log);
        PaimonExpireMode.validate(identifier.getFullName(), finalSchema.options());
        PaimonWriteSemanticContractResolver.validateNewTable(
                identifier.getFullName(), finalSchema);

        // Create only after the final Paimon write contract has passed validation.
        final Schema schemaToCreate = finalSchema;
        stopController.run("catalog createTable", () -> catalog.createTable(identifier, schemaToCreate, false));

        // log schema builder variables
        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        log.info("Created table {} with schema: {}", identifier.getFullName(), gson.toJson(finalSchema));

        return true;
    }

    /**
     * Convert TapField to Paimon DataType
     *
     * @param tapField TapField
     * @return Paimon DataType
     */
    private DataType convertToPaimonDataType(TapField tapField) {
        return PaimonDataTypeConverter.toPaimonDataType(tapField);
    }

    public Integer getFieldFraction(String dataType) {
        return PaimonDataTypeConverter.getFieldFraction(dataType);
    }

    public Pair<Integer, Integer> getFieldPrecisionAndScale(String dataType) {
        return PaimonDataTypeConverter.getFieldPrecisionAndScale(dataType);
    }

    /**
     * Drop table from Paimon
     *
     * @param tableName table name
     * @throws Exception if drop fails
     */
    public void dropTable(String tableName) throws Exception {
        String database = config.getDatabase();
        String tableKey = database + "." + tableName;
        Identifier identifier = Identifier.create(database, tableName);

        try {
            runTableDdl(tableKey, tableName, () -> catalog.dropTable(identifier, true));
        } catch (Catalog.TableNotExistException e) {
            // Table does not exist, do nothing
        }
    }

    /**
     * Clear all data from table
     *
     * @param tableName table name
     * @throws Exception if clear fails
     */
    public void clearTable(String tableName) throws Exception {
        String database = config.getDatabase();
        String tableKey = database + "." + tableName;
        Identifier identifier = Identifier.create(database, tableName);

        try {
            // Enter the lifecycle gate before touching Catalog state. Native truncate keeps
            // partition keys, options, UUID and physical location intact.
            runTableDdl(tableKey, tableName, () -> {
                Table currentTable = requireWriteTable(identifier,
                        stopController.call("catalog getTable", () -> catalog.getTable(identifier)));
                PaimonStopResources.Scope ddlScope = stopResources.scope("DDL committer " + tableKey, stopController);
                BatchTableCommit commit;
                PaimonNativeCommitterClose commitClose;
                try {
                    commit = ddlScope.create("allocate DDL committer", () -> currentTable.newBatchWriteBuilder().newCommit());
                    commitClose = new PaimonNativeCommitterClose(commit, ddlScope);
                    ddlScope.recovery(() -> {
                        commitClose.close();
                        stopController.checkAction("publish DDL committer close proof");
                        ddlScope.completed();
                    });
                }
                catch (Exception | Error allocation) {
                    if (ddlScope.hasResources()) { ddlScope.retain(allocation); } else { ddlScope.completed(); }
                    throw allocation;
                }
                Throwable actionFailure = null;
                try {
                    stopController.run("truncate snapshot", commit::truncateTable);
                } catch (Throwable failure) {
                    actionFailure = failure;
                } finally {
                    // truncate 本身不调度维护；关闭仍采用相同的原生主任务退出屏障。
                    try { commitClose.close();
                        stopController.checkAction("publish DDL committer close proof"); ddlScope.completed(); }
                    catch (Throwable closeFailure) {
                        ddlScope.retain(closeFailure);
                        unsafeResourceOwners.add(tableKey);
                        actionFailure = appendFailure(actionFailure, closeFailure);
                    }
                }
                if (actionFailure != null) { rethrow(actionFailure); }

            });
        } catch (Catalog.TableNotExistException e) {
            // Table does not exist, nothing to clear
        }
    }

    private void runTableDdl(String tableKey, String tableName, TableDdlAction action)
            throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("DDL")) {
            throwIfStickyWriteFailure();
            List<PaimonMicroBatchCoordinator.CallbackReservation> ready = new ArrayList<>();
            Throwable ddlFailure = null;
            boolean drainSucceeded = false;
            // 释放必须有正向结果；drain 失败时 Context 仍归 Service 管理，不能交出 owner。
            boolean releasePhysicalOwner = false;
            PaimonTableWriteContext detachedContext = null;
            Object lock = commitLocks.computeIfAbsent(tableKey, key -> new Object());
            synchronized (lock) {
                if (!drainingTables.add(tableKey)) {
                    throw new IllegalStateException("Table DDL is already in progress for " + tableKey);
                }
                try {
                    ready.addAll(flushTableLocked(tableKey, "DDL", false));
                    drainSucceeded = true;
                    detachedContext = tableWriteContexts.remove(tableKey);
                    if (detachedContext == null) {
                        // 无本地 Context 的 DDL 仍会修改同一物理表；必须与其他 Service 的
                        // writer 共用 owner 准入。临时 truncate 也走原生 snapshot 提交路径。
                        // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/table/sink/TableCommitImpl.java#L174
                        Table ddlTable;
                        try { ddlTable = stopController.call("catalog getTable", () -> catalog.getTable(Identifier.create(config.getDatabase(), tableName))); }
                        catch (Catalog.TableNotExistException absent) { return; }
                        if (!(ddlTable instanceof FileStoreTable)) {
                            throw new IllegalArgumentException(
                                    "Only FileStoreTable supports DDL for " + tableKey);
                        }
                        // drop 不创建 committer；truncate 在 action 内校验原生选项后再创建。
                        registerPhysicalTableOwner(tableKey, (FileStoreTable) ddlTable);
                        releasePhysicalOwner = true;
                    } else {
                        // Required #1 (Round 2): Track detached DDL context until close finishes so
                        // a concurrent STOP broadcast can cancel its in-flight compaction immediately.
                        closingContexts.add(detachedContext);
                        if (stopCompactionBroadcasted.get() || stopController.isStarted()) {
                            detachedContext.requestStopCompactionCancellation(serviceStopCancelToken);
                        }
                        try {
                            detachedContext.close();
                        } finally {
                            closingContexts.remove(detachedContext);
                            releasePhysicalOwner = detachedContext.cleanupComplete();
                            if (!releasePhysicalOwner) {
                                unsafeResourceOwners.add(tableKey);
                                tableWriteContexts.put(tableKey, detachedContext);
                            }
                        }
                        if (!releasePhysicalOwner) {
                            throw new IllegalStateException(
                                    "Paimon writer cleanup incomplete before DDL for " + tableKey);
                        }
                    }
                    stopController.run("DDL action", action::run);
                } catch (Exception | Error failure) {
                    ddlFailure = failure;
                    recordStickyFailure(failure);
                } finally {
                    invalidateTableDerivedCaches(tableName);
                    try {
                        if (releasePhysicalOwner && !unsafeResourceOwners.contains(tableKey)
                                && !stopController.isRetained() && !stopController.expired()) {
                            unregisterPhysicalTableOwner(tableKey);
                        }
                    } catch (Exception | Error cleanupFailure) {
                        ddlFailure = appendFailure(ddlFailure, cleanupFailure);
                    }
                    try {
                        if (drainSucceeded && !stopController.isRetained() && !stopController.expired()) {
                            microBatchCoordinator.clearWriterDerivedStateAfterDdl(tableKey);
                        }
                    } catch (Exception | Error cleanupFailure) {
                        ddlFailure = appendFailure(ddlFailure, cleanupFailure);
                    }
                    // H2: Only remove DynamicIngressGuard when no writer is currently active on it.
                    DynamicIngressGuard existingGuard = dynamicSourceIngressGuards.get(tableKey);
                    if (existingGuard != null) {
                        synchronized (existingGuard) {
                            if (!existingGuard.active) {
                                dynamicSourceIngressGuards.remove(tableKey, existingGuard);
                            }
                        }
                    }
                    // H4: Always release drainingTables even if stopController expired mid-finally.
                    drainingTables.remove(tableKey);
                }
            }
            if (drainSucceeded && !stopController.isRetained() && !stopController.expired()) {
                executeCallbacks(ready, false);
            }
            asyncCommitScheduler.stateChanged();
            if (ddlFailure != null) {
                rethrow(ddlFailure);
            }
        }
    }

    /**
     * Invalidate Connector-owned metadata derived from one logical table generation.
     *
     * <p>Paimon 1.3.2 {@code CachingCatalog#dropTable} invalidates Paimon's own table and
     * partition caches after a successful drop. Connector policy additionally invalidates these
     * source primary-key and synthetic-hash caches after every DDL attempt, including failures,
     * so a later table generation cannot reuse stale source primary keys.
     * This helper runs inside the existing per-table lifecycle lock.
     *
     * <p>Source: {@code paimon-core/src/main/java/org/apache/paimon/catalog/
     * CachingCatalog.java#dropTable}, lines 185-197. Baseline:
     * {@code apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e}.
     */
    private void invalidateTableDerivedCaches(String tableName) {
        computeHashKey.remove(tableName);
        primaryKeyMap.remove(tableName);
    }

    /** Clear the same Connector-owned derived-cache set during whole-service cleanup. */
    private void clearAllTableDerivedCaches() {
        computeHashKey.clear();
        primaryKeyMap.clear();
    }

    @FunctionalInterface
    private interface TableDdlAction {
        void run() throws Exception;
    }

    /**
     * Create index on table
     * Note: Paimon doesn't support traditional indexes, but we can log the request
     *
     * @param table     table definition
     * @param indexList list of indexes to create
     */
    public void createIndex(TapTable table, List<TapIndex> indexList) {
        // Paimon doesn't support traditional indexes
        // Primary keys are already handled during table creation
        // This method is a no-op but required by the interface
    }

    /**
     * Write records to Paimon table using stream write
     *
     * @param recordEvents list of record events
     * @param table        target table
     * @return write result
     * @throws Exception if write fails
     */
    public WriteListResult<TapRecordEvent> writeRecords(List<TapRecordEvent> recordEvents,
                                                TapTable table,
                                                TapConnectorContext connectorContext) throws Exception {
        throwIfConcurrentIngressStickyFailure();
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("writeRecords")) {
            if (recordEvents == null || recordEvents.isEmpty()) {
                return new WriteListResult<>();
            }
            DmlMetadata metadata;
            try {
                metadata = validateDmlMetadata(recordEvents);
            } catch (PaimonFatalWriteException failure) {
                recordStickyFailure(failure);
                throw failure;
            }
            String tableName = table.getName();
            String tableKey = config.getDatabase() + "." + tableName;
            DynamicIngressGuard ingressGuard = dynamicSourceIngressGuard(tableKey, tableName);
            beginSourceIngress(ingressGuard, "writeRecords", tableKey);
            boolean successful = false;
            try {
                WriteListResult<TapRecordEvent> result =
                        writeRecordsWithStreamWriteInternal(
                                recordEvents, table, connectorContext, metadata);
                successful = true;
                return result;
            } finally {
                endSourceIngress(ingressGuard, successful);
            }
        }
    }

    /**
     * Resolve the effective native bucket option after applying the same tableProperties precedence
     * used by new-table Schema construction.
     *
     * <p>The Connector always writes a first-class bucket value, so Catalog table defaults cannot
     * override it. A later explicit {@code tableProperties.bucket} entry wins, matching repeated
     * {@link Schema.Builder#option(String, String)} calls.
     *
     * <p>Sources: {@code paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#BUCKET},
     * lines 100-112, and {@code paimon-api/src/main/java/org/apache/paimon/schema/
     * Schema.java#Builder.option}, lines 367-376. Baseline:
     * {@code apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e}.
     */
    private int resolveEffectiveBucket(String tableName) {
        final int configuredBucket = config.resolveBucket(tableName);
        final List<LinkedHashMap<String, String>> tableProperties =
                config.getTableProperties(tableName);
        return resolveEffectiveBucket(configuredBucket, tableProperties);
    }

    private int resolveEffectiveBucket(
            int configuredBucket, List<LinkedHashMap<String, String>> tableProperties) {
        Map<String, String> bucketOption = new HashMap<>();
        bucketOption.put(
                CoreOptions.BUCKET.key(), Integer.toString(configuredBucket));
        if (EmptyKit.isNotEmpty(tableProperties)) {
            for (Map<String, String> property : tableProperties) {
                if (CoreOptions.BUCKET.key().equals(property.get("propKey"))
                        && StringUtils.isNotEmpty(property.get("propValue"))) {
                    bucketOption.put(CoreOptions.BUCKET.key(), property.get("propValue"));
                }
            }
        }
        return CoreOptions.fromMap(bucketOption).bucket();
    }

    public void afterInitialSync(TapConnectorContext connectorContext, TapTable tapTable) throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("afterInitialSync")) {
            String tableName = tapTable.getName();
            String database = config.getDatabase();
            String tableKey = database + "." + tableName;
            DynamicIngressGuard ingressGuard = dynamicSourceIngressGuard(tableKey, tableName);
            beginSourceIngress(ingressGuard, "afterInitialSync", tableKey);
            boolean successful = false;
            List<PaimonMicroBatchCoordinator.CallbackReservation> readyCallbacks = new ArrayList<>();
            try {
                bindTaskState(connectorContext);
                Identifier identifier = Identifier.create(database, tableName);
                Object lock = commitLocks.computeIfAbsent(tableKey, k -> new Object());
                synchronized (lock) {
                    cacheSourceDerivedState(tableName, tapTable);
                    PaimonTableWriteContext writeContext =
                            getOrCreateTableWriteContext(tableKey, tableName, identifier, connectorContext);
                    if (writeContext.hasPendingCommit()) {
                        readyCallbacks.addAll(confirmPendingCommitLocked(writeContext, tableKey, "initial-pending"));
                    } else {
                        // afterInitialSync is a per-table completion boundary. Preserve the
                        // existing forced commit even when this table received no rows.
                        readyCallbacks.addAll(commitTableLocked(writeContext, tableKey, "initial"));
                    }
                }
                // H3: Execute any heartbeat callbacks reserved by the initial-sync commit so source lanes never stall.
                executeCallbacks(readyCallbacks, false);
                successful = true;
            } catch (Exception | Error failure) {
                recordStickyFailure(failure);
                throw failure;
            } finally {
                endSourceIngress(ingressGuard, successful);
            }
            asyncCommitScheduler.stateChanged();
        }
    }

    /**
     * Internal implementation of stream write with retry support
     *
     * @param recordEvents list of record events
     * @param table        target table
     * @return write result
     * @throws Exception if write fails
     */
    private WriteListResult<TapRecordEvent> writeRecordsWithStreamWriteInternal(
            List<TapRecordEvent> recordEvents,
            TapTable table,
            TapConnectorContext connectorContext,
            DmlMetadata metadata) throws Exception {
        throwIfStickyWriteFailure();
        bindTaskState(connectorContext);
        connectorContext.configContext();
        activeConnectorContext = connectorContext;
        Log currentLog = connectorContext.getLog();
        String database = config.getDatabase();
        String tableName = table.getName();
        String tableKey = database + "." + tableName;
        WriteListResult<TapRecordEvent> result = new WriteListResult<>();
        Identifier identifier = Identifier.create(database, tableName);
        List<PaimonMicroBatchCoordinator.CallbackReservation> readyCallbacks = new ArrayList<>();
        Throwable lockedFailure = null;
        Object lock = commitLocks.computeIfAbsent(tableKey, k -> new Object());
        synchronized (lock) {
            boolean writerIngressStarted = false;
            PaimonTableWriteContext activeWriteContext = null;
            try {
                // Re-check sticky fence after acquiring the per-table lock so a concurrent failure
                // cannot be bypassed while waiting for the lock.
                throwIfStickyWriteFailure();
                PaimonTableWriteContext writeContext = tableWriteContexts.get(tableKey);
                if (writeContext != null && writeContext.hasPendingCommit()) {
                    readyCallbacks.addAll(confirmPendingCommitLocked(
                            writeContext, tableKey, "pending-retry"));
                }
                cacheSourceDerivedState(tableName, table);
                // Critical #3: Load Table under commitLock (table-generation boundary) so a
                // concurrent drop/recreate can never hand a dropped Table generation to writer creation.
                DmlBatchPreflight preflight =
                        resolveAndValidateDmlBatch(tableKey, identifier, table, recordEvents);
                if (writeContext == null) {
                    writeContext = getOrCreateTableWriteContext(
                            tableKey,
                            tableName,
                            identifier,
                            connectorContext,
                            preflight.fileStoreTable,
                            preflight.writeSemanticContract);
                }
                activeWriteContext = writeContext;
                writerIngressStarted = true;
                PaimonWriteSemanticContract contract = writeContext.writeSemanticContract();
                boolean useHashKey = Boolean.TRUE.equals(computeHashKey.get(tableName));
                Collection<String> hashKeyCols = useHashKey ? primaryKeyMap.get(tableName) : null;
                Boolean enablePkUpdate = config.getEnablePrimaryKeyUpdate(tableName);
                int writtenEvents = 0;
                for (TapRecordEvent event : recordEvents) {
                    if (event instanceof TapInsertRecordEvent) {
                        handleStreamInsert((TapInsertRecordEvent) event, writeContext, contract,
                                useHashKey, hashKeyCols, table, currentLog);
                        result.incrementInserted(1);
                        writtenEvents++;
                    } else if (event instanceof TapUpdateRecordEvent) {
                        handleStreamUpdate((TapUpdateRecordEvent) event, writeContext, contract,
                                useHashKey, hashKeyCols, enablePkUpdate, table, currentLog);
                        result.incrementModified(1);
                        writtenEvents++;
                    } else if (event instanceof TapDeleteRecordEvent) {
                        handleStreamDelete((TapDeleteRecordEvent) event, writeContext, contract,
                                useHashKey, hashKeyCols, table, currentLog);
                        result.incrementRemove(1);
                        writtenEvents++;
                    }
                }

                if (writtenEvents > 0) {
                    if (metadata.cdc) {
                        PaimonMicroBatchCoordinator.BatchDecision decision =
                                microBatchCoordinator.acceptCdc(
                                        tableKey,
                                        writtenEvents,
                                        metadata.sourceLanes,
                                        clock.getAsLong());
                        if (decision.shouldCommit()) {
                            readyCallbacks.addAll(commitTableLocked(
                                    writeContext,
                                    tableKey,
                                    decision.shouldCommitBySize() ? "size" : "time"));
                        }
                    } else {
                        microBatchCoordinator.acceptInitial(tableKey, writtenEvents);
                    }
                }
            } catch (Exception | Error failure) {
                // Critical #4: Poison activeWriteContext and publish stickyWriteFailure INSIDE
                // synchronized(lock) BEFORE releasing the table lock so a waiting scheduler task
                // can never acquire the lock in between and commit a half-written batch!
                if (writerIngressStarted && activeWriteContext != null) {
                    activeWriteContext.markFailed();
                }
                if (failure instanceof PaimonDynamicBucketPollutedException
                        || failure instanceof PaimonFatalWriteException
                        || failure instanceof Error
                        || writerIngressStarted) {
                    recordStickyFailure(failure);
                }
                lockedFailure = failure;
            }
        }
        if (lockedFailure != null) {
            if (!readyCallbacks.isEmpty() && stickyWriteFailure.get() == null) {
                // H3: Pending commit succeeded before DML preflight rejected the new batch; execute outside lock.
                try {
                    executeCallbacks(readyCallbacks, false);
                } catch (Throwable callbackFailure) {
                    PaimonFailures.append(lockedFailure, callbackFailure);
                }
            }
            if (lockedFailure instanceof Error) {
                throw (Error) lockedFailure;
            }
            throw (Exception) lockedFailure;
        }

        executeCallbacks(readyCallbacks, false);
        asyncCommitScheduler.stateChanged();
        return result;
    }

    private DmlMetadata validateDmlMetadata(List<TapRecordEvent> recordEvents) {
        Boolean cdc = null;
        Set<String> sourceLanes = new LinkedHashSet<>();
        for (TapRecordEvent event : recordEvents) {
            Map<String, Object> info = event.getInfo();
            Object rawStage = info == null ? null : info.get(TapRecordEvent.INFO_KEY_SYNC_STAGE);
            String stage = normalizeSyncStage(rawStage);
            boolean eventCdc = "CDC".equals(stage);
            if (cdc != null && cdc != eventCdc) {
                throw new PaimonFatalWriteException(
                        "Mixed INITIAL_SYNC and CDC events are not allowed in one Paimon batch");
            }
            cdc = eventCdc;
            if (!eventCdc) {
                continue;
            }

            Object nodeIds = info.get(TapCallbackOffset.KEY_NODE_IDS);
            String sourceLane = firstSourceLane(nodeIds, "CDC DML");
            sourceLanes.add(sourceLane);
            Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
            if (streamOffset != null) {
                if (!(info.get(TapCallbackOffset.KEY_SOURCE_TIME) instanceof Long)) {
                    throw new PaimonFatalWriteException(
                            "Offset-bearing CDC DML requires a Long sourceTime");
                }
                if (flushOffsetCallback == null) {
                    throw new PaimonFatalWriteException(
                            "Offset-bearing CDC DML requires flushOffsetCallback before writing");
                }
            }
        }
        return new DmlMetadata(Boolean.TRUE.equals(cdc), sourceLanes);
    }

    private static String normalizeSyncStage(Object rawStage) {
        return normalizeSyncStage(rawStage, "Paimon DML");
    }

    private static String normalizeSyncStage(Object rawStage, String payloadType) {
        String stage;
        if (rawStage instanceof String) {
            stage = (String) rawStage;
        } else if (rawStage instanceof Enum) {
            stage = ((Enum<?>) rawStage).name();
        } else {
            throw new PaimonFatalWriteException(
                    payloadType + " syncStage must be INITIAL_SYNC or CDC");
        }
        if (!"INITIAL_SYNC".equals(stage) && !"CDC".equals(stage)) {
            throw new PaimonFatalWriteException(
                    payloadType + " syncStage must be INITIAL_SYNC or CDC: " + stage);
        }
        return stage;
    }

    private static String firstSourceLane(Object nodeIds, String payloadType) {
        if (!(nodeIds instanceof List) || ((List<?>) nodeIds).isEmpty()) {
            throw new PaimonFatalWriteException(
                    payloadType + " requires a non-empty nodeIds list");
        }
        Object first = ((List<?>) nodeIds).get(0);
        if (!(first instanceof String) || StringUtils.isBlank((String) first)) {
            throw new PaimonFatalWriteException(
                    payloadType + " requires a non-blank nodeIds[0]");
        }
        return (String) first;
    }

    public void processHeartbeat(HeartbeatEvent heartbeat) throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("heartbeat")) {
            try {
                if (heartbeat == null) {
                    throw new PaimonFatalWriteException("Paimon Heartbeat must not be null");
                }
                Map<String, Object> info = heartbeat.getInfo();
                Object rawStage = info == null
                        ? null
                        : info.get(TapCallbackOffset.KEY_SYNC_STAGE);
                String stage = normalizeSyncStage(rawStage, "Paimon Heartbeat");
                if ("INITIAL_SYNC".equals(stage)) {
                    return;
                }
                if (flushOffsetCallback == null) {
                    throw new PaimonFatalWriteException(
                            "CDC Heartbeat requires flushOffsetCallback");
                }
                Object streamOffset = info.get(TapCallbackOffset.KEY_STREAM_OFFSET);
                if (streamOffset == null) {
                    throw new PaimonFatalWriteException(
                            "CDC Heartbeat requires streamOffset");
                }
                Object sourceTime = info.get(TapCallbackOffset.KEY_SOURCE_TIME);
                if (!(sourceTime instanceof Long)) {
                    throw new PaimonFatalWriteException(
                            "CDC Heartbeat requires a Long sourceTime");
                }
                Object nodeIds = info.get(TapCallbackOffset.KEY_NODE_IDS);
                String sourceLane = firstSourceLane(nodeIds, "CDC Heartbeat");
                TapCallbackOffset payload = new TapCallbackOffset()
                        .streamOffset(streamOffset)
                        .syncStage("CDC")
                        .sourceTime((Long) sourceTime)
                        .nodeIds(nodeIds);
                payload.put(TapCallbackOffset.KEY_EVENT_TIME, heartbeat.getReferenceTime());
                PaimonMicroBatchCoordinator.CallbackReservation reservation =
                        microBatchCoordinator.registerHeartbeat(sourceLane, payload);
                if (reservation != null) {
                    executeCallbacks(Collections.singletonList(reservation), false);
                }
            } catch (PaimonFatalWriteException failure) {
                recordStickyFailure(failure);
                throw failure;
            }
        }
    }

    private List<PaimonMicroBatchCoordinator.CallbackReservation> commitTableLocked(
            PaimonTableWriteContext writeContext, String tableKey, String trigger) throws Exception {
        return commitTableLocked(writeContext, tableKey, trigger, false);
    }

    private List<PaimonMicroBatchCoordinator.CallbackReservation> commitTableLocked(
            PaimonTableWriteContext writeContext,
            String tableKey,
            String trigger,
            boolean uninterruptibleCleanup) throws Exception {
        PaimonMicroBatchCoordinator.CommitTarget target =
                microBatchCoordinator.captureCommitTarget(tableKey);
        return commitOrConfirmLocked(
                writeContext, target, true, trigger, uninterruptibleCleanup);
    }

    private List<PaimonMicroBatchCoordinator.CallbackReservation> confirmPendingCommitLocked(
            PaimonTableWriteContext writeContext, String tableKey, String trigger) throws Exception {
        return confirmPendingCommitLocked(writeContext, tableKey, trigger, false);
    }

    private List<PaimonMicroBatchCoordinator.CallbackReservation> confirmPendingCommitLocked(
            PaimonTableWriteContext writeContext,
            String tableKey,
            String trigger,
            boolean uninterruptibleCleanup) throws Exception {
        if (!writeContext.hasPendingCommit()) {
            return Collections.emptyList();
        }
        PaimonMicroBatchCoordinator.CommitTarget target =
                microBatchCoordinator.pendingCommitTarget(tableKey);
        if (target == null) {
            target = microBatchCoordinator.captureCommitTarget(tableKey);
            microBatchCoordinator.markPendingCommit(target);
        }
        return commitOrConfirmLocked(
                writeContext, target, false, trigger, uninterruptibleCleanup);
    }

    private List<PaimonMicroBatchCoordinator.CallbackReservation> commitOrConfirmLocked(
            PaimonTableWriteContext writeContext,
            PaimonMicroBatchCoordinator.CommitTarget target,
            boolean newCommit,
            String trigger,
            boolean uninterruptibleCleanup) throws Exception {
        stopController.checkAction("business commit attempt");
        long startedAt = clock.getAsLong();
        try {
            if (newCommit) {
                if (STOP_DRAIN_TRIGGER.equals(trigger)) {
                    writeContext.commitForStop();
                } else {
                    writeContext.commit();
                }
            } else {
                writeContext.retryPendingCommit();
            }
            return publishSuccessfulCommit(target, trigger, startedAt);
        } catch (Error failure) {
            recordStickyFailure(failure);
            throw failure;
        } catch (Exception firstFailure) {
            if (!writeContext.hasPendingCommit()) {
                Exception failure = firstFailure;
                if (newCommit && lifecycle.state() == PaimonServiceLifecycle.State.RUNNING
                        && PaimonCompactionExecutor.isNativeCompactionFailure(firstFailure)) {
                    failure = new TapCodeException(PDKExCode_10.TASK_RETRY_ONLY, firstFailure);
                }
                recordStickyFailure(failure);
                throw failure;
            }
            microBatchCoordinator.markPendingCommit(target);
            int retry = 1;
            while (retry <= COMMIT_RETRY_LIMIT) {
                try {
                    stopController.checkAction("commit retry");
                    while (true) {
                        try {
                            stopController.run("commit retry wait", retryWaiter::awaitRetry);
                            break;
                        } catch (InterruptedException interrupted) {
                            if (!uninterruptibleCleanup) {
                                Thread.currentThread().interrupt();
                                PaimonFailures.append(interrupted, firstFailure);
                                recordStickyFailure(interrupted);
                                throw interrupted;
                            }
                            cleanupInterruption.compareAndSet(null, interrupted);
                            if (Thread.currentThread() == stopController.worker) {
                                stopController.workerInterrupted = true;
                            }
                            Thread.interrupted();
                        }
                    }
                    if (!writeContext.hasPendingCommit()) {
                        IllegalStateException missingPending = new IllegalStateException(
                                "Paimon pending commit disappeared before confirmation for " + target.tableKey());
                        PaimonFailures.append(firstFailure, missingPending);
                        break;
                    }
                    writeContext.retryPendingCommit();
                    return publishSuccessfulCommit(target, trigger + "-retry-" + retry, startedAt);
                } catch (PaimonStopController.FrozenException frozen) {
                    PaimonFailures.append(frozen, firstFailure);
                    recordStickyFailure(frozen);
                    throw frozen;
                } catch (InterruptedException interrupted) {
                    if (!uninterruptibleCleanup) {
                        Thread.currentThread().interrupt();
                    }
                    PaimonFailures.append(interrupted, firstFailure);
                    recordStickyFailure(interrupted);
                    throw interrupted;
                } catch (Error retryFailure) {
                    PaimonFailures.append(retryFailure, firstFailure);
                    recordStickyFailure(retryFailure);
                    throw retryFailure;
                } catch (Exception retryFailure) {
                    PaimonFailures.append(firstFailure, retryFailure);
                    retry++;
                }
            }
            recordStickyFailure(firstFailure);
            throw firstFailure;
        }
    }

    private List<PaimonMicroBatchCoordinator.CallbackReservation> publishSuccessfulCommit(
            PaimonMicroBatchCoordinator.CommitTarget target, String trigger, long startedAt) {
        long completedAt = clock.getAsLong();
        getAsyncCommitLog().debug(
                "Committed Paimon table {} trigger={} records={} generation={} durationMs={}",
                target.tableKey(),
                trigger,
                target.bufferedRecordCount(),
                target.acceptedGeneration(),
                Math.max(0L, completedAt - startedAt));
        stopController.checkAction("publish business commit");
        return microBatchCoordinator.publishCommit(target, completedAt, stopController);
    }

    private void executeCallbacks(
            Collection<PaimonMicroBatchCoordinator.CallbackReservation> reservations,
            boolean stopDrain) throws Exception {
        Deque<PaimonMicroBatchCoordinator.CallbackReservation> ready =
                new ArrayDeque<>(reservations);
        while (!ready.isEmpty()) {
            PaimonMicroBatchCoordinator.CallbackReservation reservation = ready.removeFirst();
            synchronized (callbackExecutionLock) {
                stopController.checkAction("admit offset callback");
                PaimonStopController stopOperation = stopDrain ? closeOperation : null;
                PaimonServiceLifecycle.ConsumerPermit permit = lifecycle.tryStartConsumer(
                        stopDrain,
                        // 最终 Compaction 阶段不能再开始业务 offset callback。
                        () -> stopOperation == null || !stopOperation.businessDrained,
                        () -> {
                            if (!microBatchCoordinator.markConsumerStarted(reservation)) {
                                throw new IllegalStateException(
                                        "Paimon callback reservation is no longer active");
                            }
                        });
                if (permit == null) {
                    return;
                }
                try (PaimonServiceLifecycle.ConsumerPermit ignored = permit) {
                    try {
                        Consumer<Object> callback = flushOffsetCallback;
                        if (callback == null) {
                            throw new IllegalStateException(
                                    "flushOffsetCallback is unavailable for a ready CDC Heartbeat");
                        }
                        stopController.run("offset callback", () -> callback.accept(reservation.payload()));
                        stopController.checkAction("publish offset callback completion");
                        PaimonMicroBatchCoordinator.CallbackReservation next =
                                microBatchCoordinator.completeCallback(reservation, stopController);
                        if (next != null) {
                            ready.addFirst(next);
                        }
                    } catch (Throwable callbackFailure) {
                        microBatchCoordinator.failCallback(reservation);
                        recordStickyFailure(callbackFailure);
                        rethrow(callbackFailure);
                    }
                }
            }
        }
    }

    private void flushScheduledTable(String tableKey) throws Exception {
        try {
            try (PaimonServiceLifecycle.Ingress ignored = enterIngress("scheduler")) {
                List<PaimonMicroBatchCoordinator.CallbackReservation> ready =
                        Collections.emptyList();
                Object lock = commitLocks.computeIfAbsent(tableKey, key -> new Object());
                synchronized (lock) {
                    throwIfStickyWriteFailure();
                    if (microBatchCoordinator.isDue(tableKey, clock.getAsLong())) {
                        ready = flushTableLocked(tableKey, "scheduler", false);
                    }
                }
                executeCallbacks(ready, false);
            }
        } catch (ServiceStoppingException stopping) {
            // C2: Only ignore normal shutdown ingress rejection; never swallow real IllegalStateException.
            return;
        }
    }

    private void recordStickyFailure(Throwable failure) {
        if (failure == null) {
            return;
        }
        stickyWriteFailure.compareAndSet(null, failure);
        lifecycle.fail(stickyWriteFailure.get());
    }

    private static void rethrow(Throwable failure) throws Exception {
        if (failure instanceof Exception) {
            throw (Exception) failure;
        }
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        throw new IllegalStateException("Paimon service failed", failure);
    }

    private void cleanupAfterInitializationFailure(Throwable primary) {
        try {
            close();
        } catch (Throwable cleanupFailure) {
            if (cleanupFailure != primary) { PaimonFailures.append(primary, cleanupFailure); }
        } finally {
            if (!stopController.isRetained()) { flushOffsetCallback = null; }
        }
    }

    private static final class DmlMetadata {
        private final boolean cdc;
        private final Set<String> sourceLanes;

        private DmlMetadata(boolean cdc, Set<String> sourceLanes) {
            this.cdc = cdc;
            this.sourceLanes = Collections.unmodifiableSet(new LinkedHashSet<>(sourceLanes));
        }
    }

    @FunctionalInterface
    interface RetryWaiter {
        RetryWaiter INTERRUPTIBLE_ONE_SECOND = () -> TimeUnit.SECONDS.sleep(1L);

        void awaitRetry() throws InterruptedException;
    }

    /**
     * Cache source metadata used by the connector's synthetic-key path.
     *
     * <p>The caller holds the same per-table lifecycle lock as {@link #runTableDdl}. Keeping
     * population under that lock prevents an ingress waiting behind DDL from publishing metadata
     * for the old table generation after the DDL finally block has invalidated it.
     */
    private void cacheSourceDerivedState(String tableName, TapTable table) {
        Collection<String> primaryKeys = table.primaryKeys(true);
        boolean generate = computeHashKey.computeIfAbsent(tableName,
                ignored -> usesSyntheticKey(tableName, primaryKeys));
        primaryKeyMap.computeIfAbsent(tableName, ignored -> {
            if (!generate) {
                return primaryKeys;
            }
            // TapTable may return an unordered collection of logical keys. Choose the same field
            // order on every writer restart, regardless of the source metadata's iteration order.
            List<String> ordered = new ArrayList<>(primaryKeys);
            Collections.sort(ordered);
            return Collections.unmodifiableList(ordered);
        });
    }

    private boolean usesSyntheticKey(String tableName, Collection<String> primaryKeys) {
        return Boolean.TRUE.equals(config.getHashKey(tableName))
                && primaryKeys != null && primaryKeys.size() > HASH_KEY_PRIMARY_KEY_THRESHOLD;
    }

    private void validateHashKeyEncoding(String tableKey, String tableName, FileStoreTable target) {
        String version = target.options().get(PaimonSyntheticHashKey.VERSION_OPTION);
        boolean generate = Boolean.TRUE.equals(computeHashKey.get(tableName));
        if (generate && target.primaryKeys().contains(HASH_KEY)
                && !PaimonSyntheticHashKey.VERSION.equals(version)) {
            // Deduplicate merges records by their physical key. Changing encoders on a populated
            // table would orphan old keys on UPDATE/DELETE.
            // https://paimon.apache.org/docs/1.3/primary-key-table/merge-engine/overview/#deduplicate
            throw new PaimonFatalWriteException("Unsupported synthetic hash-key encoding for " + tableKey
                    + ". Rebuild the target from source or migrate its stored keys before resuming writes.");
        }
        if (version != null && !generate) {
            throw new PaimonFatalWriteException("Target " + tableKey
                    + " requires synthetic hash keys. Check hashKey and the source primary-key fields.");
        }
    }

    /**
     * Clean up all cached resources including writers, commits, and catalog.
     * Material cleanup failures are aggregated instead of being downgraded to log-only success.
     */
    private PaimonTableWriteContext getOrCreateTableWriteContext(
            String tableKey,
            String tableName,
            Identifier identifier,
            TapConnectorContext connectorContext) throws Exception {
        return getOrCreateTableWriteContext(
                tableKey, tableName, identifier, connectorContext, null, null);
    }

    private PaimonTableWriteContext getOrCreateTableWriteContext(
            String tableKey,
            String tableName,
            Identifier identifier,
            TapConnectorContext connectorContext,
            FileStoreTable preResolvedTable,
            PaimonWriteSemanticContract preResolvedContract) throws Exception {
        Object lifecycleLock = commitLocks.computeIfAbsent(tableKey, ignored -> new Object());
        synchronized (lifecycleLock) {
            if (drainingTables.contains(tableKey)) {
                throw new IllegalStateException("Paimon table is draining for DDL: " + tableKey);
            }
            PaimonTableWriteContext existing = tableWriteContexts.get(tableKey);
            if (existing != null) { return existing; }
            Table table =
                    preResolvedTable == null
                            ? stopController.call("catalog getTable", () -> catalog.getTable(identifier))
                            : preResolvedTable;
            if (!(table instanceof FileStoreTable)) {
                throw new IllegalArgumentException(
                        "Only FileStoreTable supports connector writes for " + tableKey);
            }
            FileStoreTable target = requireWriteTable(identifier, table);
            validateHashKeyEncoding(tableKey, tableName, target);
            FileStoreTable fileStoreTable = PaimonWriteOptions.runtimeWriteTable(target, config);
            log.info("Paimon write-buffer spill decision for table {}: spillable={}, diskTmpDir={}",
                    tableKey, PaimonWriteOptions.spillValue(config), config.getDiskTmpDir());
            // Contract resolution must precede commit-state binding and the HASH_DYNAMIC
            // RocksDB pollution preflight, not merely raw writer construction.
            // PaimonWriteOptions.runtimeWriteTable only toggles write-buffer-spillable and never
            // alters schema, bucketMode, mergeEngine, changelogProducer, or rowKindField; compare
            // against `target` rather than the copied `fileStoreTable` to avoid redundant resolution.
            PaimonWriteSemanticContract writeSemanticContract =
                    preResolvedContract == null || target != preResolvedTable
                            ? PaimonWriteSemanticContractResolver.resolve(
                                    tableKey, fileStoreTable, log)
                            : preResolvedContract;
            registerPhysicalTableOwner(tableKey, target);
            PaimonStopResources.Scope construction = stopResources.scope("writer " + tableKey, stopController);
            try {
                // Critical #2 (Round 2) + Critical #1 (Round 3): Bypass/invalidate Paimon 1.3.2's
                // default CachingCatalog AFTER acquiring JVM-wide physical ownership so another
                // Service dropping/recreating the table at the same location cannot hide behind
                // Service A's stale table cache.
                if (catalog != null) {
                    Table liveAfterOwner = stopController.call("revalidate table generation",
                            () -> getUncachedTable(identifier));
                    if (!(liveAfterOwner instanceof FileStoreTable)) {
                        throw new IllegalArgumentException(
                                "Only FileStoreTable supports connector writes for " + tableKey);
                    }
                    FileStoreTable liveTarget = requireWriteTable(identifier, liveAfterOwner);
                    if (!samePhysicalTableGeneration(target, liveTarget)) {
                        throw new IllegalStateException(
                                "Paimon table generation changed while acquiring physical table owner for " + tableKey);
                    }
                }
                PaimonCommitStateStore.Binding binding = PaimonCommitStateStore.bind(
                        boundTaskStateMap,
                        config.getFullWarehousePath(),
                        fileStoreTable, stopController);
                if (fileStoreTable.bucketMode() == BucketMode.HASH_DYNAMIC) {
                    PaimonStopResources.Scope preflightScope =
                            stopResources.scope("preflight " + tableKey, stopController);
                    try {
                        PaimonDynamicBucketPreflight.ensureHashDynamicValidated(
                                boundTaskStateMap,
                                config.getFullWarehousePath(),
                                tableKey,
                                fileStoreTable,
                                config.getDiskTmpDir(),
                                preflightScope);
                    } catch (Exception | Error preflightFailure) {
                        if (!preflightScope.hasResources() && !stopController.isRetained()) {
                            preflightScope.completed();
                        }
                        throw preflightFailure;
                    }
                }
                if (fileStoreTable.bucketMode() == BucketMode.KEY_DYNAMIC
                        && fileStoreTable.options().containsKey("cross-partition-upsert.index-ttl")) {
                    log.warn(
                            "Table {} configures cross-partition-upsert.index-ttl; "
                                    + "Paimon may produce duplicate primary keys after old index entries expire",
                            tableKey);
                }
                PaimonTableWriteContext writeContext = io.tapdata.connector.paimon.write.PaimonTableWriteContextFactory.create(
                        tableKey,
                        tableName,
                        fileStoreTable,
                        binding.commitUser(),
                        config.getDiskTmpDir(),
                        binding.nextCommitIdentifier(),
                        binding.store(),
                        io.tapdata.connector.paimon.write.bucket.DefaultPaimonBucketWriterRuntimeFactory.INSTANCE,
                        writeSemanticContract, construction);
                // 已持有表级锁；短控制门禁中只安装内存引用，不进入 Factory 或 Context。
                stopController.publish("install write context", () -> {
                    tableWriteContexts.put(tableKey, writeContext);
                    return null;
                });
                if (stopCompactionBroadcasted.get()) {
                    writeContext.requestStopCompactionCancellation(serviceStopCancelToken);
                }
                return writeContext;
            } catch (Exception | Error e) {
                // Task-log outlet as well as the engine audit; preserve lifecycle decisions even
                // when the logging backend itself fails.
                try {
                    PaimonStopLog.offerError(log, "Paimon writer initialization failed: table=" + tableKey
                            + ", bucketMode=" + fileStoreTable.bucketMode() + ", diskTmpDir="
                            + config.getDiskTmpDir() + ", cause=" + e, e);
                } catch (RuntimeException | LinkageError ignored) { }
                if (construction.hasResources() || stopController.isRetained() || stopController.expired() || e instanceof io.tapdata.connector.paimon.write.PaimonTableWriteContextFactory.IncompleteCleanupException) {
                    unsafeResourceOwners.add(tableKey);
                    retainClose(stopController, e);
                    recordStickyFailure(e);
                } else {
                    construction.completed();
                    try {
                        stopController.checkAction("release construction physical owner");
                        unregisterPhysicalTableOwner(tableKey);
                    } catch (Exception | Error releaseFailure) {
                        unsafeResourceOwners.add(tableKey);
                        retainClose(stopController, releaseFailure);
                        recordStickyFailure(releaseFailure);
                        PaimonFailures.append(e, releaseFailure);
                    }
                }
                throw e;
            }
        }
    }

    private DmlBatchPreflight resolveAndValidateDmlBatch(
            String tableKey,
            Identifier identifier,
            TapTable tapTable,
            List<TapRecordEvent> recordEvents) throws Exception {
        PaimonTableWriteContext existingContext = tableWriteContexts.get(tableKey);
        PaimonWriteSemanticContract contract;
        FileStoreTable fileStoreTable = null;
        if (existingContext != null) {
            contract = existingContext.writeSemanticContract();
        } else {
            Table targetTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));
            if (!(targetTable instanceof FileStoreTable)) {
                throw new IllegalArgumentException(
                        "Only FileStoreTable supports connector writes for " + tableKey);
            }
            fileStoreTable = (FileStoreTable) targetTable;
            contract =
                    PaimonWriteSemanticContractResolver.resolve(
                            tableKey, fileStoreTable, log);
        }

        PaimonGeneratedFieldDependencies generatedFields =
                generatedFieldDependencies(tapTable);
        PaimonDmlImageValidator.validateBatch(
                tableKey,
                contract,
                generatedFields,
                tapTable,
                recordEvents,
                config.getEnableDeduplicateUpdateAfterCompletenessCheck(tapTable.getName()));
        return new DmlBatchPreflight(fileStoreTable, contract);
    }

    private static final class DmlBatchPreflight {
        private final FileStoreTable fileStoreTable;
        private final PaimonWriteSemanticContract writeSemanticContract;

        private DmlBatchPreflight(
                FileStoreTable fileStoreTable,
                PaimonWriteSemanticContract writeSemanticContract) {
            this.fileStoreTable = fileStoreTable;
            this.writeSemanticContract = writeSemanticContract;
        }
    }

    private void bindTaskState(TapConnectorContext connectorContext) {
        KVMap<Object> stateMap =
                connectorContext == null ? null : connectorContext.getStateMap();
        if (stateMap == null) {
            throw new IllegalStateException("Tap task state map is required for Paimon writes");
        }
        synchronized (bindLock) {
            if (boundTaskStateMap == null) {
                boundTaskStateMap = stateMap;
                return;
            }
            if (boundTaskStateMap != stateMap) {
                throw new IllegalStateException(
                        "Paimon service cannot be shared by multiple Tap task state maps; restart the connector");
            }
        }
    }

    /** 只校验当前表，不修改维护模式或共享表配置。 */
    private static FileStoreTable requireWriteTable(Identifier identifier, Table table) {
        PaimonExpireMode.validate(identifier.getFullName(), table);
        return (FileStoreTable) table;
    }

    private Table getUncachedTable(Identifier identifier) throws Catalog.TableNotExistException {
        Catalog current = catalog;
        while (current instanceof org.apache.paimon.catalog.DelegateCatalog) {
            if (current instanceof org.apache.paimon.catalog.CachingCatalog) {
                ((org.apache.paimon.catalog.CachingCatalog) current).invalidateTable(identifier);
            }
            current = ((org.apache.paimon.catalog.DelegateCatalog) current).wrapped();
        }
        return current.getTable(identifier);
    }

    private static boolean samePhysicalTableGeneration(FileStoreTable expected, FileStoreTable live) {
        if (expected == live) {
            return true;
        }
        if (!Objects.equals(expected.uuid(), live.uuid())
                || !Objects.equals(expected.location(), live.location())) {
            return false;
        }
        org.apache.paimon.schema.TableSchema expectedSchema = expected.schema();
        org.apache.paimon.schema.TableSchema liveSchema = live.schema();
        if (expectedSchema == liveSchema) {
            return true;
        }
        return expectedSchema != null
                && liveSchema != null
                && expectedSchema.id() == liveSchema.id()
                && Objects.equals(expectedSchema, liveSchema);
    }

    private void registerPhysicalTableOwner(String tableKey, FileStoreTable table) throws Exception {
        if (unsafeResourceOwners.contains(tableKey)) {
            throw new IllegalStateException("Paimon resources are not completely closed for " + tableKey);
        }
        // Critical #1 (Round 2): Execute JMX MBeanServer registration OUTSIDE stopController.publish()
        // (outside stopController.gate!) via stopController.call() so a slow synchronous JMX listener
        // can NEVER block STOP from starting, checking its deadline, or publishing timeout retention.
        String physicalHash = PaimonCommitStateStore.physicalTableHash(
                table.location().toUri().toString());
        String owner = serviceWriterOwner + ':' + tableKey;
        String existing = stopController.call("register physical owner",
                () -> ACTIVE_PHYSICAL_TABLE_OWNERS.putIfAbsent(physicalHash, owner));
        if (existing != null && !existing.equals(owner)) {
            throw new IllegalStateException("Another Paimon writer context already owns the target physical table"
                    + " (table=" + tableKey + ", physicalHash=" + physicalHash + ", owner=" + existing + ")");
        }
        try {
            stopController.publish("publish physical owner", () -> {
                physicalTableByLogicalTable.put(tableKey, physicalHash);
                return null;
            });
        } catch (RuntimeException | Error publishRejected) {
            if (existing == null) {
                try {
                    ACTIVE_PHYSICAL_TABLE_OWNERS.remove(physicalHash, owner);
                } catch (RuntimeException | Error rollbackFailure) {
                    PaimonFailures.append(publishRejected, rollbackFailure);
                }
            }
            throw publishRejected;
        }
    }

    private void unregisterPhysicalTableOwner(String tableKey) throws Exception {
        if (!physicalTableByLogicalTable.containsKey(tableKey) && !unsafeResourceOwners.contains(tableKey)) {
            return;
        }
        String physicalHash = physicalTableByLogicalTable.get(tableKey);
        String owner = serviceWriterOwner + ':' + tableKey;
        // Critical #1 (Round 2): Execute JMX MBeanServer unregistration OUTSIDE stopController.gate
        // and retain local bookkeeping until removal is confirmed.
        if (physicalHash != null) {
            stopController.run("release physical owner",
                    () -> ACTIVE_PHYSICAL_TABLE_OWNERS.remove(physicalHash, owner));
        }
        stopController.publish("publish release physical owner", () -> {
            unsafeResourceOwners.remove(tableKey);
            if (physicalHash != null) {
                physicalTableByLogicalTable.remove(tableKey, physicalHash);
            } else {
                physicalTableByLogicalTable.remove(tableKey);
            }
            return null;
        });
    }


    /**
     * Handle insert event with stream writer
     *
     * @param event  insert event
     * @param writeContext connector table write context
     * @param table  table definition
     * @throws Exception if insert fails
     */
    /** Reflection-accessible overload retained for write-error diagnostic unit tests. */
    private void handleStreamInsert(TapInsertRecordEvent event, PaimonTableWriteContext writeContext, TapTable table, Log currentLog) throws Exception {
        PaimonWriteSemanticContract contract = writeContext.writeSemanticContract();
        boolean useHashKey = Boolean.TRUE.equals(computeHashKey.get(table.getName()));
        handleStreamInsert(event, writeContext, contract, useHashKey,
                useHashKey ? primaryKeyMap.get(table.getName()) : null, table, currentLog);
    }

    private void handleStreamInsert(TapInsertRecordEvent event, PaimonTableWriteContext writeContext,
                                    PaimonWriteSemanticContract contract, boolean useHashKey,
                                    Collection<String> hashKeyCols, TapTable table, Log currentLog) throws Exception {
        Map<String, Object> after = event.getAfter();
        GenericRow row = convertToGenericRow(after, contract, useHashKey, hashKeyCols);
        PaimonRowKindField.apply(contract, row, RowKind.INSERT);
        writeContext.validateRoutingRow(row, "INSERT");
        writeRow(writeContext, event, row, table, after, currentLog);
    }

    /**
     * Handle update event with stream writer
     * Uses RowKind.UPDATE_BEFORE (U-) and RowKind.UPDATE_AFTER (U+) to implement update
     */
    /** Reflection-accessible overload retained for write-error diagnostic unit tests. */
    private void handleStreamUpdate(TapUpdateRecordEvent event, PaimonTableWriteContext writeContext, TapTable table, Log currentLog) throws Exception {
        PaimonWriteSemanticContract contract = writeContext.writeSemanticContract();
        boolean useHashKey = Boolean.TRUE.equals(computeHashKey.get(table.getName()));
        handleStreamUpdate(event, writeContext, contract, useHashKey,
                useHashKey ? primaryKeyMap.get(table.getName()) : null,
                config.getEnablePrimaryKeyUpdate(table.getName()), table, currentLog);
    }

    private void handleStreamUpdate(TapUpdateRecordEvent event, PaimonTableWriteContext writeContext,
                                    PaimonWriteSemanticContract contract, boolean useHashKey,
                                    Collection<String> hashKeyCols, Boolean enablePkUpdate,
                                    TapTable table, Log currentLog) throws Exception {
        Map<String, Object> before = event.getBefore();
        Map<String, Object> after = event.getAfter();

        // Convert before and after data to GenericRow first to avoid duplicate conversion
        GenericRow beforeRow = null;
        if (before != null && !before.isEmpty()) {
            beforeRow = convertToGenericRow(before, contract, useHashKey, hashKeyCols);
        }
        GenericRow afterRow = convertToGenericRow(after, contract, useHashKey, hashKeyCols);

        // Check if primary key update detection is enabled
        if (enablePkUpdate != null && enablePkUpdate) {
            // Validate that before data is available when primary key update detection is enabled
            if (beforeRow == null) {
                throw new RuntimeException("Primary key update detection is enabled but before data is not available. " +
                        "Please ensure the source database can provide before-update data or disable this feature.");
            }

            // Check if primary key has changed
            if (isPrimaryKeyChanged(beforeRow, afterRow, table, contract.rowType())) {
                // Validate both effective rows before the first writer call so a malformed
                // after image cannot leave a half-written DELETE + INSERT pair.
                PaimonRowKindField.apply(contract, beforeRow, RowKind.DELETE);
                PaimonRowKindField.apply(contract, afterRow, RowKind.INSERT);
                writeContext.validateRoutingRow(beforeRow, "DELETE");
                writeContext.validateRoutingRow(afterRow, "INSERT");
                writeRow(writeContext, event, beforeRow, table, before, currentLog);
                writeRow(writeContext, event, afterRow, table, after, currentLog);
                return;
            }
        }

        // Apply and validate the complete logical operation before the first write.
        if (beforeRow != null) {
            PaimonRowKindField.apply(contract, beforeRow, RowKind.UPDATE_BEFORE);
            writeContext.validateRoutingRow(beforeRow, "UPDATE_BEFORE");
        }
        PaimonRowKindField.apply(contract, afterRow, RowKind.UPDATE_AFTER);
        writeContext.validateRoutingRow(afterRow, "UPDATE_AFTER");

        // Normal update logic: Write U- (UPDATE_BEFORE) if before data exists.
        if (beforeRow != null) {
            writeRow(writeContext, event, beforeRow, table, before, currentLog);
        }

        // Write U+ (UPDATE_AFTER) using after data
        writeRow(writeContext, event, afterRow, table, after, currentLog);
    }

    /**
     * Check if primary key values have changed between before and after GenericRow
     * Uses converted GenericRow values to ensure consistent comparison
     *
     * @param beforeRow before GenericRow (must not be null)
     * @param afterRow  after GenericRow (must not be null)
     * @param table     table definition
     * @param rowType   layout of both rows in the active writer
     * @return true if primary key has changed, false otherwise
     */
    boolean isPrimaryKeyChanged(GenericRow beforeRow, GenericRow afterRow, TapTable table, RowType rowType) {
        // Get primary key fields
        Collection<String> primaryKeys = table.primaryKeys(true);
        if (primaryKeys == null || primaryKeys.isEmpty()) {
            // No primary key defined, no change detection needed
            return false;
        }

        for (String primaryKey : primaryKeys) {
            int index = rowType.getFieldIndex(primaryKey);
            if (index < 0
                    || index >= beforeRow.getFieldCount()
                    || index >= afterRow.getFieldCount()) {
                throw new PaimonFatalWriteException(
                        "Primary-key field is absent from Paimon target RowType: " + primaryKey);
            }
            // GenericRow contains already converted Paimon values. deepEquals preserves typed
            // equality for primitive/object arrays and avoids delimiter/null-literal collisions.
            if (!Objects.deepEquals(beforeRow.getField(index), afterRow.getField(index))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Handle delete event with stream writer
     *
     * @param event  delete event
     * @param writeContext connector table write context
     * @param table  table definition
     * @throws Exception if delete fails
     */
    /** Reflection-accessible overload retained for write-error diagnostic unit tests. */
    private void handleStreamDelete(TapDeleteRecordEvent event, PaimonTableWriteContext writeContext, TapTable table, Log currentLog) throws Exception {
        PaimonWriteSemanticContract contract = writeContext.writeSemanticContract();
        boolean useHashKey = Boolean.TRUE.equals(computeHashKey.get(table.getName()));
        handleStreamDelete(event, writeContext, contract, useHashKey,
                useHashKey ? primaryKeyMap.get(table.getName()) : null, table, currentLog);
    }

    private void handleStreamDelete(TapDeleteRecordEvent event, PaimonTableWriteContext writeContext,
                                    PaimonWriteSemanticContract contract, boolean useHashKey,
                                    Collection<String> hashKeyCols, TapTable table, Log currentLog) throws Exception {
        Map<String, Object> before = event.getBefore();
        GenericRow row = convertToGenericRow(before, contract, useHashKey, hashKeyCols);
        PaimonRowKindField.apply(contract, row, RowKind.DELETE);
        writeContext.validateRoutingRow(row, "DELETE");
        writeRow(writeContext, event, row, table, before, currentLog);
    }

    private PaimonGeneratedFieldDependencies generatedFieldDependencies(TapTable table) {
        if (!Boolean.TRUE.equals(computeHashKey.get(table.getName()))) {
            return PaimonGeneratedFieldDependencies.none();
        }
        Collection<String> sourcePrimaryKeys = primaryKeyMap.get(table.getName());
        if (sourcePrimaryKeys == null || sourcePrimaryKeys.isEmpty()) {
            throw new PaimonFatalWriteException(
                    "PAIMON_FULL_CHANGELOG_REQUIRED table="
                            + config.getDatabase()
                            + "."
                            + table.getName()
                            + ", reason=synthetic hash key has no source primary-key dependencies");
        }
        return PaimonGeneratedFieldDependencies.of(
                Collections.singletonMap(HASH_KEY, sourcePrimaryKeys));
    }

    /**
     * Unified write entry with exception capture and row logging.
     *
     * @param writeContext connector table write context
     * @param event CDC event being written
     * @param row row to write
     * @param table table definition
     * @throws Exception if write fails
     */
    private void writeRow(PaimonTableWriteContext writeContext, TapRecordEvent event, GenericRow row, TapTable table, Map<String, Object> sourceData, Log currentLog) throws Exception {
        try {
            writeContext.write(row);
        } catch (Exception e) {
            currentLog.warn("Failed to write row to Paimon. table={}, bucket=connector-managed, sourceData={}, event={}, row={}",
                    table == null ? null : table.getName(), formatSourceDataForLog(sourceData),
                    formatEventForLog(event), formatRowForLog(row, writeContext.writeSemanticContract().targetFields()), e);
            throw e;
        }
    }

    /**
     * Format row content for human-friendly error logging.
     *
     * @param row   Paimon row
     * @param fieldNames field names in writer order
     * @return readable row string
     */
    private String formatRowForLog(GenericRow row, List<String> fieldNames) {
        if (row == null) {
            return "null";
        }

        StringBuilder builder = new StringBuilder("GenericRow{");
        builder.append("rowKind=").append(row.getRowKind());
        builder.append(", fieldCount=").append(row.getFieldCount());
        builder.append(", fieldMapping=").append(formatFieldMappingForLog(fieldNames));
        builder.append(", valueMetadata=");

        builder.append('{');
        for (int i = 0; i < row.getFieldCount(); i++) {
            if (i > 0) {
                builder.append(", ");
            }
            String fieldName = i < fieldNames.size() ? fieldNames.get(i) : "field_" + i;
            builder.append(i).append(':').append(fieldName).append('=').append(formatLogValueMetadata(row.getField(i)));
        }
        builder.append('}');
        builder.append('}');
        return builder.toString();
    }

    /**
     * Format field index to field name mapping for human-friendly error logging.
     *
     * @param fieldNames field names aligned with row order
     * @return readable field mapping string
     */
    private String formatFieldMappingForLog(List<String> fieldNames) {
        if (fieldNames.isEmpty()) {
            return "[]";
        }

        StringBuilder builder = new StringBuilder("[");
        for (int i = 0; i < fieldNames.size(); i++) {
            if (i > 0) {
                builder.append(", ");
            }
            builder.append(i).append(':').append(fieldNames.get(i));
        }
        builder.append(']');
        return builder.toString();
    }

    /**
     * Format log value to a compact readable string.
     *
     * @param value field value
     * @return formatted string
     */
    private String formatLogValueMetadata(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof BinaryString) {
            return "BinaryString(len=" + value.toString().length() + ')';
        }
        if (value instanceof CharSequence) {
            return value.getClass().getSimpleName() + "(len=" + ((CharSequence) value).length() + ')';
        }
        if (value instanceof byte[]) {
            return "byte[" + ((byte[]) value).length + "]";
        }
        if (value instanceof Collection) {
            return value.getClass().getSimpleName() + "(size=" + ((Collection<?>) value).size() + ')';
        }
        if (value instanceof Map) {
            return value.getClass().getSimpleName() + "(size=" + ((Map<?, ?>) value).size() + ')';
        }
        if (value.getClass().isArray()) {
            return value.getClass().getComponentType().getSimpleName()
                    + "[" + java.lang.reflect.Array.getLength(value) + ']';
        }
        return value.getClass().getSimpleName();
    }

    private String formatSourceDataForLog(Map<String, Object> sourceData) {
        if (sourceData == null) {
            return "null";
        }
        StringBuilder builder = new StringBuilder("{");
        int index = 0;
        for (Map.Entry<String, Object> entry : sourceData.entrySet()) {
            if (index++ > 0) {
                builder.append(", ");
            }
            builder.append(entry.getKey()).append('=').append(formatLogValueMetadata(entry.getValue()));
        }
        builder.append('}');
        return builder.toString();
    }

    private String formatEventForLog(TapRecordEvent event) {
        if (event == null) {
            return "null";
        }
        return event.getClass().getSimpleName()
                + "{referenceTime=" + event.getReferenceTime() + '}';
    }

    /**
     * Hot-path row conversion using pre-compiled field arrays on {@link PaimonWriteSemanticContract}
     * (zero per-row {@code rowType.getFields()} allocation, zero per-row ConcurrentHashMap lookups,
     * zero per-field {@code _hash_key} string comparisons).
     */
    private GenericRow convertToGenericRow(
            Map<String, Object> data,
            PaimonWriteSemanticContract contract,
            boolean useHashKey,
            Collection<String> hashKeyCols) {
        int fieldCount = contract.fieldCount();
        GenericRow genericRow = new GenericRow(fieldCount);
        int hashKeyIndex = useHashKey ? contract.syntheticHashKeyIndex() : -1;
        for (int i = 0; i < fieldCount; i++) {
            String fieldName = contract.fieldName(i);
            Object value = (i == hashKeyIndex) ? toHash(hashKeyCols, data) : data.get(fieldName);
            genericRow.setField(i, PaimonDataTypeConverter.toInternalValue(fieldName, value, contract.fieldType(i)));
        }
        return genericRow;
    }

    /** Reflection-accessible overload retained for direct schema-conversion unit tests. */
    private GenericRow convertToGenericRow(Map<String, Object> data, TapTable table, RowType rowType) {
        List<DataField> paimonFields = rowType.getFields();
        GenericRow genericRow = new GenericRow(paimonFields.size());
        boolean useHashKey = Boolean.TRUE.equals(computeHashKey.get(table.getName()));
        Collection<String> hashKeyCols = useHashKey ? primaryKeyMap.get(table.getName()) : null;
        for (int i = 0; i < paimonFields.size(); i++) {
            DataField dataField = paimonFields.get(i);
            String fieldName = dataField.name();
            Object value = (useHashKey && HASH_KEY.equals(fieldName))
                    ? toHash(hashKeyCols, data)
                    : data.get(fieldName);
            genericRow.setField(i, convertValueToPaimonType(fieldName, value, dataField.type()));
        }
        return genericRow;
    }

    protected String toHash(Collection<String> orderedKeys, Map<String, Object> data) {
        return PaimonSyntheticHashKey.encode(orderedKeys, data);
    }

    /**
     * Convert value to Paimon-compatible type
     *
     * @param fieldName  target field name
     * @param value      original value
     * @param paimonType target Paimon data type
     * @return converted value
     */
    private Object convertValueToPaimonType(
            String fieldName, Object value, DataType paimonType) {
        return PaimonDataTypeConverter.toInternalValue(fieldName, value, paimonType);
    }

    private List<PaimonMicroBatchCoordinator.CallbackReservation> flushTableInternal(
            String tableKey, String trigger, boolean uninterruptibleCleanup) throws Exception {
        Object lock = commitLocks.computeIfAbsent(tableKey, k -> new Object());
        synchronized (lock) {
            return flushTableLocked(tableKey, trigger, uninterruptibleCleanup);
        }
    }

    private List<PaimonMicroBatchCoordinator.CallbackReservation> flushTableLocked(
            String tableKey, String trigger, boolean uninterruptibleCleanup) throws Exception {
        Object lock = commitLocks.get(tableKey);
        if (lock == null || !Thread.holdsLock(lock)) {
            throw new IllegalStateException(
                    "Paimon table flush requires the table lock for " + tableKey);
        }

        PaimonMicroBatchCoordinator.TableSnapshot snapshot =
                microBatchCoordinator.tableSnapshot(tableKey);
        PaimonTableWriteContext writeContext = tableWriteContexts.get(tableKey);
        if (writeContext == null) {
            if (snapshot.bufferedRecordCount() == 0 && !snapshot.hasPendingCommit()) {
                return Collections.emptyList();
            }
            throw new IllegalStateException(
                    "Buffered records exist but Paimon write context is missing for table " + tableKey);
        }

        List<PaimonMicroBatchCoordinator.CallbackReservation> ready = new ArrayList<>();
        if (writeContext.hasPendingCommit()) {
            ready.addAll(confirmPendingCommitLocked(
                    writeContext,
                    tableKey,
                    trigger + "-pending",
                    uninterruptibleCleanup));
        }
        snapshot = microBatchCoordinator.tableSnapshot(tableKey);
        if (snapshot.bufferedRecordCount() > 0) {
            ready.addAll(commitTableLocked(
                    writeContext, tableKey, trigger, uninterruptibleCleanup));
        }
        return ready;
    }

    private void throwIfStickyWriteFailure() {
        Throwable failure = stickyWriteFailure.get();
        if (failure != null) {
            throw new IllegalStateException(
                    "Paimon write service is fenced after an ingress failure; restart the task before retrying",
                    failure);
        }
    }

    private void throwIfConcurrentIngressStickyFailure() {
        if (stickyWriteFailure.get() instanceof ConcurrentSourceIngressException) {
            throwIfStickyWriteFailure();
        }
    }

    private DynamicIngressGuard dynamicSourceIngressGuard(String tableKey, String tableName) throws Exception {
        PaimonTableWriteContext existing = tableWriteContexts.get(tableKey);
        BucketMode mode;
        if (existing != null) {
            mode = existing.bucketMode();
        } else {
            Table table = stopController.call("catalog getTable", () -> catalog.getTable(Identifier.create(config.getDatabase(), tableName)));
            mode = table instanceof FileStoreTable
                    ? ((FileStoreTable) table).bucketMode()
                    : null;
        }
        if (mode == null || !PaimonBucketWriterStrategyFactory.requiresOrderedSingleWriterIngress(mode)) {
            return null;
        }
        return dynamicSourceIngressGuards.computeIfAbsent(tableKey, ignored -> new DynamicIngressGuard());
    }

    private void beginSourceIngress(
            DynamicIngressGuard ingressGuard, String operation, String tableKey) {
        throwIfStickyWriteFailure();
        if (ingressGuard != null) {
            synchronized (ingressGuard) {
                throwIfStickyWriteFailure();
                if (ingressGuard.active) {
                    IllegalStateException failure = new ConcurrentSourceIngressException(
                            "Concurrent Paimon source ingress is unsupported without an ordered PDK "
                                    + "source sequence: " + operation + " on " + tableKey);
                    recordStickyFailure(failure);
                    throw failure;
                }
                ingressGuard.active = true;
            }
        }
    }

    private void endSourceIngress(DynamicIngressGuard ingressGuard, boolean successful) {
        if (ingressGuard != null) {
            synchronized (ingressGuard) {
                ingressGuard.active = false;
                if (successful) {
                    throwIfStickyWriteFailure();
                }
            }
        } else if (successful) {
            throwIfStickyWriteFailure();
        }
    }

    private static final class DynamicIngressGuard {
        private boolean active;
    }

    private static final class ConcurrentSourceIngressException extends IllegalStateException {
        private ConcurrentSourceIngressException(String message) {
            super(message);
        }
    }

    /**
     * Convert timestamp to stream offset (snapshot IDs) for specified tables
     *
     * This method finds the snapshot ID that is earlier than or equal to the given timestamp
     * for each table. The snapshot ID can be used to resume stream reading from that point.
     *
     * @param tables    list of table names to get offset for
     * @param timestamp timestamp in milliseconds
     * @param log       logger
     * @return map of table name to snapshot ID
     * @throws Exception if conversion fails
     */
    public Object timestampToStreamOffset(List<String> tables, Long timestamp, Log log) throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("timestampToStreamOffset")) {
            return timestampToStreamOffsetAdmitted(tables, timestamp, log);
        }
    }

    private Object timestampToStreamOffsetAdmitted(List<String> tables, Long timestamp, Log log) throws Exception {
        log.info("Converting timestamp {} to stream offset for {} tables", timestamp, tables.size());

        Map<String, Object> offsetMap = new HashMap<>();
        String database = config.getDatabase();

        // For each table, find the snapshot ID at or before the given timestamp
        for (String tableName : tables) {
            try {
                Identifier identifier = Identifier.create(database, tableName);
                Table paimonTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));

                SnapshotManager snapshotManager = ((FileStoreTable) paimonTable).store().snapshotManager();

                // Find snapshot at or before the given timestamp
                Snapshot snapshot = stopController.call("lookup snapshot timestamp", () -> snapshotManager.earlierOrEqualTimeMills(timestamp));

                if (snapshot != null) {
                    // Required #4 (Round 3): streamRead restores nextSnapshotId directly without +1
                    // so persisted streamScan.checkpoint() resumes never skip a snapshot. Emit
                    // snapshot.id() + 1 here so timestamp/current-time CDC starts strictly AFTER
                    // the snapshot at or before timestamp without replaying it.
                    long nextSnapshotId = snapshot.id() + 1L;
                    offsetMap.put(tableName, nextSnapshotId);
                    log.info("Table {} - found snapshot {} at timestamp {}, next snapshot offset={}",
                            tableName, snapshot.id(), snapshot.timeMillis(), nextSnapshotId);
                } else {
                    // No snapshot found at or before the timestamp, use null (will start from beginning)
                    offsetMap.put(tableName, null);
                    log.warn("Table {} - no snapshot found at or before timestamp {}, will start from beginning", tableName, timestamp);
                }
            } catch (Catalog.TableNotExistException e) {
                log.warn("Table {} does not exist, skipping", tableName);
            } catch (PaimonStopController.FrozenException frozen) { throw frozen;
            } catch (Exception e) {
                log.error("Error finding snapshot for table {}: {}", tableName, e.getMessage(), e);
                // Put null to start from beginning for this table
                offsetMap.put(tableName, null);
            }
        }

        log.info("Timestamp to offset conversion result: {}", offsetMap);
        return offsetMap;
    }

    /**
     * Stream read records from Paimon table (CDC mode).
     *
     * <p>C4 fixes:
     * <ul>
     *   <li>Admits streamRead through {@link #enterIngress(String)} so {@link #close()} never closes
     *       {@code catalog} while readers are active.</li>
     *   <li>Eliminates CPU-core starvation when {@code tables.size() > availableProcessors()} via
     *       cooperative round-robin polling across all subscribed tables.</li>
     *   <li>Guards {@code streamScan.checkpoint() == null} on empty tables against NPE.</li>
     *   <li>Restores exact {@code nextSnapshotId} from saved offsets without double-incrementing (+1).</li>
     *   <li>Advances each table's offset snapshot only as batches are actually delivered to
     *       {@code eventsOffsetConsumer} and always releases batch iterators in {@code finally}.</li>
     * </ul>
     */
    public void streamRead(List<String> tables, Object offsetState, int eventBatchSize,
                           java.util.function.BiConsumer<List<io.tapdata.entity.event.TapEvent>, Object> eventsOffsetConsumer,
                           TapConnectorContext connectorContext, Supplier<Boolean> running) throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("streamRead")) {
            streamReadAdmitted(tables, offsetState, eventBatchSize, eventsOffsetConsumer, connectorContext, running);
        }
    }

    private void streamReadAdmitted(List<String> tables, Object offsetState, int eventBatchSize,
                                    java.util.function.BiConsumer<List<io.tapdata.entity.event.TapEvent>, Object> eventsOffsetConsumer,
                                    TapConnectorContext connectorContext, Supplier<Boolean> running) throws Exception {
        Log log = connectorContext.getLog();
        log.info("Starting stream read from tables: {}", tables);
        int effectiveBatchSize = Math.max(1, eventBatchSize);
        String database = config.getDatabase();

        // Parse offset state: streamScan.checkpoint() already stores nextSnapshotId to read.
        Map<String, Long> tableSnapshots = new HashMap<>();
        if (offsetState instanceof Map) {
            Map<String, Object> offsetMap = (Map<String, Object>) offsetState;
            for (Map.Entry<String, Object> entry : offsetMap.entrySet()) {
                if (entry.getValue() != null) {
                    tableSnapshots.put(entry.getKey(), Long.parseLong(entry.getValue().toString()));
                }
            }
            log.info("Resuming stream read from next snapshots: {}", tableSnapshots);
        } else if (offsetState == null) {
            log.info("No offset state found, initializing stream read from after latest snapshots");
            for (String tableName : tables) {
                try {
                    Identifier identifier = Identifier.create(database, tableName);
                    Table paimonTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));
                    SnapshotManager snapshotManager = ((FileStoreTable) paimonTable).store().snapshotManager();
                    Snapshot latestSnapshot = snapshotManager.latestSnapshot();
                    if (latestSnapshot != null) {
                        long nextSnapshotId = latestSnapshot.id() + 1L;
                        tableSnapshots.put(tableName, nextSnapshotId);
                        log.info("Table {} - initialized to start AFTER latest snapshot {} (nextSnapshot={})",
                                tableName, latestSnapshot.id(), nextSnapshotId);
                    } else {
                        log.info("Table {} - no snapshots exist yet, will start from first snapshot", tableName);
                    }
                } catch (PaimonStopController.FrozenException frozen) {
                    throw frozen;
                } catch (Catalog.TableNotExistException e) {
                    log.warn("Table {} does not exist, skipping", tableName);
                } catch (Exception e) {
                    log.error("Error getting latest snapshot for table {}: {}", tableName, e.getMessage(), e);
                }
            }
        }

        Map<String, StreamTableScan> streamScans = new LinkedHashMap<>();
        Map<String, TableRead> tableReads = new LinkedHashMap<>();
        Map<String, List<DataField>> paimonFieldsMap = new LinkedHashMap<>();
        Map<String, Map<String, TapField>> tapFieldsMap = new LinkedHashMap<>();

        for (String tableName : tables) {
            Identifier identifier = Identifier.create(database, tableName);
            Table paimonTable;
            try {
                paimonTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));
            } catch (Catalog.TableNotExistException e) {
                log.warn("Table {} does not exist, skipping stream read", tableName);
                continue;
            }
            TapTable tapTable = connectorContext.getTableMap().get(tableName);
            if (tapTable == null) {
                log.warn("TapTable definition not found for table: {}, skipping", tableName);
                continue;
            }
            ReadBuilder readBuilder = paimonTable.newReadBuilder();
            StreamTableScan streamScan = readBuilder.newStreamScan();
            Long startSnapshotId = tableSnapshots.get(tableName);
            if (startSnapshotId != null) {
                streamScan.restore(startSnapshotId);
                log.info("Restored table {} from next snapshot: {}", tableName, startSnapshotId);
            }
            streamScans.put(tableName, streamScan);
            tableReads.put(tableName, readBuilder.newRead());
            paimonFieldsMap.put(tableName, paimonTable.rowType().getFields());
            tapFieldsMap.put(tableName, tapTable.getNameFieldMap());
            log.info("Initialized stream scan for table: {}", tableName);
        }

        if (streamScans.isEmpty()) {
            log.warn("No valid tables to stream read");
            return;
        }

        Map<String, Long> currentOffsets = new LinkedHashMap<>();
        for (String tableName : streamScans.keySet()) {
            Long snapshot = tableSnapshots.get(tableName);
            if (snapshot != null) {
                currentOffsets.put(tableName, snapshot);
            }
        }

        List<io.tapdata.entity.event.TapEvent> batch = new ArrayList<>(effectiveBatchSize);
        while (Boolean.TRUE.equals(running.get()) && !stopController.isStarted() && !stopController.isRetained()) {
            boolean anySplitRead = false;
            for (Map.Entry<String, StreamTableScan> entry : streamScans.entrySet()) {
                if (!Boolean.TRUE.equals(running.get()) || stopController.isStarted() || stopController.isRetained()) {
                    break;
                }
                String tableName = entry.getKey();
                StreamTableScan streamScan = entry.getValue();
                TableRead tableRead = tableReads.get(tableName);
                List<DataField> paimonFields = paimonFieldsMap.get(tableName);
                Map<String, TapField> tapFields = tapFieldsMap.get(tableName);

                Plan plan = stopController.call("stream scan plan", streamScan::plan);
                List<Split> splits = plan.splits();
                if (splits.isEmpty()) {
                    Long checkpoint = streamScan.checkpoint();
                    if (checkpoint != null) {
                        currentOffsets.put(tableName, checkpoint);
                    }
                    continue;
                }

                anySplitRead = true;
                boolean tableCompletedAllSplits = true;
                for (Split split : splits) {
                    if (!Boolean.TRUE.equals(running.get()) || stopController.isStarted() || stopController.isRetained()) {
                        tableCompletedAllSplits = false;
                        break;
                    }
                    // Critical #2: Track explicit EOF per split so stopping between batches or mid-split
                    // NEVER advances currentOffsets past unread tail rows.
                    boolean splitReachedEof = false;
                    try (RecordReader<InternalRow> reader = createFiniteReader(() -> tableRead.createReader(split))) {
                        while (Boolean.TRUE.equals(running.get())
                                && !stopController.isStarted()
                                && !stopController.isRetained()) {
                            RecordReader.RecordIterator<InternalRow> iterator = reader.readBatch();
                            if (iterator == null) {
                                splitReachedEof = true;
                                break;
                            }
                            boolean batchInterrupted = false;
                            try {
                                InternalRow row;
                                while ((row = iterator.next()) != null) {
                                    if (!Boolean.TRUE.equals(running.get())
                                            || stopController.isStarted()
                                            || stopController.isRetained()) {
                                        batchInterrupted = true;
                                        break;
                                    }
                                    Map<String, Object> data = convertInternalRowToMap(row, paimonFields, tapFields);
                                    io.tapdata.entity.event.TapEvent event = createEventFromRowKind(row, data, tableName);
                                    if (event != null) {
                                        // Flush BEFORE adding next event so a snapshot whose exact count fills
                                        // effectiveBatchSize still holds its final batch for atomic checkpoint emit.
                                        if (batch.size() >= effectiveBatchSize) {
                                            eventsOffsetConsumer.accept(batch, new HashMap<>(currentOffsets));
                                            batch = new ArrayList<>(effectiveBatchSize);
                                        }
                                        batch.add(event);
                                    }
                                }
                            } finally {
                                iterator.releaseBatch();
                            }
                            if (batchInterrupted) {
                                break;
                            }
                        }
                    }
                    if (!splitReachedEof) {
                        tableCompletedAllSplits = false;
                        break;
                    }
                }

                if (tableCompletedAllSplits) {
                    Long checkpoint = streamScan.checkpoint();
                    if (checkpoint != null) {
                        currentOffsets.put(tableName, checkpoint);
                    }
                    if (!batch.isEmpty()) {
                        eventsOffsetConsumer.accept(batch, new HashMap<>(currentOffsets));
                        batch = new ArrayList<>(effectiveBatchSize);
                    }
                }
            }

            if (!anySplitRead && Boolean.TRUE.equals(running.get())
                    && !stopController.isStarted() && !stopController.isRetained()) {
                try {
                    Thread.sleep(STREAM_READ_IDLE_WAIT_MILLIS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        if (!batch.isEmpty()) {
            eventsOffsetConsumer.accept(batch, new HashMap<>(currentOffsets));
        }

        log.info("Stream read completed for all tables");
    }

    /**
     * Create TapEvent from InternalRow based on RowKind
     *
     * @param row       internal row
     * @param data      converted data map
     * @param tableName table name
     * @return TapEvent (Insert, Update, or Delete)
     */
    private io.tapdata.entity.event.TapEvent createEventFromRowKind(InternalRow row, Map<String, Object> data, String tableName) {
        RowKind rowKind = row.getRowKind();

        switch (rowKind) {
            case INSERT:
            case UPDATE_AFTER:
                // For INSERT and UPDATE_AFTER, create insert event
                io.tapdata.entity.event.dml.TapInsertRecordEvent insertEvent =
                        new io.tapdata.entity.event.dml.TapInsertRecordEvent().init();
                insertEvent.setTableId(tableName);
                insertEvent.setAfter(data);
                insertEvent.setReferenceTime(System.currentTimeMillis());
                return insertEvent;

            case DELETE:
            case UPDATE_BEFORE:
                // For DELETE and UPDATE_BEFORE, create delete event
                io.tapdata.entity.event.dml.TapDeleteRecordEvent deleteEvent =
                        new io.tapdata.entity.event.dml.TapDeleteRecordEvent().init();
                deleteEvent.setTableId(tableName);
                deleteEvent.setBefore(data);
                deleteEvent.setReferenceTime(System.currentTimeMillis());
                return deleteEvent;

            default:
                // Unknown row kind, skip
                return null;
        }
    }

    /**
     * Batch read records from Paimon table
     *
     * @param table             table definition
     * @param offsetState       offset state for resuming read (not used for now)
     * @param eventBatchSize    batch size for events
     * @param eventsOffsetConsumer consumer for events and offset
     * @param connectorContext  connector context
     * @throws Exception if read fails
     */
    public void batchRead(TapTable table, Object offsetState, int eventBatchSize,
                          java.util.function.BiConsumer<List<io.tapdata.entity.event.TapEvent>, Object> eventsOffsetConsumer,
                          TapConnectorContext connectorContext) throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("batchRead")) {
            batchReadAdmitted(table, offsetState, eventBatchSize, eventsOffsetConsumer, connectorContext);
        }
    }

    private void batchReadAdmitted(TapTable table, Object offsetState, int eventBatchSize,
                          java.util.function.BiConsumer<List<io.tapdata.entity.event.TapEvent>, Object> eventsOffsetConsumer,
                          TapConnectorContext connectorContext) throws Exception {
        String database = config.getDatabase();
        String tableName = table.getName();
        Identifier identifier = Identifier.create(database, tableName);

        Log log = connectorContext.getLog();
        log.info("Starting batch read from table: {}", tableName);

        // Get Paimon table
        Table paimonTable;
        try {
            paimonTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));
        } catch (Catalog.TableNotExistException e) {
            log.warn("Table {} does not exist, skipping batch read", tableName);
            return;
        }

        // Create read builder
        ReadBuilder readBuilder = paimonTable.newReadBuilder();

        // Create table scan to get splits
        TableScan tableScan = readBuilder.newScan();
        TableScan.Plan plan = stopController.call("plan finite scan", tableScan::plan);
        List<Split> splits = plan.splits();

        log.info("Table {} has {} splits to read", tableName, splits.size());

        // Get field names and types for conversion
        List<DataField> paimonFields = paimonTable.rowType().getFields();
        Map<String, TapField> tapFields = table.getNameFieldMap();

        // Read data from each split
        long totalRecords = 0;
        for (Split split : splits) {
            // Create record reader for this split
            try (RecordReader<InternalRow> reader = createFiniteReader(() -> readBuilder.newRead().createReader(split))) {
                List<io.tapdata.entity.event.TapEvent> events = new ArrayList<>();
                // Read records from this split using RecordReader.RecordIterator
                RecordReader.RecordIterator<InternalRow> iterator = reader.readBatch();

                while (iterator != null) {
                    InternalRow row;
                    while ((row = iterator.next()) != null) {
                        // Check RowKind to filter out intermediate states
                        // Only read final state data (INSERT and UPDATE_AFTER)
                        RowKind rowKind = row.getRowKind();
                        if (rowKind == RowKind.UPDATE_BEFORE || rowKind == RowKind.DELETE) {
                            // Skip intermediate states (UPDATE_BEFORE and DELETE)
                            // These are not final state data
                            continue;
                        }

                        // Convert InternalRow to Map
                        Map<String, Object> data = convertInternalRowToMap(row, paimonFields, tapFields);

                        // Create TapInsertRecordEvent
                        io.tapdata.entity.event.dml.TapInsertRecordEvent event =
                                new io.tapdata.entity.event.dml.TapInsertRecordEvent().init();
                        event.setTableId(tableName);
                        event.setAfter(data);

                        events.add(event);
                        totalRecords++;

                        // Send batch when size reached
                        if (events.size() >= eventBatchSize) {
                            acceptReadResult(eventsOffsetConsumer, events);
                            events = new ArrayList<>();
                        }
                    }

                    // Release current batch
                    iterator.releaseBatch();

                    // Read next batch
                    iterator = reader.readBatch();
                }

                // Send remaining events
                if (!events.isEmpty()) {
                    acceptReadResult(eventsOffsetConsumer, events);
                }

            }
        }

        log.info("Batch read completed for table: {}, total records: {}", tableName, totalRecords);
    }

    /**
     * Convert Paimon InternalRow to Map
     *
     * @param row          Paimon internal row
     * @param paimonFields Paimon field definitions
     * @param tapFields    TapData field definitions
     * @return data map
     */
    private Map<String, Object> convertInternalRowToMap(InternalRow row, List<DataField> paimonFields,
                                                         Map<String, TapField> tapFields) {
        int fieldCount = paimonFields.size();
        Map<String, Object> data = new LinkedHashMap<>(Math.max(16, (int) (fieldCount / 0.75f) + 1));

        for (int i = 0; i < fieldCount; i++) {
            DataField paimonField = paimonFields.get(i);
            String fieldName = paimonField.name();
            if (row.isNullAt(i)) {
                data.put(fieldName, null);
                continue;
            }
            data.put(fieldName, convertPaimonValueToJava(row, i, paimonField.type()));
        }

        return data;
    }

    /**
     * Convert Paimon value to Java object using direct {@link org.apache.paimon.types.DataTypeRoot}
     * enum dispatch (no per-row string switch) and direct {@link org.apache.paimon.types.LocalZonedTimestampType}
     * precision access (eliminating per-row regex parsing on TIMESTAMP_WITH_LOCAL_TIME_ZONE).
     */
    private Object convertPaimonValueToJava(InternalRow row, int pos, DataType dataType) {
        switch (dataType.getTypeRoot()) {
            case BOOLEAN:
                return row.getBoolean(pos);
            case TINYINT:
                return row.getByte(pos);
            case SMALLINT:
                return row.getShort(pos);
            case INTEGER:
                return row.getInt(pos);
            case BIGINT:
                return row.getLong(pos);
            case FLOAT:
                return row.getFloat(pos);
            case DOUBLE:
                return row.getDouble(pos);
            case DECIMAL: {
                Decimal decimal;
                if (dataType instanceof DecimalType) {
                    DecimalType decimalType = (DecimalType) dataType;
                    decimal = row.getDecimal(pos, decimalType.getPrecision(), decimalType.getScale());
                } else {
                    Pair<Integer, Integer> fieldPrecisionAndScale = getFieldPrecisionAndScale(dataType.asSQLString());
                    decimal = row.getDecimal(pos, fieldPrecisionAndScale.getLeft(), fieldPrecisionAndScale.getRight());
                }
                return decimal != null ? decimal.toBigDecimal() : null;
            }
            case DATE:
                int days = row.getInt(pos);
                // The PDK DATE codec supports LocalDateTime, but not LocalDate.
                // Avoid java.sql.Date's Gregorian cutover and default timezone conversion.
                return LocalDate.ofEpochDay(days).atStartOfDay();
            case TIMESTAMP_WITHOUT_TIME_ZONE: {
                Timestamp timestamp;
                if (dataType instanceof TimestampType) {
                    timestamp = row.getTimestamp(pos, ((TimestampType) dataType).getPrecision());
                } else {
                    Integer fraction = getFieldFraction(dataType.asSQLString());
                    timestamp = row.getTimestamp(pos, fraction);
                }
                return timestamp != null ? timestamp.toLocalDateTime() : null;
            }
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE: {
                Timestamp timestamp;
                if (dataType instanceof org.apache.paimon.types.LocalZonedTimestampType) {
                    timestamp = row.getTimestamp(pos,
                            ((org.apache.paimon.types.LocalZonedTimestampType) dataType).getPrecision());
                } else if (dataType instanceof TimestampType) {
                    timestamp = row.getTimestamp(pos, ((TimestampType) dataType).getPrecision());
                } else {
                    Integer fraction = getFieldFraction(dataType.asSQLString());
                    timestamp = row.getTimestamp(pos, fraction);
                }
                return timestamp != null ? timestamp.toLocalDateTime().atZone(ZoneOffset.UTC) : null;
            }
            case TIME_WITHOUT_TIME_ZONE:
                return LocalTime.ofNanoOfDay(row.getInt(pos) * 1000_000L).atDate(LocalDate.ofYearDay(1970, 1));
            case BINARY:
            case VARBINARY:
                return row.getBinary(pos);
            default:
                BinaryString binaryString = row.getString(pos);
                return binaryString != null ? binaryString.toString() : null;
        }
    }

    /**
     * Count records in Paimon table
     *
     * @param table table definition
     * @param log   logger
     * @return record count
     * @throws Exception if count fails
     */
    public long batchCount(TapTable table, Log log) throws Exception {
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("batchCount")) {
            return batchCountAdmitted(table, log);
        }
    }

    private long batchCountAdmitted(TapTable table, Log log) throws Exception {
        String database = config.getDatabase();
        String tableName = table.getName();
        Identifier identifier = Identifier.create(database, tableName);

        log.info("Counting records in table: {}", tableName);

        // Get Paimon table
        Table paimonTable;
        try {
            paimonTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));
        } catch (Catalog.TableNotExistException e) {
            log.warn("Table {} does not exist, returning count 0", tableName);
            return 0;
        }

        // Create read builder
        ReadBuilder readBuilder = paimonTable.newReadBuilder();

        // Create table scan to get splits
        TableScan tableScan = readBuilder.newScan();
        TableScan.Plan plan = stopController.call("plan finite scan", tableScan::plan);
        List<Split> splits = plan.splits();

        log.debug("Table {} has {} splits to count", tableName, splits.size());

        // Count records from all splits
        long totalCount = 0;
        for (Split split : splits) {
            // Create record reader for this split
            try (RecordReader<InternalRow> reader = createFiniteReader(() -> readBuilder.newRead().createReader(split))) {
                // Read records from this split
                RecordReader.RecordIterator<InternalRow> iterator = reader.readBatch();

                while (iterator != null) {
                    InternalRow row;
                    while ((row = iterator.next()) != null) {
                        // Check RowKind to filter out intermediate states
                        // Only count final state data (INSERT and UPDATE_AFTER)
                        RowKind rowKind = row.getRowKind();
                        if (rowKind == RowKind.INSERT || rowKind == RowKind.UPDATE_AFTER) {
                            totalCount++;
                        }
                    }

                    // Release current batch
                    iterator.releaseBatch();

                    // Read next batch
                    iterator = reader.readBatch();
                }

            }
        }

        log.info("Table {} has {} records", tableName, totalCount);
        return totalCount;
    }

    /**
     * Execute the connector's read-only Paimon SQL subset.
     *
     * <p>SQL is parsed and converted to a Paimon predicate before a scan is planned. Unsupported
     * syntax is rejected, so this method never silently turns a failed filter into a full-table
     * scan.
     */
    public Object executeQuery(String sql, Log log) throws Exception {
        return executeQuery(sql, Collections.emptyMap(), log);
    }

    public Object executeQuery(String sql, Map<String, Object> params, Log log) throws Exception {
        Map<String, Object> options = new java.util.HashMap<>();
        if (params != null) { options.putAll(params); }
        options.putIfAbsent("allowFullScan", config.getQueryAllowFullScan());
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("executeQuery")) {
            PaimonQueryLimits limits = new PaimonQueryLimits(options);
            return executeQueryAdmitted(sql, limits, log, null, 0);
        }
    }

    /** Uses the existing executeCommand callback to stream unordered rows; callback failures stop the reader. */
    public void executeQueryBatches(String sql, Map<String, Object> params, Log log,
                                    java.util.function.Consumer<Object> consumer, int batchSize) throws Exception {
        if (batchSize <= 0) throw new IllegalArgumentException("batchSize must be positive");
        Map<String, Object> options = new java.util.HashMap<>();
        if (params != null) options.putAll(params);
        options.putIfAbsent("allowFullScan", config.getQueryAllowFullScan());
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("executeQuery")) {
            executeQueryAdmitted(sql, new PaimonQueryLimits(options), log, consumer, batchSize);
        }
    }

    private Object executeQueryAdmitted(String sql, PaimonQueryLimits limits, Log log,
                                         java.util.function.Consumer<Object> consumer, int batchSize) throws Exception {
        limits.check();
        String tableName = PaimonSqlQueryParser.tableName(sql);
        Identifier identifier = Identifier.create(config.getDatabase(), tableName);
        Table paimonTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));
        limits.check();
        PaimonSqlQueryParser.ParsedQuery query = PaimonSqlQueryParser.parse(sql, paimonTable.rowType());
        if (!tableName.equals(query.tableName())) {
            throw new IllegalArgumentException("Paimon SQL table name changed during parsing");
        }
        PaimonQueryPlan queryPlan = query.plan();
        if (queryPlan == null) {
            java.util.Map<String, String> column = new java.util.LinkedHashMap<>();
            column.put("name", "value"); column.put("type", "BIGINT");
            limits.publishColumns(java.util.Collections.singletonList(column));
        } else {
            limits.publishColumns(queryPlan.resultColumns());
        }
        if (queryPlan == null && !query.countQuery()) {
            throw new IllegalStateException("Paimon row query requires a query plan");
        }
        if (queryPlan == null || queryPlan.legacyRows()) { limits = limits.forLegacyQuery(); }
        if (queryPlan != null && !limits.allowFullScan
                && !queryPlan.hasPruningFilter(paimonTable.partitionKeys(), paimonTable.primaryKeys())) {
            if (paimonTable.partitionKeys().isEmpty() && paimonTable.primaryKeys().isEmpty()) {
                throw new IllegalArgumentException("Paimon table '" + tableName
                        + "' has no partition key or primary key, so the key-filter requirement cannot be satisfied; "
                        + "set params.allowFullScan=true only if a full scan is intended");
            }
            throw new IllegalArgumentException("Paimon executeQuery requires a filter on a partition key or leading primary key. "
                    + "For OR conditions, constrain every branch (or rewrite same-key alternatives as IN); "
                    + "set params.allowFullScan=true only if a full scan is intended");
        }
        ReadBuilder readBuilder = paimonTable.newReadBuilder();
        if (query.predicate() != null) { readBuilder.withFilter(query.predicate()); }
        // Keep WHERE columns in the projection so executeFilter can evaluate the full predicate.
        java.util.Set<Integer> projectedColumns = new java.util.LinkedHashSet<>();
        if (queryPlan != null) {
            for (int index : queryPlan.projection()) { projectedColumns.add(index); }
        }
        PaimonQueryPlan.addPredicateColumns(query.predicate(), projectedColumns);
        if (projectedColumns.isEmpty()) { projectedColumns.add(0); }
        int[] projection = projectedColumns.stream().mapToInt(Integer::intValue).toArray();
        readBuilder.withProjection(projection);
        limits.check();
        TableScan.Plan plan = stopController.call("plan filtered scan", () -> readBuilder.newScan().plan());
        limits.check();
        TableRead tableRead = readBuilder.newRead().executeFilter();
        PaimonQueryPlan.Accumulator accumulator = queryPlan == null ? null : queryPlan.accumulator(limits, projection);
        boolean streaming = consumer != null && queryPlan != null && queryPlan.streamable();
        long readRows = 0;
        long count = 0;
        try {
            for (Split split : plan.splits()) {
                limits.check();
                try (RecordReader<InternalRow> reader = createFiniteReader(() -> tableRead.createReader(split))) {
                    limits.check();
                    RecordReader.RecordIterator<InternalRow> iterator;
                    while ((iterator = reader.readBatch()) != null) {
                        try {
                            limits.check();
                            InternalRow row;
                            while ((row = iterator.next()) != null) {
                                if ((readRows & 1023) == 0) limits.check();
                                if (readRows >= limits.maxScanRows) { throw limits.exceeded("maxScanRows", limits.maxScanRows); }
                                readRows++;
                                RowKind rowKind = row.getRowKind();
                                if (rowKind == RowKind.UPDATE_BEFORE || rowKind == RowKind.DELETE) { continue; }
                                count++;
                                if (accumulator != null) {
                                    accumulator.add(row);
                                    if (streaming && accumulator.bufferedRows() >= batchSize) {
                                        consumer.accept(accumulator.drain());
                                    }
                                }
                            }
                        } finally {
                            iterator.releaseBatch();
                        }
                        limits.check();
                    }
                }
            }
            limits.check();
            Object result = query.countQuery() ? count : accumulator.finish();
            limits.check();
            if (consumer != null) {
                if (result instanceof List) {
                    List<?> rows = (List<?>) result;
                    for (int offset = 0; offset < rows.size(); offset += batchSize) {
                        limits.check();
                        consumer.accept(new java.util.ArrayList<>(rows.subList(offset,
                                (int) Math.min((long) offset + batchSize, rows.size()))));
                    }
                    if (rows.isEmpty() && (!streaming || count == 0)) consumer.accept(Collections.emptyList());
                } else {
                    consumer.accept(result);
                }
                return null;
            }
            return result;
        } finally {
            log.info("Paimon executeQuery table={}, splits={}, projectedColumns={}, readRows={}, matchedRows={}, groups={}, elapsedMs={}",
                    tableName, plan.splits().size(), projection.length, readRows, count,
                    accumulator == null ? 0 : accumulator.groupCount(), limits.elapsedMillis());
        }
    }

    /**
     * Query records by advance filter
     *
     * @param table    table definition
     * @param filter   advance filter with conditions
     * @param consumer consumer for filter results
     * @param log      logger
     * @throws Exception if query fails
     */
    public void queryByAdvanceFilter(TapTable table, io.tapdata.pdk.apis.entity.TapAdvanceFilter filter,
                                     java.util.function.Consumer<io.tapdata.pdk.apis.entity.FilterResults> consumer,
                                     Log log) throws Exception {
        // 查询 reader 与结果回调均持有准入；STOP 必须等待查询退出才能清理 Catalog。
        try (PaimonServiceLifecycle.Ingress ignored = enterIngress("queryByAdvanceFilter")) {
            queryByAdvanceFilterAdmitted(table, filter, consumer, log);
        }
    }

    private void queryByAdvanceFilterAdmitted(TapTable table,
            io.tapdata.pdk.apis.entity.TapAdvanceFilter filter,
            java.util.function.Consumer<io.tapdata.pdk.apis.entity.FilterResults> consumer,
            Log log) throws Exception {
        String database = config.getDatabase();
        String tableName = table.getName();
        Identifier identifier = Identifier.create(database, tableName);

        log.info("Querying table {} with advance filter", tableName);

        // Get Paimon table
        Table paimonTable;
        try {
            paimonTable = stopController.call("catalog getTable", () -> catalog.getTable(identifier));
        } catch (Catalog.TableNotExistException e) {
            log.warn("Table {} does not exist, skipping query", tableName);
            return;
        }

        // Get field names and types for conversion
        List<DataField> paimonFields = paimonTable.rowType().getFields();
        Map<String, TapField> tapFields = table.getNameFieldMap();

        // Create read builder
        ReadBuilder readBuilder = paimonTable.newReadBuilder();

        // Create batch scan
        TableScan tableScan = readBuilder.newScan();
        TableRead tableRead = readBuilder.newRead();

        // Plan all splits
        Plan plan = stopController.call("plan finite scan", tableScan::plan);
        List<Split> splits = plan.splits();

        log.debug("Table {} has {} splits to query", tableName, splits.size());

        // Determine batch size
        int batchSize = filter != null && filter.getBatchSize() != null && filter.getBatchSize() > 0
            ? filter.getBatchSize() : DEFAULT_QUERY_BATCH_SIZE;

        // Determine limit and skip
        int limit = filter != null && filter.getLimit() != null ? filter.getLimit() : Integer.MAX_VALUE;
        int skip = filter != null && filter.getSkip() != null ? filter.getSkip() : 0;

        io.tapdata.pdk.apis.entity.FilterResults filterResults = new io.tapdata.pdk.apis.entity.FilterResults();
        int skippedCount = 0;
        int returnedCount = 0;

        // Read records from all splits
        outerLoop:
        for (Split split : splits) {
            // Create record reader for this split
            try (RecordReader<InternalRow> reader = createFiniteReader(() -> tableRead.createReader(split))) {
                // Read records from this split
                RecordReader.RecordIterator<InternalRow> iterator = reader.readBatch();

                while (iterator != null) {
                    InternalRow row;
                    while ((row = iterator.next()) != null) {
                        // Check if we've returned enough records
                        if (returnedCount >= limit) {
                            break outerLoop;
                        }

                        // Check RowKind to filter out intermediate states
                        // Only read final state data (INSERT and UPDATE_AFTER)
                        RowKind rowKind = row.getRowKind();
                        if (rowKind == RowKind.UPDATE_BEFORE || rowKind == RowKind.DELETE) {
                            // Skip intermediate states
                            continue;
                        }

                        // Convert InternalRow to Map
                        Map<String, Object> data = convertInternalRowToMap(row, paimonFields, tapFields);

                        // Apply filter conditions
                        if (matchesFilter(data, filter)) {
                            // Handle skip
                            if (skippedCount < skip) {
                                skippedCount++;
                                continue;
                            }

                            // Add to results
                            filterResults.add(data);
                            returnedCount++;

                            // Send batch when size reached
                            if (filterResults.resultSize() >= batchSize) {
                                acceptReadResult(consumer, filterResults);
                                filterResults = new io.tapdata.pdk.apis.entity.FilterResults();
                            }
                        }
                    }

                    // Release current batch
                    iterator.releaseBatch();

                    // Read next batch
                    iterator = reader.readBatch();
                }

            }
        }

        // Send remaining results
        if (filterResults.resultSize() > 0) {
            acceptReadResult(consumer, filterResults);
        }

        log.info("Query completed for table: {}, returned {} records", tableName, returnedCount);
    }

    /**
     * Check if data matches filter conditions
     * For now, we only support basic filtering (skip/limit)
     * Advanced filtering (where conditions) can be added later
     *
     * @param data   data map
     * @param filter advance filter
     * @return true if matches
     */
    private boolean matchesFilter(Map<String, Object> data, io.tapdata.pdk.apis.entity.TapAdvanceFilter filter) {
        // For now, we don't support where conditions in Paimon
        // All records match (filtering is done by skip/limit)
        return true;
    }

    @Override
    public void close() throws Exception {
        PaimonStopController operation = startCloseOperation();
        if (Thread.currentThread() == operation.worker) {
            // stop-drain callback 重入不能等待自己，也不能发布终态或释放 owner。
            return;
        }
        boolean interrupted = false;
        while (!operation.isFinished()) {
            try {
                // Required #5: If ingress/scheduler/DRAIN is blocked on Paimon compaction when entering
                // the cancellation grace window, proactively broadcast cancellation across all tables.
                if (!operation.businessDrained && operation.shouldEscalateDrainCancellation()) {
                    broadcastStopCompactionCancellation(operation);
                }
                if (operation.expired()) {
                    retainClose(operation, operation.timeoutFailure());
                    break;
                }
                operation.completed.await(Math.min(TimeUnit.MILLISECONDS.toNanos(50),
                        Math.max(1, operation.remainingNanos())), TimeUnit.NANOSECONDS);
                if (!operation.isFinished()) { logCloseProgress(operation, false); }
            } catch (InterruptedException interruption) {
                interrupted = true;
                recordCloseFailureAndFence(operation, interruption);
            } catch (Throwable controlFailure) {
                retainClose(operation, controlFailure);
            }
        }
        logTerminal(operation);
        Throwable failure = closeFailure(operation);
        if (interrupted) { Thread.currentThread().interrupt(); }
        if (failure != null) { rethrow(failure); }
    }

    private final java.util.concurrent.atomic.AtomicBoolean recoveryRunning = new java.util.concurrent.atomic.AtomicBoolean();

    /** The timer never performs native IO; a stuck service cannot block recovery of other services. */
    void requestRetainedRecovery() {
        if (PaimonStopResources.retainedRoot(stopController) != this
                || !stopController.isFinished() || !recoveryRunning.compareAndSet(false, true)) { return; }
        Thread recovery = new Thread(CLOSE_WORKER_THREAD_GROUP, () -> {
            try { recoverRetainedResources(); }
            finally { recoveryRunning.set(false); }
        }, "paimon-resource-recovery-" + serviceWriterOwner.substring(0, 8));
        recovery.setDaemon(true);
        recovery.setContextClassLoader(getClass().getClassLoader());
        recovery.start();
    }

    void recoverRetainedResources() {
        // Freeze ingress before checking quiescence; never race a late constructor or old close worker.
        lifecycle.beginStopping();
        if (!lifecycle.isQuiescent() || !stopController.beginRecovery()) { return; }
        boolean released = false;
        try {
            awaitSchedulerTermination(stopController);
            synchronized (this) {
                stopResources.recoverExcept(catalogScope);
                if (stopResources.size() != (catalogScope == null ? 0 : 1)) {
                    throw new IllegalStateException("Resource cleanup proof incomplete");
                }
                for (PaimonTableWriteContext context : tableWriteContexts.values()) {
                    if (!context.cleanupComplete()) { throw new IllegalStateException("Writer cleanup proof incomplete"); }
                }
                if (catalogScope != null && (catalogScope.hasUnpublishedAllocation()
                        || (catalog == null && catalogScope.hasResources()))) {
                    throw new IllegalStateException("Catalog allocation has no published close handle");
                }
                if (catalog != null) {
                    if (!catalogClosed) {
                        stopController.run("recovery close catalog", catalog::close);
                        catalogClosed = true;
                    }
                    catalog = null;
                }
                if (catalogScope != null) { catalogScope.completed(); catalogScope = null; }
                // All construction scopes and live contexts supplied positive close proofs.
                for (String tableKey : new ArrayList<>(physicalTableByLogicalTable.keySet())) {
                    unregisterPhysicalTableOwner(tableKey);
                }
                tableWriteContexts.clear();
                unsafeResourceOwners.clear();
                commitLocks.clear();
                drainingTables.clear();
                microBatchCoordinator.clear();
                clearAllTableDerivedCaches();
                dynamicSourceIngressGuards.clear();
                activeConnectorContext = null;
                boundTaskStateMap = null;
                flushOffsetCallback = null;
                released = true;
            }
            safeCloseInfo(closeLogFields(stopController, "recovery-complete"));
        } catch (Exception | LinkageError failure) {
            PaimonStopLog.offerError(log, closeLogFields(stopController, "recovery-pending"), failure);
        } finally {
            // The old business failure and STOP outcome stay immutable; only resource ownership changes.
            stopController.endRecovery(released);
        }
    }

    private PaimonStopController startCloseOperation() {
        synchronized (closeCoordinationLock) {
            if (closeOperation != null) { return closeOperation; }
            PaimonStopController operation = stopController;
            if (operation.isFinished()) {
                // C5: Even when pre-close retain() already finalized stopController, always stop
                // the async commit scheduler so core daemon threads never leak until JVM exit.
                shutdownAsyncCommitSchedulerBestEffort();
                closeOperation = operation;
                return operation;
            }
            // C2: Publish STOPPING on lifecycle BEFORE operation.start() so concurrent
            // flushScheduledTable() never sees stopController.isStarted()==true with lifecycle==RUNNING.
            lifecycle.beginStopping();
            operation.start();
            Thread worker = new Thread(CLOSE_WORKER_THREAD_GROUP, () -> performClose(operation),
                    "paimon-service-close-" + serviceWriterOwner.substring(0, 8));
            worker.setDaemon(true);
            operation.worker = worker;
            closeOperation = operation;
            worker.start();
            return operation;
        }
    }

    private void shutdownAsyncCommitSchedulerBestEffort() {
        try {
            asyncCommitScheduler.initiateShutdown();
        } catch (RuntimeException ignored) {
            // Non-blocking best-effort cleanup when stopController is already retained.
        }
    }

    private void performClose(PaimonStopController operation) {
        try { performCloseWorker(operation); }
        finally {
            // Paimon ExecutorUtils.gracefulShutdown 同样恢复中断；Connector 延迟到 worker
            // 最外层退出，以便有限预算内继续取得资源终止证明，不照搬 shutdownNow 后即返回。
            // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-common/src/main/java/org/apache/paimon/utils/ExecutorUtils.java#L63-L72
            if (operation.workerInterrupted) { Thread.currentThread().interrupt(); }
        }
    }

    private void performCloseWorker(PaimonStopController operation) {
        try {
            lifecycle.beginStopping();
            operation.checkAction("begin close worker");
            setClosePhase(operation, "<service>", "DRAIN");
            recordCloseFailure(operation, lifecycle.firstFailure());
            // Required #1 (Round 2): Cancel any detached DDL context immediately upon STOP start
            // (its business DRAIN already finished before detach) so ingress quiescence does not wait.
            cancelDetachedClosingContexts(operation);
            if (closeFailure(operation) != null || stickyWriteFailure.get() != null) {
                // Required #5: Prior failure already skips business drain; cancel all tables' compaction immediately.
                broadcastStopCompactionCancellation(operation);
            }
            awaitSchedulerTermination(operation);
            awaitLifecycleQuiescence(operation);
        } catch (Throwable shutdownFailure) {
            recordCloseFailure(operation, shutdownFailure);
            recordStickyFailure(shutdownFailure);
            // Without positive scheduler termination and lifecycle quiescence it is unsafe to close
            // writer/committer resources. Leave them fenced for process-level recovery.
            retainClose(operation, shutdownFailure);
            return;
        }

        // Do not take this monitor before lifecycle quiescence: admitted ingress may need a
        // synchronized helper before releasing its permit. Once quiescent, the monitor preserves
        // close-vs-init/DDL exclusion while the PDK caller reports progress until cleanup completes.
        synchronized (this) {
            if (!operation.isRetained()) { performDrainAndCleanup(operation); }
        }
    }

    private void performDrainAndCleanup(PaimonStopController operation) {
        try {
            // C1: Never drain/commit table buffers if a prior sticky write/lifecycle failure occurred
            // (a mid-batch conversion/validation error leaves partial rows in the native write buffer).
            boolean priorFailure = closeFailure(operation) != null || stickyWriteFailure.get() != null;
            if (!priorFailure) {
                for (String tableKey : new ArrayList<>(tableWriteContexts.keySet())) {
                    try {
                        setClosePhase(operation, tableKey, "DRAIN");
                        operation.checkAction("drain table");
                        flushTableInternal(tableKey, STOP_DRAIN_TRIGGER, true);
                    } catch (Throwable drainFailure) {
                        recordCloseFailure(operation, drainFailure);
                    }
                }
            }
            InterruptedException retryInterruption = cleanupInterruption.getAndSet(null);
            if (retryInterruption != null) {
                recordCloseFailure(operation, retryInterruption);
            }
            recordCloseFailure(operation, lifecycle.firstFailure());

            finalizePendingCompactions(operation);
            if (closeFailure(operation) == null) {
                try {
                    setClosePhase(operation, "<service>", "DRAIN");
                    List<PaimonMicroBatchCoordinator.CallbackReservation> ready =
                            new ArrayList<>(
                                    microBatchCoordinator.reservedButNotStartedCallbacks());
                    ready.addAll(microBatchCoordinator.reserveReadyCallbacks());
                    executeCallbacks(ready, true);
                } catch (Throwable callbackFailure) {
                    recordCloseFailure(operation, callbackFailure);
                }
            }
        } catch (Throwable drainFailure) {
            recordCloseFailure(operation, drainFailure);
        } finally {
            operation.businessDrained = true;
            try {
                cleanupGracefully(operation, closeFailure(operation) == null);
            } catch (Throwable cleanupFailure) {
                recordCloseFailure(operation, cleanupFailure);
            }
            if (operation.isRetained()) { return; }
            dynamicSourceIngressGuards.clear();
            activeConnectorContext = null;
            boundTaskStateMap = null;
            flushOffsetCallback = null;
            publishCloseCompletion(operation);
        }
    }

    /**
     * A table that depends on compaction owes the compaction result of every business commit,
     * including those an earlier scheduler commit confirmed and whose offset callback STOP still
     * owns: no writer runs after STOP, so unpublished level-0 rows would stay unreadable.
     */
    private void finalizePendingCompactions(PaimonStopController operation) {
        if (closeFailure(operation) != null) {
            return;
        }
        for (Map.Entry<String, PaimonTableWriteContext> entry
                : new LinkedHashMap<>(tableWriteContexts).entrySet()) {
            PaimonTableWriteContext context = entry.getValue();
            if (!context.needsFinalCompaction()) {
                continue;
            }
            try {
                setClosePhase(operation, entry.getKey(), "FINAL_COMPACTION");
                operation.checkAction("final compaction");
                context.commitFinalCompaction();
            } catch (Throwable failure) {
                recordCloseFailure(operation, failure);
            }
        }
    }

    /**
     * Required #5: Non-blocking broadcast cancelling compaction across all registered tables in
     * parallel so one slow table never starves other tables from receiving cancellation.
     */
    private void broadcastStopCompactionCancellation(PaimonStopController operation) {
        if (!stopCompactionBroadcasted.compareAndSet(false, true)) {
            return;
        }
        boolean cancelledAny = false;
        for (PaimonTableWriteContext context : tableWriteContexts.values()) {
            try {
                cancelledAny |= context.requestStopCompactionCancellation(serviceStopCancelToken);
            } catch (RuntimeException ignored) {
                // Individual table closeForStop() still audits and handles errors fail-closed.
            }
        }
        // Required #1 (Round 2): Also cancel any context currently detached in an in-progress DDL close.
        cancelledAny |= cancelDetachedClosingContextsInternal();
        if (cancelledAny) {
            safeCloseInfo(closeLogFields(operation, "cancel-requested"));
        }
    }

    private void cancelDetachedClosingContexts(PaimonStopController operation) {
        if (cancelDetachedClosingContextsInternal()) {
            safeCloseInfo(closeLogFields(operation, "cancel-requested"));
        }
    }

    private boolean cancelDetachedClosingContextsInternal() {
        boolean cancelledAny = false;
        for (PaimonTableWriteContext detached : closingContexts) {
            try {
                cancelledAny |= detached.requestStopCompactionCancellation(serviceStopCancelToken);
            } catch (RuntimeException ignored) {
                // Detached DDL close still enforces physical termination fail-closed.
            }
        }
        return cancelledAny;
    }

    private void cleanupGracefully(PaimonStopController operation, boolean businessBarrier) throws Exception {
        // Required #5: Broadcast compaction cancellation across ALL tables first so multi-table
        // compactions unwind concurrently instead of blocking serially table-by-table.
        broadcastStopCompactionCancellation(operation);
        Throwable failure = null;
        for (Map.Entry<String, PaimonTableWriteContext> entry :
                new LinkedHashMap<>(tableWriteContexts).entrySet()) {
            String tableKey = entry.getKey();
            PaimonTableWriteContext context = entry.getValue();
            operation.checkAction("cleanup table");
            try {
                // 取消停机期强制 Compaction：业务 DRAIN 屏障完成后不再执行额外 prepareFinalCommit(true)，
                // 直接受控取消并等待物理退场，随后按 writer -> committer -> spill fail-closed 收尾。
                final boolean[] tableCancelRequested = {false};
                PaimonTableWriteContext.StopOutcome result = context.closeForStop(
                        businessBarrier && closeFailure(operation) == null,
                        new PaimonTableWriteContext.CloseObserver() {
                            @Override
                            public void phase(String phase) { setClosePhase(operation, tableKey, phase); }
                            @Override
                            public void compactionDiscarded(long identifier, Throwable failure) {
                                PaimonStopLog.offer(log, closeLogFields(operation, "compaction-discarded")
                                        + " identifier=" + identifier, failure);
                            }
                            @Override
                            public void compactionTerminated() { safeCloseInfo(closeLogFields(operation,
                                        tableCancelRequested[0] || operation.finalCancellationRequested()
                                                ? "cancel-terminated" : "compaction-terminated")); }
                            @Override
                            public void compactionCancellationRequested() {
                                tableCancelRequested[0] = true;
                                safeCloseInfo(closeLogFields(operation, "cancel-requested"));
                            }
                            @Override
                            public void spillClosed() { safeCloseInfo(closeLogFields(operation, "spill-closed") + " dirs=" + context.spillDirs()); }
                        });
                if (result == PaimonTableWriteContext.StopOutcome.SUCCESS_COMPACTION_DISCARDED) {
                    operation.discardedTables++;
                }
            } catch (Throwable contextFailure) {
                PaimonStopLog.offerError(log, closeLogFields(operation, "table-close-failed"), contextFailure);
                failure = appendFailure(failure, contextFailure);
            } finally {
                if (context.cleanupComplete() && !operation.isRetained()) {
                    tableWriteContexts.remove(tableKey, context);
                    try {
                        unregisterPhysicalTableOwner(tableKey);
                    } catch (Throwable unregisterFailure) {
                        unsafeResourceOwners.add(tableKey);
                        failure = appendFailure(failure, unregisterFailure);
                    }
                } else {
                    unsafeResourceOwners.add(tableKey);
                }
            }
        }
        if (!unsafeResourceOwners.isEmpty() || !tableWriteContexts.isEmpty()
                || stopResources.size() > (catalogScope == null ? 0 : 1)) {
            retainClose(operation, failure == null ? new IllegalStateException("Resource close proof incomplete") : failure);
            return;
        }
        operation.checkAction("publish cleanup proof");
        for (String tableKey : new ArrayList<>(physicalTableByLogicalTable.keySet())) {
            if (!unsafeResourceOwners.contains(tableKey) && !tableWriteContexts.containsKey(tableKey)) {
                try {
                    unregisterPhysicalTableOwner(tableKey);
                } catch (Throwable unregisterFailure) {
                    unsafeResourceOwners.add(tableKey);
                    failure = appendFailure(failure, unregisterFailure);
                }
            }
        }
        if (!unsafeResourceOwners.isEmpty() || !physicalTableByLogicalTable.isEmpty()) {
            retainClose(operation, failure == null ? new IllegalStateException("Physical owner release proof incomplete") : failure);
            return;
        }
        commitLocks.clear();
        drainingTables.clear();
        microBatchCoordinator.clear();
        clearAllTableDerivedCaches();
        if (catalog != null && tableWriteContexts.isEmpty() && unsafeResourceOwners.isEmpty()) {
            setClosePhase(operation, "<service>", "CLOSE_SERVICE");
            try {
                operation.run("close catalog", catalog::close);
                catalogClosed = true;
                operation.checkAction("publish catalog close proof");
                catalog = null;
                if (catalogScope != null) { catalogScope.completed(); catalogScope = null; }
            } catch (Throwable catalogFailure) {
                failure = appendFailure(failure, catalogFailure);
                retainClose(operation, failure);
            }
        }
        if (failure != null) { rethrow(failure); }
    }

    private void setClosePhase(PaimonStopController operation, String tableKey, String phase) {
        PaimonStopController.Progress previous = operation.progress;
        if (operation.startLogged && previous.tableKey.equals(tableKey) && previous.phase.equals(phase)) { return; }
        operation.progress = new PaimonStopController.Progress(tableKey, phase, operation.now());
        logCloseProgress(operation, true);
    }

    private void logCloseProgress(PaimonStopController operation, boolean transition) {
        long now = operation.now();
        long previous = operation.lastProgressLog.get();
        if (!transition && (now - previous < TimeUnit.SECONDS.toNanos(STOP_PROGRESS_INTERVAL_SECONDS)
                || !operation.lastProgressLog.compareAndSet(previous, now))) { return; }
        if (transition) { operation.lastProgressLog.set(now); }
        String event = transition ? (operation.startLogged ? "phase-changed" : "start") : "waiting";
        operation.startLogged = true;
        safeCloseInfo(closeLogFields(operation, event));
    }

    private String closeLogFields(PaimonStopController operation, String event) {
        long now = operation.now();
        PaimonStopController.Progress progress = operation.progress;
        return "[paimon-stop] event=" + event + " table=" + progress.tableKey + " owner=" + serviceWriterOwner
                + " phase=" + progress.phase + " elapsedMs=" + TimeUnit.NANOSECONDS.toMillis(now - operation.startedNanos)
                + " phaseElapsedMs=" + TimeUnit.NANOSECONDS.toMillis(now - progress.startedNanos)
                + operation.diagnostics();
    }

    private void safeCloseInfo(String message) { PaimonStopLog.offer(log, message, null); }

    private void retainClose(PaimonStopController operation, Throwable failure) {
        operation.retain(failure, this);
        // C5: Ensure background async commit scheduler core threads are released on retain.
        shutdownAsyncCommitSchedulerBestEffort();
        logTerminal(operation);
    }

    private void publishCloseCompletion(PaimonStopController operation) {
        if (operation.isFinished()) { return; }
        if (operation.expired() || !stopResources.isEmpty() || !unsafeResourceOwners.isEmpty()
                || !tableWriteContexts.isEmpty() || catalog != null) {
            retainClose(operation, operation.expired() ? operation.timeoutFailure()
                    : operation.failure() != null ? operation.failure()
                    : new IllegalStateException("Resource close proof incomplete"));
            return;
        }
        lifecycle.publishClosed(operation.failure());
        operation.complete(operation.failure());
        logTerminal(operation);
    }

    private void logTerminal(PaimonStopController operation) {
        PaimonStopController.Terminal terminal = operation.terminal();
        if (terminal == null || !operation.terminalLogged.compareAndSet(false, true)) { return; }
        String outcome = terminal.retained ? "FAILED_RETAINED" : terminal.failure != null ? "FAILED"
                : terminal.discardedTables > 0 ? "SUCCESS_COMPACTION_DISCARDED" : "SUCCESS";
        if (terminal.retained && terminal.timedOut) {
            PaimonStopLog.offer(log, "[paimon-stop] event=timeout-retained owner=" + serviceWriterOwner
                    + " phase=" + terminal.phase + " table=" + terminal.table + terminal.diagnostics
                    + " message=STOP 失败返回；资源/owner保留；等待安全回收", terminal.failure);
        }
        PaimonStopLog.offer(log, "[paimon-stop] event=finished outcome=" + outcome
                + " owner=" + serviceWriterOwner + " phase=" + terminal.phase + " table=" + terminal.table
                + " elapsedMs=" + TimeUnit.NANOSECONDS.toMillis(terminal.elapsedNanos)
                + " discardedTables=" + terminal.discardedTables + " inFlight=" + terminal.inFlight
                + terminal.diagnostics
                + " droppedLogs=" + PaimonStopLog.droppedCount()
                + (terminal.failure == null ? " message=正常退出" : " message=退出失败")
                + (terminal.retained ? " resources=隔离等待安全回收" : ""), terminal.failure);
    }

    private void awaitSchedulerTermination(PaimonStopController operation) {
        while (true) {
            operation.checkAction("await scheduler termination");
            try {
                if (asyncCommitScheduler.shutdownAndAwait(
                        50, TimeUnit.MILLISECONDS)) {
                    return;
                }

            } catch (InterruptedException interruption) {
                recordCloseFailure(operation, interruption);
                Thread.interrupted();
            }
        }
    }

    private void awaitLifecycleQuiescence(PaimonStopController operation) {
        while (!lifecycle.isQuiescent()) {
            operation.checkAction("await lifecycle quiescence");
            try {
                // H1: Timed quiescence poll so close worker observes STOP timeout instead of parking forever.
                lifecycle.awaitQuiescence(50L);
            } catch (InterruptedException interruption) {
                recordCloseFailure(operation, interruption);
                Thread.interrupted();
            }
        }
    }

    private static ThreadGroup createCloseWorkerThreadGroup() {
        ThreadGroup root = Thread.currentThread().getThreadGroup();
        while (root.getParent() != null) {
            root = root.getParent();
        }
        return new ThreadGroup(root, "paimon-service-close-workers");
    }

    private void recordCloseFailureAndFence(PaimonStopController operation, Throwable failure) {
        operation.recordFailure(failure);
        stickyWriteFailure.compareAndSet(null, failure);
    }
    private void recordCloseFailure(PaimonStopController operation, Throwable failure) {
        if (failure instanceof InterruptedException && Thread.currentThread() == operation.worker) {
            operation.workerInterrupted = true;
        }
        operation.recordFailure(failure);
    }
    private Throwable closeFailure(PaimonStopController operation) { return operation.failure(); }

    private PaimonServiceLifecycle.Ingress enterIngress(String action) throws Exception {
        if (stopController.isFinished() && stopController.failure() != null) { rethrow(stopController.failure()); }
        if (stopController.isStarted()) { throw new ServiceStoppingException("Paimon service is stopping: " + action); }
        stopController.checkAction(action);
        return lifecycle.enter(action,
                () -> new ServiceStoppingException("Paimon service rejects " + action));
    }

    private static final class ServiceStoppingException extends IllegalStateException {
        private ServiceStoppingException(String message) {
            super(message);
        }
    }

    private RecordReader<InternalRow> createFiniteReader(
            PaimonStopController.CheckedSupplier<RecordReader<InternalRow>> factory) throws Exception {
        PaimonStopResources.Scope scope = stopResources.scope("finite reader", stopController);
        try { return new PaimonGuardedReader<>(scope.create("allocate reader", factory), scope); }
        catch (Exception | Error failure) {
            if (scope.hasResources()) { scope.retain(failure); } else { scope.completed(); }
            throw failure;
        }
    }
    private <T> void acceptReadResult(java.util.function.Consumer<T> consumer, T value) throws Exception {
        stopController.run("finite reader callback", () -> consumer.accept(value));
    }
    private <T> void acceptReadResult(java.util.function.BiConsumer<T, Object> consumer, T value) throws Exception {
        stopController.run("finite reader callback", () -> consumer.accept(value, null));
    }

    private static Throwable appendFailure(Throwable first, Throwable next) {
        return PaimonFailures.append(first, next);
    }

    public synchronized void setFlushOffsetCallback(Consumer<Object> flushOffsetCallback) {
        PaimonServiceLifecycle.State state = lifecycle.state();
        if (state != PaimonServiceLifecycle.State.NEW) {
            if (this.flushOffsetCallback == flushOffsetCallback) {
                return;
            }
            throw new IllegalStateException(
                    "flushOffsetCallback cannot be replaced while Paimon service is " + state);
        }
        this.flushOffsetCallback = flushOffsetCallback;
    }

}
