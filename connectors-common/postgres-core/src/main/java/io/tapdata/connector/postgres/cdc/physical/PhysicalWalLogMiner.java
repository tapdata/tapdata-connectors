package io.tapdata.connector.postgres.cdc.physical;

import com.google.common.collect.Lists;
import io.tapdata.common.ResultSetConsumer;
import io.tapdata.common.concurrent.ConcurrentProcessor;
import io.tapdata.common.concurrent.TapExecutors;
import io.tapdata.common.concurrent.exception.ConcurrentProcessorApplyException;
import io.tapdata.connector.postgres.PostgresJdbcContext;
import io.tapdata.connector.postgres.config.PostgresConfig;
import io.tapdata.connector.postgres.cdc.AbstractWalLogMiner;
import io.tapdata.connector.postgres.cdc.NormalRedo;
import io.tapdata.entity.event.TapBaseEvent;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapPdkRetryableEx;
import io.tapdata.kit.EmptyKit;
import io.tapdata.kit.ErrorKit;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.copy.CopyDual;
import org.postgresql.core.BaseConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.postgresql.replication.ReplicationType;
import org.postgresql.core.v3.replication.V3PGReplicationStream;
import org.postgresql.util.PSQLException;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static io.tapdata.connector.postgres.cdc.physical.WalConstants.*;

/**
 * Streams raw physical WAL from a physical replication slot and decodes it
 * entirely in-process (no logical-decoding plugin) into committed DML events.
 *
 * <p>The pipeline is {@code stream bytes -> WalPageDecoder -> XLogRecord ->
 * HeapRmgrDecoder}. Heap changes are buffered per transaction and only flushed
 * to the consumer when the matching {@code RM_XACT} COMMIT record is seen, so
 * aborted transactions are never emitted. Completeness of UPDATE before-images
 * and DELETE old values depends on {@code wal_level=logical} plus the table's
 * REPLICA IDENTITY; when the old tuple is not logged the after-image is still
 * emitted and the before-image is left null (graceful degradation).</p>
 *
 * @author Jarad
 */
public class PhysicalWalLogMiner extends AbstractWalLogMiner {
    public static final class RecoveryState {
        private long generation;
        private boolean recovering;
        private boolean unsafe;

        public synchronized long begin() {
            unsafe = false;
            recovering = true;
            return ++generation;
        }

        public synchronized boolean isRecovering() {
            return recovering;
        }

        synchronized long generation() {
            return generation;
        }

        synchronized void markUnsafe() {
            begin();
            unsafe = true;
        }

        synchronized boolean complete(long expectedGeneration) {
            if (!recovering || unsafe || generation != expectedGeneration) {
                return false;
            }
            recovering = false;
            return true;
        }
    }

    private RecoveryState recoveryState = new RecoveryState();
    private long recoveryStreamGeneration;
    private long recoveryStreamStartLsn;
    private int recoveryStreamTimeline;

    public void useRecoveryState(RecoveryState state) {
        recoveryState = Objects.requireNonNull(state);
    }

    public boolean isTimelineRecoveryInProgress() {
        return recoveryState.isRecovering();
    }

    public boolean requiresConfiguredSourceReconnect() {
        TimelineSource source = activeTimelineSource;
        return source != null && postgresConfig != null
                && (!Objects.equals(source.host, postgresConfig.getHost()) || source.port != postgresConfig.getPort());
    }

    private static final long PG_EPOCH_MICROS = 946684800L * 1_000_000L;
    private static final long HEARTBEAT_INTERVAL_MS = 1000L;
    private static final int DECODE_THREADS = 8;
    private static final int DECODE_QUEUE_SIZE = 32;
    /* Diagnostic guard: surface a warning (not an error) when uncommitted heap
     * changes pile up, which is the signature of transactions whose COMMIT we
     * never match (e.g. very long-running transactions) and a potential OOM. */
    private static final long PENDING_REDO_WARN_THRESHOLD = 1_000_000L;
    private static final long PENDING_WARN_INTERVAL_MS = 30_000L;
    private static final long REPLICATION_STATUS_INTERVAL_MS = 5_000L;
    private static final int SPILL_STREAM_RESET_INTERVAL = 10_000;
    /* Consecutive failed timeline probes before a stalled WAL stream hands the
     * restart to the task framework (see probeStallIfDue). */
    private static final int STALL_PROBE_FAILURE_LIMIT = 3;
    /* Consecutive rapid stall-recovery cycles before the miner gives up and
     * hands the restart to the task framework (see startMiner recovery loop). */
    private static final int STALL_RECOVERY_LIMIT = 3;
    /* Consecutive idle probes in ancestor catch-up mode before the miner treats
     * the catch-up as stalled: the ancestor WAL segments are missing on every
     * node (recycled or overwritten by the same-numbered segment on a later
     * timeline), so the walsender can never deliver past the gap and the
     * catch-up can never converge. Waiting longer does not help. By default
     * this fails the task (see isUnsafeTimelineResumeEnabled); only an
     * explicit operator opt-in falls back to skipping the gap. */
    private static final int ANCESTOR_CATCHUP_STALL_LIMIT = 3;
    /* Per-xid in-memory limit before spilling to disk to survive multi-million-row
     * transactions without OOM. ObjectOutputStream writes NormalRedo sequentially
     * (NormalRedo is already Serializable); the files are read back via streaming
     * k-way merge on COMMIT and deleted. Set via TAPDATA_WAL_SPILL_THRESHOLD (default 500K). */
    private static final long PER_XID_SPILL_THRESHOLD_DEFAULT = 500_000L;
    private static final long[] EMPTY_SUBXACTS = new long[0];
    /* How often to surface the running tally of UPDATE/DELETE whose before-image
     * could not be recovered (page-state cache miss under wal_level=replica). */
    private static final long NULL_IMAGE_WARN_INTERVAL_MS = 30_000L;
    /* One-off probe SQL shared by the base-context and per-node timeline/LSN
     * queries below. */
    private static final String CURRENT_WAL_FLUSH_LSN_SQL =
            "SELECT CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_flush_lsn() END";
    private static final String TIMELINE_FROM_WAL_FILE_SQL =
            "SELECT substring(pg_walfile_name(CASE WHEN pg_is_in_recovery() "
                    + "THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_flush_lsn() END), 1, 8)";
    private static final String TIMELINE_FROM_WAL_RECEIVER_SQL =
            "SELECT COALESCE((SELECT received_tli FROM pg_stat_wal_receiver LIMIT 1), 0)";
    private static final String TIMELINE_FROM_CONTROL_SQL = "SELECT timeline_id FROM pg_control_checkpoint()";

    private String slotName;
    private String startLsn;
    private int savedTimeline;       // timeline ID from the restored offset, or 0 if unknown
    private int currentTimeline;     // current PG timeline from pg_control_checkpoint()
    private long currentTimelineSwitchPoint;
    private long currentTimelineStartPoint;
    private boolean timelineChanged; // true when timeline changed — skips look-back
    private String timelineHistoryReadError;
    private List<TimelineHistoryEntry> timelineHistoryChain = Collections.emptyList();
    private volatile boolean restorePrimaryAfterTimelineCatchup;
    private volatile long restorePrimaryAtLsn;
    private volatile String timelineCatchupSourceId;
    private volatile String lastPersistedStreamOffset;
    private volatile PGReplicationStream activeStream;
    /* The configured node the live WAL stream is currently connected to. The
     * stall probe and the recovery loop must check THIS node's timeline, not
     * the base JDBC context's node, which may differ in multi-address
     * master/slave deployments (e.g. the stream fell through to a standby). */
    private volatile TimelineSource activeTimelineSource;
    /* Stalled-stream detection state (see probeStallIfDue); reset per stream open. */
    private long lastStallProbeMs;
    private int stallProbeFailures;
    private boolean stallIdleLogged;
    /* Consecutive idle probes observed while the stream is in ancestor
     * catch-up mode (restorePrimaryAfterTimelineCatchup). Reaching
     * ANCESTOR_CATCHUP_STALL_LIMIT marks the catch-up as stalled, which fails
     * the task by default (see isUnsafeTimelineResumeEnabled). */
    private int ancestorCatchupStallCount;
    private Long filterStartTimeMs; // Time-based filtering: drop events before this timestamp
    private RelationCatalog catalog;
    private final Set<String> allowTables = new HashSet<>();
    /* DDL detection: maps each monitored relation's pg_class OID to its
     * schema/table name, the on-disk relfilenode of pg_catalog.pg_attribute,
     * and that catalog's column layout. A heap change on pg_attribute whose
     * attrelid is a monitored OID signals a DDL on the source. Built once at
     * startup; read only from the consumer thread thereafter. */
    private final Map<Long, MonitoredTable> monitoredOidToName = new HashMap<>();
    private long pgAttributeRelNode;
    private RelationInfo pgAttributeRel;
    private HeapRmgrDecoder.Ctx catalogDecodeCtx;
    /* DDL barrier: when a transaction containing DDL is detected, reader thread
     * pauses submission to decode queue until consumer completes DDL processing
     * and downstream acknowledges schema update. Guards against DDL/DML race where
     * DML referencing new schema columns arrives before DDL is applied downstream. */
    private final Object ddlBarrierLock = new Object();
    private volatile boolean ddlBarrierActive = false;
    private final Set<Long> ddlPendingXids = new HashSet<>();
    /* Page-state overlay for pg_attribute itself, so an FPI-less catalog UPDATE
     * (DROP/RENAME/ALTER COLUMN under wal_level=replica) can still reconstruct
     * its before/after tuple images from an earlier FPI on the same page.
     * Separate from the user-table pageCache. Consumer-thread only. */
    private PageStateCache catalogPageCache;
    /* Last-known column layout per monitored OID (attnum -> column). Seeded from
     * the live catalog at startup and advanced from each committed pg_attribute
     * tuple; used as the before-image fallback when a catalog UPDATE delta does
     * not carry the old tuple. Consumer-thread only. */
    private final Map<Long, Map<Integer, ColSnap>> schemaSnapshots = new HashMap<>();
    /* Resolved SQL type name cache keyed by "atttypid:atttypmod", filled lazily
     * via format_type so each distinct column type is resolved once. */
    private final Map<String, String> typeNameCache = new HashMap<>();
    /* Decoded pg_attribute changes for monitored tables within an open
     * transaction, buffered by top-level xid and turned into concrete field DDL
     * on COMMIT (or discarded on ABORT), so DDL is emitted only for committed
     * transactions and in stream order. Consumer-thread only. */
    private final Map<Long, List<NormalRedo>> ddlRedosByXid = new HashMap<>();
    private final Map<Long, List<NormalRedo>> pendingByXid = new HashMap<>();
    /* XLOG_XACT_ASSIGNMENT maps subtransaction xids to their top-level xid before
     * those subxids write heap/catalog records. Consumer-thread only; used as a
     * fallback when individual heap records do not carry XLR_BLOCK_ID_TOPLEVEL_XID. */
    private final Map<Long, Long> subxidToTopXid = new HashMap<>();
    /* Pending pg_attribute column changes per monitored table, keyed by
     * "schema.table". When a DDL (ADD/DROP/RENAME COLUMN) is decoded from WAL
     * before any DML has caused the affected table's RelationInfo to be loaded
     * into the catalog cache, the change is buffered here. On the next catalog
     * lookup for that table the pending changes are applied to the freshly-loaded
     * RelationInfo and removed. Consumer-thread only. */
    private final Map<String, List<RelationCatalog.PgAttributeChange>> pendingColumnChanges = new HashMap<>();
    /* Tracks schema version per table (keyed by "schema.table"), incremented on
     * every DDL change applied to that table's RelationInfo. Pool threads snapshot
     * the version at decodeUnit() time; the consumer thread re-decodes on version
     * mismatch, guaranteeing correct column layout for DML decoded before a DDL
     * record was processed. Read/written from both pool+consumer threads. */
    private final ConcurrentHashMap<String, Integer> schemaVersions = new ConcurrentHashMap<>();
    /* Per-xid spill state: when a single transaction's in-memory NormalRedo list
     * exceeds PER_XID_SPILL_THRESHOLD the entire bucket is written to a sequential
     * spill file and the list is cleared, bounding per-xid heap to ~threshold *
     * sizeof(NormalRedo). On COMMIT/ABORT the files are deserialized back in write
     * order, merged with any in-memory remainder, and deleted. Consumer-thread only. */
    private final Map<Long, SpillState> spillStates = new HashMap<>();
    /* Spill directory root — created once per miner lifecycle, cleaned up on shutdown. */
    private Path spillDir;
    private long pendingRedoCount;
    private long lastPendingWarnMs;
    /* Page-state cache for in-memory mini-redo: enables UPDATE/DELETE before/after
     * recovery under wal_level=replica even with REPLICA IDENTITY FULL. Touched
     * only from the single consumer thread; see applyDecoded(). */
    private PageStateCache pageCache;
    private boolean walLevelLogical;
    private HeapRmgrDecoder.Ctx decodeCtx;
    /*
     * Side-effect-free context used only by pool threads for wal_level=logical.
     * cache=null and walLevelLogical=true guarantee HeapRmgrDecoder will not
     * read or mutate PageStateCache while pre-decoding DML. Not static because
     * it carries the instance toastFetcher: logical-level WAL stores large
     * values (jsonb etc.) as TOAST pointers, and fast pre-decode must resolve
     * them through pg_toast just like the consumer-side decodeCtx does.
     * Initialized in resetCachesForRecovery alongside decodeCtx.
     */
    private HeapRmgrDecoder.Ctx logicalFastDecodeCtx;
    /* Running diagnostics for before-image coverage under wal_level=replica:
     * how many emitted UPDATE/DELETE carried a null before-image (cache miss),
     * throttled to one warning per interval. Consumer-thread only. */
    private long nullImageCount;
    private long lastNullImageWarnMs;
    /* First LSN whose committed changes are emitted downstream. WAL may be read
     * from an earlier point (the checkpoint redo) to warm the page cache; every
     * record before this LSN is decoded for its cache side effect only and never
     * emitted. Set once in startMiner and read from the reader/consumer threads. */
    private volatile long emitFromLsn;
    private final AtomicLong lastReceiveLsnForStatus = new AtomicLong();

    /* Verbose [WAL-DEBUG] logging is gated per task via PostgresConfig.walDebug,
     * with a fallback to the TAPDATA_WAL_DEBUG env var for backward compatibility.
     * Set walDebug=true in the node config (or the env var) to surface the
     * per-record and per-checkpoint trace used for byte-level troubleshooting. */
    private boolean isWalDebugEnabled() {
        Boolean cfg = postgresConfig.getWalDebug();
        if (cfg != null) {
            return cfg;
        }
        return "true".equalsIgnoreCase(System.getenv("TAPDATA_WAL_DEBUG"));
    }

    /* Instance-level page-cache capacity, configurable via PostgresConfig or env. */
    private int getPageCacheCapacity() {
        Integer cfg = postgresConfig.getWalPageCacheCapacity();
        if (cfg != null && cfg > 0) {
            return cfg;
        }
        String env = System.getenv("TAPDATA_WAL_getPageCacheCapacity()");
        if (env != null && !env.trim().isEmpty()) {
            try {
                int v = Integer.parseInt(env.trim());
                if (v > 0) return v;
            } catch (NumberFormatException ignored) { }
        }
        return 0;
    }

    /* Instance-level spill threshold, configurable via PostgresConfig or env. */
    private long getSpillThreshold() {
        Integer cfg = postgresConfig.getWalSpillThreshold();
        if (cfg != null && cfg > 0) {
            return cfg;
        }
        return parseSpillThresholdFromEnv();
    }

    /* Instance-level lookback segments, configurable via PostgresConfig,
     * system property, or the default of 10. */
    private int getLookbackSegments() {
        Integer cfg = postgresConfig.getWalLookbackSegments();
        if (cfg != null && cfg > 0) {
            return cfg;
        }
        String prop = System.getProperty("tapdata.wal.lookback.segments");
        if (prop != null && !prop.trim().isEmpty()) {
            try {
                int v = Integer.parseInt(prop.trim());
                if (v > 0) return v;
            } catch (NumberFormatException ignored) { }
        }
        return 10;
    }

    private EdbTdeWalDecryptor newWalDecryptorIfConfigured(long startLsn) {
        String uploadedKey = postgresConfig.getWalTdeKey();
        if (EmptyKit.isBlank(uploadedKey)) {
            return null;
        }
        try {
            String keyWrapAlgorithm = postgresConfig.getWalTdeKeyWrapAlgorithm();
            byte[] unwrappedKey = EdbTdeWalDecryptor.unwrapUploadedKey(
                    uploadedKey, postgresConfig.getWalTdeKeyPassword(), keyWrapAlgorithm);
            int bits = getWalTdeDataEncryptionBits(unwrappedKey);
            EdbTdeWalDecryptor decryptor = new EdbTdeWalDecryptor(unwrappedKey, bits, startLsn);
            tapLogger.info("Physical WAL miner enables EDB TDE WAL decryption: dataEncryptionBits={} keyWrapAlgorithm={} walKeyFingerprint={} startLsn={}",
                    bits, keyWrapAlgorithm == null ? "auto" : keyWrapAlgorithm, decryptor.walKeyFingerprint(), lsnStr(startLsn));
            return decryptor;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to initialize EDB TDE WAL decryptor", e);
        }
    }

    private int getWalTdeDataEncryptionBits(byte[] unwrappedKey) {
        Integer cfg = postgresConfig.getWalTdeDataEncryptionBits();
        if (cfg != null && cfg > 0) {
            return cfg;
        }
        if (unwrappedKey != null && unwrappedKey.length >= 128) {
            return 256;
        }
        if (unwrappedKey != null && unwrappedKey.length >= 64) {
            return 128;
        }
        return 256;
    }

    public PhysicalWalLogMiner(PostgresJdbcContext postgresJdbcContext, Log tapLogger) {
        super(postgresJdbcContext, tapLogger);
    }

    public PhysicalWalLogMiner useSlot(String slotName) {
        this.slotName = slotName;
        return this;
    }

    @Override
    public PhysicalWalLogMiner offset(Object offsetState) {
        if (offsetState instanceof String && EmptyKit.isNotBlank((String) offsetState)) {
            String raw = (String) offsetState;
            String[] parts = raw.split(",");
            this.startLsn = parts[0];
            // Parse timeline annotation if present: "LSN,timeline=N"
            for (int i = 1; i < parts.length; i++) {
                String part = parts[i].trim();
                if (part.startsWith("timeline=")) {
                    try {
                        this.savedTimeline = Integer.parseInt(part.substring("timeline=".length()));
                    } catch (NumberFormatException ignored) {
                        // leave savedTimeline at 0 (unknown)
                    }
                }
            }
        }
        return this;
    }

    /**
     * Configure time-based filtering for physical WAL mining.
     * Events with commit time before the specified timestamp will be silently dropped.
     *
     * @param filterStartTimeMs Minimum commit timestamp in milliseconds since epoch
     * @return this
     */
    public PhysicalWalLogMiner setFilterStartTime(Long filterStartTimeMs) {
        this.filterStartTimeMs = filterStartTimeMs;
        if (filterStartTimeMs != null) {
            tapLogger.info("Physical WAL miner configured with time filter: only events >= {} will be emitted",
                    new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS").format(new Date(filterStartTimeMs)));
        }
        return this;
    }

    @Override
    public void startMiner(Supplier<Boolean> isAlive) throws Throwable {
        buildAllowSet();
        catalog = new RelationCatalog(postgresJdbcContext, tapLogger);
        long segSize = querySegmentSize();
        walLevelLogical = queryWalLevelLogical();
        pageCache = walLevelLogical ? null : new PageStateCache(getPageCacheCapacity());
        // Spill directory for large transactions — created once per miner lifecycle
        // so the consumer thread can spill and drain without IO coordination.
        String spillRoot = postgresConfig.getWalSpillDir();
        if (spillRoot == null || spillRoot.trim().isEmpty()) {
            spillRoot = System.getenv().getOrDefault("TAPDATA_WAL_SPILL_DIR",
                    System.getProperty("java.io.tmpdir"));
        }
        spillDir = Paths.get(spillRoot, "physical-wal-spill-" + UUID.randomUUID());
        try {
            Files.createDirectories(spillDir);
            tapLogger.info("Physical WAL miner spill directory: {}", spillDir);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot create spill directory " + spillDir, e);
        }
        decodeCtx = new HeapRmgrDecoder.Ctx(pageCache, walLevelLogical,
                isWalDebugEnabled() ? tapLogger::info : null,
                this::fetchToastValue);
        logicalFastDecodeCtx = new HeapRmgrDecoder.Ctx(null, true,
                isWalDebugEnabled() ? tapLogger::info : null,
                this::fetchToastValue);
        buildDdlWatch();
        // Seed strategy (standby-friendly). PageStateCache is seeded by each
        // page's first post-checkpoint FPI, which is what unlocks UPDATE/DELETE
        // before-image recovery under wal_level=replica. We PREFER a look-back
        // anchor: replay existing WAL from the redo pointer of the checkpoint
        // already recorded in the control file, which replays every page's
        // prior-cycle FPI into the cache without mutating the source and works on
        // a hot standby. Only when no usable look-back anchor exists do we fall
        // back to forcing a CHECKPOINT on a primary (so subsequent modifications
        // carry fresh FPIs) or, on a standby, warning. No-op when bypass is in
        // effect (logical already self-logs full tuples).
        long preSeedLsn = 0L;
        long priorRedoLsn = 0L;
        boolean seedCheckpointed = false;
        if (!walLevelLogical) {
            // Look-back probe only (no source mutation): the redo pointer of the
            // checkpoint already in the control file, plus the current WAL write
            // position kept as a last-resort lower bound if we later have to force.
            priorRedoLsn = queryCheckpointRedoLsn();
            preSeedLsn = lsnAsLong(queryCurrentLsn());
        }
        boolean freshStart = EmptyKit.isBlank(startLsn);
        if (freshStart) {
            startLsn = queryCurrentLsn();
        }
        emitFromLsn = LogSequenceNumber.valueOf(startLsn).asLong();
        // Timeline-change detection (failover / pg_rewind / switchover).
        // When a saved offset carries a timeline annotation, verify it matches
        // the server's current timeline. After an EFM switchover or pg_rewind
        // the timeline increments and WAL segment names encode the new timeline
        // ID — PG will reject START_REPLICATION for the old-timeline LSN with
        // "requested WAL segment ... has already been removed" even when the
        // corresponding segment exists under the old timeline.
        currentTimeline = queryCurrentTimeline();
        currentTimelineSwitchPoint = 0L;
        currentTimelineStartPoint = 0L;
        timelineHistoryChain = Collections.emptyList();
        if (currentTimeline <= 0) {
            String msg = "Physical WAL miner cannot determine the current PostgreSQL timeline. Timeline-aware "
                    + "offsets are required to safely resume after EFM switchover / promote without skipping "
                    + "WAL. Grant EXECUTE on pg_control_checkpoint() or ensure pg_walfile_name() is available "
                    + "to the connection user, then restart the task.";
            tapLogger.error(msg);
            throw new IllegalStateException(msg);
        }
        // Fresh-start tasks (offsetState==null) and bare-LSN offsets carry no
        // timeline tag, leaving savedTimeline==0. Seed the baseline with the
        // server's current timeline so the first failover is still detectable
        // (detectTimelineChange() requires savedTimeline > 0).
        seedSavedTimelineBaseline();
        detectTimelineChange();
        // PageStateCache is cold on (re)start. To reconstruct the FPI-less
        // UPDATE/DELETE records we are about to emit we begin *reading* at a
        // checkpoint redo at/before emitFromLsn so every page's first
        // post-checkpoint FPI replays into the overlay first, while still
        // *emitting* from startLsn (the earlier records warm the cache and are
        // dropped at the commit gate in applyDecoded()).
        long readFromLsn = emitFromLsn;
        if (pageCache != null) {
            long anchor = 0L;
            String anchorSrc = null;
            // (1) Prefer the LOOK-BACK anchor: the redo of the checkpoint already
            // in the control file. Usable when it sits at/before the emit position
            // so reading never skips a record we must still emit. It costs the
            // source nothing, is the only option on a hot standby, and avoids the
            // checkpoint-redo boundary race entirely — being strictly in the past,
            // every hot page has been modified (and so written an FPI) after it.
            if (!timelineChanged && priorRedoLsn > 0 && priorRedoLsn <= emitFromLsn) {
                anchor = priorRedoLsn;
                anchorSrc = "existing checkpoint redo";
            }
            // (2) No usable look-back anchor (redo unreadable, or a checkpoint fired
            // while the task was down so the only redo sits past the emit position):
            // fall back to forcing a fresh checkpoint. forceSeedCheckpoint() issues
            // CHECKPOINT on a primary and only warns (returns false) on a standby,
            // so this degrades to "warn" there. On a fresh start advance the emit
            // position past the forced checkpoint so emitting begins right after its
            // redo with no cold FPI-less window ahead of it; on a resume the emit
            // position is fixed and the forced redo only helps the live tail. The
            // forced redo seeds via newRedo; preSeedLsn (the position captured before
            // forcing) is the last resort when pg_control_checkpoint() is not granted
            // so neither redo is readable.
            if (anchor <= 0 && !timelineChanged) {
                seedCheckpointed = forceSeedCheckpoint();
                if (seedCheckpointed) {
                    if (freshStart) {
                        String afterLsn = queryCurrentLsn();
                        long afterLong = lsnAsLong(afterLsn);
                        if (afterLong > 0) {
                            startLsn = afterLsn;
                            emitFromLsn = afterLong;
                            readFromLsn = afterLong;
                        }
                    }
                    long newRedo = queryCheckpointRedoLsn();
                    if (newRedo > 0 && newRedo <= emitFromLsn) {
                        anchor = newRedo;
                        anchorSrc = "forced checkpoint redo";
                    } else if (preSeedLsn > 0 && preSeedLsn <= emitFromLsn) {
                        anchor = preSeedLsn;
                        anchorSrc = "pre-checkpoint position";
                    }
                }
            }
            // The chosen redo anchor can predate the WAL the slot still retains —
            // a freshly (re)created slot, or aggressive recycling after a bulk load,
            // leaves restart_lsn far ahead of the prior checkpoint redo. Reading from
            // there fails the stream with "requested WAL segment ... has already been
            // removed". Clamp to restart_lsn, the oldest LSN PostgreSQL guarantees
            // readable for this slot, so warming never requests recycled segments;
            // pages whose FPI predates restart_lsn simply seed once the stream crosses
            // their next FPI (same cold-page ceiling as wal_level=replica in general).
            long restartLsn = querySlotRestartLsn();
            if (anchor > 0 && restartLsn > 0 && anchor < restartLsn) {
                anchor = Math.min(restartLsn, emitFromLsn);
                anchorSrc = "slot restart_lsn (prior redo recycled)";
            }
            // (3) Physical replication slot — no server-enforced WAL retention
            // floor (restart_lsn is always NULL for physical slots). PostgreSQL
            // retains WAL segments on disk independently of the slot; a heuristic
            // look-back of several segments almost certainly crosses a 5-minute
            // checkpoint boundary whose FPIs will seed the page cache. The
            // stream-open below validates; if WAL was recycled the retry loop
            // advances forward until a readable position is found.
            //
            // After a timeline change (EFM switchover / pg_rewind / promote) the
            // look-back would cross into old-timeline territory whose WAL segments
            // are not named under the new timeline — PG cannot read them. Skip
            // the look-back entirely; the page cache starts cold (same as a fresh
            // physical-slot start). UPDATE/DELETE before-images may be null for
            // the first checkpoint cycle on the new timeline.
            //
            // This is a quality-of-before-image tradeoff, not data loss: every
            // committed row-change on the new timeline is still emitted, but the
            // old-values column may be null where the page overlay cannot be
            // reconstructed from a preceding FPI.
            if (anchor <= 0 && restartLsn == 0 && !timelineChanged) {
                int lookbackSegs = getLookbackSegments();
                long lookback = lookbackSegs * segSize;
                long candidate = emitFromLsn > lookback ? emitFromLsn - lookback : 0L;
                if (candidate < emitFromLsn) {
                    anchor = candidate;
                    anchorSrc = "physical-slot look-back (≤ " + lookbackSegs + " WAL segments)";
                }
            }
            if (anchor > 0 && anchor < readFromLsn) {
                // Rewind reads to the cycle start so the cold cache warms with every
                // hot page's post-checkpoint FPI before we emit; the earlier records
                // are dropped at the commit gate in applyDecoded().
                // Align to page boundary so WalPageDecoder.resync() can properly
                // handle page headers and continuation records.
                readFromLsn = pageAlignDown(anchor);
                tapLogger.info("Physical WAL miner will warm the page cache from {} {} (page-aligned from {}) before emitting from {}",
                        anchorSrc, lsnStr(readFromLsn), lsnStr(anchor), startLsn);
            } else if (anchor > 0) {
                // emitFromLsn sits exactly on a checkpoint redo: nothing earlier to
                // replay, the cache warms in-line as the stream advances.
                tapLogger.info("Physical WAL miner emits from {} which sits on the {} {}; the page cache warms in-line.",
                        startLsn, anchorSrc, lsnStr(anchor));
            } else if (timelineChanged) {
                // Timeline change detected (EFM switchover / pg_rewind): WAL segments
                // from the old timeline aren't readable under the new timeline name,
                // so the look-back was skipped. The page cache starts cold just like
                // a fresh physical-slot start. No committed data is lost — every
                // row-change on the new timeline is emitted — but UPDATE/DELETE
                // before-images on hot pages may be null until the stream crosses
                // the new timeline's first checkpoint cycle.
                tapLogger.warn("Physical WAL miner starts with a cold page cache after a timeline change "
                                + "(saved timeline {}, current {}). No FPI pre-warming was possible because the old "
                                + "timeline's WAL segments are not named under the new timeline. UPDATE/DELETE "
                                + "before-images on hot pages may be null until the first checkpoint on the new "
                                + "timeline completes. For full before-image coverage after switchover, consider "
                                + "wal_level=logical with REPLICA IDENTITY FULL.",
                        savedTimeline, currentTimeline);
            } else {
                // No checkpoint redo at or before the emit position is reachable: a
                // saved offset stranded behind a checkpoint that fired while the task
                // was down, a standby with no forceable checkpoint, or
                // pg_control_checkpoint() not granted. Hot pages whose FPI predates the
                // emit position stay un-seeded until the stream crosses the next
                // checkpoint's fresh FPI. Make the cause and remedies visible.
                tapLogger.warn("Physical WAL miner cannot pre-warm the page cache: no checkpoint redo at or before the "
                                + "emit position {} is reachable (saved offset stranded behind a later checkpoint, a standby, "
                                + "or pg_control_checkpoint() not granted). UPDATE/DELETE before-images on hot pages (e.g. "
                                + "bmsql_district) stay null until the stream crosses the next checkpoint's fresh FPI. Grant "
                                + "EXECUTE on pg_control_checkpoint() to the connection user (or add it to pg_monitor), or use "
                                + "wal_level=logical with REPLICA IDENTITY FULL for future changes.",
                        startLsn);
            }
        }
        long startLsnLong = pageAlignDown(readFromLsn);
        tapLogger.info("Physical WAL miner opening stream from page-aligned lsn {} on slot {} (emit from {})",
                lsnStr(startLsnLong), slotName, startLsn);
        if (isWalDebugEnabled()) {
            tapLogger.info("[WAL-DEBUG] miner config: withSchema={} schema={} walLevelLogical={} pageCache={} allowTables({})={}",
                    withSchema, postgresConfig.getSchema(), walLevelLogical,
                    pageCache == null ? "off"
                            : "on(cap=" + (getPageCacheCapacity() > 0 ? String.valueOf(getPageCacheCapacity()) : "unbounded") + ")",
                    allowTables.size(), allowTables);
        }
        consumer.streamReadStarted();
        try {
            // Stream-lifecycle loop. Normally openStreamWithWarmRetry blocks for
            // the lifetime of the task. When the WAL stream stalls because the
            // cluster failed over under it (the source node's timeline moved while
            // the replication stream was connected), the reader thread raises a
            // stall signal wrapped in TapPdkRetryableEx; we re-detect the timeline
            // and re-open the stream from the last persisted offset — the same
            // recovery a manual task restart performs, without one. Any other
            // retryable failure propagates to the task framework unchanged.
            long lastStallRecoveryMs = 0L;
            int consecutiveStallRecoveries = 0;
            while (isAlive.get() && threadException.get() == null) {
                try {
                    openStreamWithWarmRetry(readFromLsn, emitFromLsn, segSize, isAlive);
                    break;
                } catch (TapPdkRetryableEx e) {
                    if (!isStallRecoverySignal(e)) {
                        throw e;
                    }
                    recoveryState.begin();
                    // Bound rapid reopen-stall cycles (e.g. a flapping failover or a
                    // persistent timeline mismatch): after a few quick recoveries,
                    // hand the restart to the task framework instead of looping.
                    long now = System.currentTimeMillis();
                    if (lastStallRecoveryMs > 0 && now - lastStallRecoveryMs < 2 * getStallTimeoutMs()) {
                        consecutiveStallRecoveries++;
                    } else {
                        consecutiveStallRecoveries = 1;
                    }
                    lastStallRecoveryMs = now;
                    if (consecutiveStallRecoveries > STALL_RECOVERY_LIMIT) {
                        tapLogger.error("Physical WAL miner has performed {} rapid stall-recovery cycles; handing "
                                        + "the restart to the task framework.",
                                consecutiveStallRecoveries);
                        throw e;
                    }
                    currentTimeline = queryMaxTimelineAcrossSources();
                    if (currentTimeline <= 0) {
                        tapLogger.error("Physical WAL miner WAL stream stalled but the current timeline cannot be "
                                + "determined. Handing the restart to the task framework.");
                        throw e;
                    }
                    if (isAncestorCatchupStallSignal(e)) {
                        if (tryArchiveAncestorCatchup(segSize, isAlive)) {
                            continue;
                        }
                        // The ancestor catch-up cannot converge: its pre-fork WAL
                        // segments are gone from every reachable node. Silently
                        // resuming on the current timeline would skip the gap and
                        // drop already-committed changes with no operator-visible
                        // signal — the task would keep reporting "running" while
                        // data is missing. Treat this as fatal by default: hand the
                        // failure to the task framework so the task surfaces an
                        // error and a human decides how to proceed (resync, or
                        // restart once the WAL becomes available again). Only when
                        // the operator has explicitly opted into unsafe timeline
                        // resume (walUnsafeTimelineResume / env / system property)
                        // do we fall back to the old skip-and-continue behavior.
                        long resumeLsn = restorePrimaryAtLsn > 0 ? restorePrimaryAtLsn : currentTimelineStartPoint;
                        long persisted = parseOffsetLsn(lastPersistedStreamOffset);
                        if (!isUnsafeTimelineResumeEnabled() || resumeLsn <= 0) {
                            tapLogger.error("Physical WAL miner ancestor catch-up stalled: the ancestor WAL "
                                            + "range could not be consumed from the configured nodes between "
                                            + "the saved offset {} and the current timeline {} start {}. "
                                            + "Refusing to silently skip this range — handing the failure to the "
                                            + "task framework. Manual intervention (resync, or restarting once "
                                            + "the WAL is available) is required. To restore the previous "
                                            + "skip-and-continue behavior at the cost of possible data loss, "
                                            + "enable walUnsafeTimelineResume.",
                                    persisted > 0 ? lsnStr(persisted) : lastPersistedStreamOffset, currentTimeline,
                                    lsnStr(resumeLsn));
                            throw e;
                        }
                        if (persisted > resumeLsn) {
                            resumeLsn = persisted;
                        }
                        recoveryState.markUnsafe();
                        switchToCurrentTimelineResume(resumeLsn);
                        emitFromLsn = Math.max(emitFromLsn, resumeLsn);
                        readFromLsn = pageAlignDown(emitFromLsn);
                        resetSpillStateForRecovery();
                        resetCachesForRecovery();
                        threadException.set(null);
                        tapLogger.warn("Physical WAL miner abandoned the ancestor timeline catch-up because "
                                        + "walUnsafeTimelineResume is enabled: the ancestor WAL segments are no "
                                        + "longer available on any node. Resuming from the current timeline "
                                        + "start {} on timeline {}. Any changes committed between the saved "
                                        + "offset {} and {} were already consumed or are outside the retained "
                                        + "WAL and will NOT be re-emitted.",
                                lsnStr(resumeLsn), currentTimeline, lastPersistedStreamOffset, lsnStr(resumeLsn));
                        continue;
                    }
                    if (!detectTimelineChange()) {
                        tapLogger.error("Physical WAL miner WAL stream stalled but no timeline change was detected "
                                + "on the connected node. Handing the restart to the task framework.");
                        throw e;
                    }
                    long resume = parseOffsetLsn(lastPersistedStreamOffset);
                    if (resume > emitFromLsn) {
                        emitFromLsn = resume;
                    }
                    readFromLsn = pageAlignDown(emitFromLsn);
                    // The stalled stream may have left in-flight spill writers, and the
                    // page overlays hold old-timeline page states whose before-images no
                    // longer apply on the new timeline. Reset both before re-opening,
                    // mirroring the clean state a full task restart would have.
                    resetSpillStateForRecovery();
                    resetCachesForRecovery();
                    threadException.set(null);
                    tapLogger.warn("Physical WAL miner auto-resumes after a detected failover: saved timeline {}, "
                                    + "current timeline {}, continuing from the last persisted offset {}. "
                                    + "WAL before this point was already consumed and is not re-emitted; any "
                                    + "failover-window gap is covered by the configured replication semantics "
                                    + "(synchronous replication ⇒ zero gap).",
                            savedTimeline, currentTimeline, lsnStr(emitFromLsn));
                }
            }
        } finally {
            consumer.streamReadEnded();
            cleanupAllSpills();
        }
    }

    /* Seed the saved-timeline baseline for a fresh start (offsetState==null)
     * or a bare-LSN offset that carries no timeline tag: those leave
     * savedTimeline==0, which detectTimelineChange() treats as "unknown" and
     * never fires on the first failover — handing the recovery to the task
     * framework instead of resuming in-process. The startup position was read
     * from the current timeline, so seed with it. */
    private void seedSavedTimelineBaseline() {
        if (savedTimeline <= 0) {
            savedTimeline = currentTimeline;
        }
    }

    /* After an in-process failover recovery the stream is (re)opened on the
     * current timeline, but the saved-timeline baseline still carries the
     * pre-failover value. A second failover would then resolve its switch
     * point against the wrong fork (parseTimelineSwitchPoint anchors on
     * savedTimeline), and an intervening task restart would restore an offset
     * whose timeline tag no longer matches the stream. When this stream opened
     * directly on the current timeline — not on an ancestor timeline for
     * catch-up — advance the baseline and clear the change flag, the same
     * convergence switchToCurrentTimelineResume() performs once a catch-up
     * stream crosses the fork point. The ancestor catch-up path keeps the old
     * baseline until then so timelineForLsn() can still tag ancestor-timeline
     * offsets. */
    private void advanceSavedTimelineBaseline() {
        if (timelineChanged && savedTimeline > 0 && savedTimeline != currentTimeline
                && !restorePrimaryAfterTimelineCatchup) {
            savedTimeline = currentTimeline;
            timelineChanged = false;
            timelineHistoryChain = Collections.emptyList();
            currentTimelineSwitchPoint = 0L;
            currentTimelineStartPoint = 0L;
        }
    }

    /* Compare the saved offset's timeline annotation against the current node
     * timeline (failover / pg_rewind / switchover). Populates the timeline-history
     * state used by timeline-aware stream opens and returns true when the cluster
     * moved to a new timeline. Callers must refresh {@link #currentTimeline}
     * before invoking. */
    private boolean detectTimelineChange() {
        timelineChanged = false;
        currentTimelineSwitchPoint = 0L;
        currentTimelineStartPoint = 0L;
        timelineHistoryChain = Collections.emptyList();
        if (savedTimeline > 0 && savedTimeline != currentTimeline) {
            tapLogger.warn("Physical WAL miner detected a timeline change: saved offset was written on "
                    + "timeline {} but the server is now on timeline {}. This typically follows an EFM "
                    + "switchover, pg_rewind, or PITR recovery. The saved offset LSN {} may refer to a "
                    + "WAL segment that does not exist on the new timeline.",
                    savedTimeline, currentTimeline, startLsn);
            String timelineHistoryContent = queryTimelineHistoryContent(currentTimeline);
            timelineHistoryChain = parseTimelineHistoryChain(timelineHistoryContent);
            currentTimelineSwitchPoint = parseTimelineSwitchPoint(timelineHistoryContent, savedTimeline);
            currentTimelineStartPoint = parseLastTimelineSwitchPoint(timelineHistoryContent);
            if (currentTimelineSwitchPoint > 0) {
                tapLogger.info("Physical WAL miner read the timeline {} history chain: timeline {} forks at {}. "
                                + "The miner will probe all configured PG nodes and use any node that can still "
                                + "read the saved offset directly.",
                        currentTimeline, savedTimeline, lsnStr(currentTimelineSwitchPoint));
            } else {
                tapLogger.warn("Physical WAL miner could not read the current timeline history file for "
                                + "timeline {} → {}. It will still probe other configured PG nodes before "
                                + "falling back to an unsafe resume decision.",
                        savedTimeline, currentTimeline);
            }
            timelineChanged = true;
            recoveryState.begin();
            return true;
        }
        return false;
    }

    /* True when a retryable failure carries a {@link StreamStalledException} or
     * {@link AncestorCatchupStalledException} in its cause chain — i.e. the WAL
     * stream stalled and the miner should attempt an in-process recovery instead
     * of handing the restart to the task framework. */
    private boolean isStallRecoverySignal(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof StreamStalledException || cur instanceof AncestorCatchupStalledException) {
                return true;
            }
        }
        return false;
    }

    /* True when a retryable failure carries an {@link AncestorCatchupStalledException}
     * — the ancestor catch-up cannot converge because the pre-fork WAL segments are
     * no longer available on any node. The recovery loop then skips the catch-up
     * entirely and resumes on the current timeline instead of re-probing ancestor
     * timelines (detectTimelineChange would report no change). */
    private boolean isAncestorCatchupStallSignal(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof AncestorCatchupStalledException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Open a physical replication stream at {@code startLsn}, retrying at
     * progressively closer positions when the requested WAL segment has been
     * recycled. The initial {@code startLsn} may be a look-back anchor well
     * before {@code emitLsn}; on a "requested WAL segment has already been
     * removed" error the start position is advanced via binary search toward
     * emitLsn. If even emitLsn is unreachable the exception propagates.
     */
    private void openStreamWithWarmRetry(long startLsn, long emitLsn, long segSize,
                                         Supplier<Boolean> isAlive) throws Throwable {
        long emitStart = pageAlignDown(emitLsn);
        long currentStart = pageAlignDown(startLsn);
        if (currentStart > emitStart) {
            currentStart = emitStart;
        }
        if (currentStart != startLsn || emitStart != emitLsn) {
            tapLogger.info("Physical WAL miner page-aligns stream open: requested_start={} aligned_start={} emit_lsn={} emit_page={}",
                    lsnStr(startLsn), lsnStr(currentStart), lsnStr(emitLsn), lsnStr(emitStart));
        }
        List<TimelineSource> sources = timelineSources();
        if (EmptyKit.isEmpty(sources)) {
            throw new IllegalStateException("Physical WAL miner has no available PostgreSQL source nodes to probe");
        }
        if (recoveryState.isRecovering()) {
            sources = recoverySources(sources, isAlive);
        }
        Throwable lastRemoved = null;
        Throwable lastUnavailable = null;
        boolean continueOnCurrentTimeline = false;
        if (timelineChanged) {
            for (TimelineSource source : sources) {
                try {
                    configurePrimaryRestoreAfterTimelineCatchup(source, sources.get(0), currentStart);
                    openStreamExactOnSource(source, currentStart, segSize, isAlive);
                    return;
                } catch (Throwable e) {
                    if (e instanceof StreamReadStartedException) {
                        Throwable streamFailure = e.getCause();
                        if (isTimelineCatchupRetry(streamFailure)) {
                            long resumeLsn = parseOffsetLsn(lastPersistedStreamOffset);
                            if (resumeLsn <= 0) {
                                throw streamFailure;
                            }
                            tapLogger.info("Physical WAL miner caught up ancestor timeline WAL to {}. "
                                            + "Continuing in the same CDC run on the current timeline from {}.",
                                    lsnStr(resumeLsn), lsnStr(resumeLsn));
                            switchToCurrentTimelineResume(resumeLsn);
                            currentStart = pageAlignDown(resumeLsn);
                            emitStart = currentStart;
                            lastRemoved = null;
                            lastUnavailable = null;
                            continueOnCurrentTimeline = true;
                            break;
                        }
                        if (isAncestorCatchupStallSignal(streamFailure) || isRemovedSegmentError(streamFailure)
                                || isSourceUnavailableBeforeStreaming(streamFailure)) {
                            lastRemoved = streamFailure;
                            threadException.set(null);
                            resetSpillStateForRecovery();
                            resetCachesForRecovery();
                            tapLogger.warn("Physical WAL recovery source {} failed at {}; trying remaining nodes without advancing offset: {}",
                                    source.id(), lastPersistedStreamOffset, streamFailure.getMessage());
                            continue;
                        }
                        throw streamFailure;
                    }
                    if (isAncestorCatchupStallSignal(e)) {
                        lastRemoved = e;
                        threadException.set(null);
                        resetSpillStateForRecovery();
                        resetCachesForRecovery();
                        continue;
                    }
                    if (e instanceof TapPdkRetryableEx) {
                        throw e;
                    }
                    if (isRemovedSegmentError(e)) {
                        lastRemoved = e;
                        long retryEmit = parseOffsetLsn(lastPersistedStreamOffset);
                        long retryStart = pageAlignDown(retryEmit);
                        tapLogger.warn("Physical WAL miner could not open timeline-aware stream on {}:{}: {}",
                                source.host, source.port, e.getMessage());
                        if (retryEmit > currentStart) {
                            tapLogger.info("Physical WAL miner will continue timeline-aware probing from last "
                                            + "persisted offset {} after {}:{} lost required WAL.",
                                    lsnStr(retryEmit), source.host, source.port);
                            currentStart = retryStart;
                            emitFromLsn = Math.max(emitFromLsn, retryEmit);
                        }
                        continue;
                    }
                    if (isSourceUnavailableBeforeStreaming(e)) {
                        lastUnavailable = e;
                        tapLogger.warn("Physical WAL miner could not connect to timeline-aware source {}:{}: {}",
                                source.host, source.port, e.getMessage());
                        continue;
                    }
                    throw e;
                }
            }
            if (!continueOnCurrentTimeline && isUnsafeTimelineResumeEnabled()) {
                long unsafeResumeLsn = queryUnsafeTimelineResumeLsn(currentStart);
                if (unsafeResumeLsn > currentStart) {
                    tapLogger.warn("Physical WAL miner uses UNSAFE timeline resume after timeline change "
                                    + "(saved={} current={}). The original switch-point page {} is not readable "
                                    + "on the available nodes. Operator override is enabled, so the miner will "
                                    + "start from the current timeline fork point {}. WAL between {} and {} may "
                                    + "be skipped if CDC had not confirmed it before failover.",
                            savedTimeline, currentTimeline, lsnStr(pageAlignDown(emitLsn)),
                            lsnStr(unsafeResumeLsn), lsnStr(emitLsn), lsnStr(unsafeResumeLsn));
                    recoveryState.markUnsafe();
                    clearPrimaryRestoreAfterTimelineCatchup();
                    openStreamWithWarmRetryOnSource(sources.get(0), unsafeResumeLsn, emitLsn, segSize, isAlive, false);
                    return;
                }
            }
            if (!continueOnCurrentTimeline) {
                if (lastRemoved != null) {
                    if (tryArchiveAncestorCatchup(segSize, isAlive)) {
                        long resume = parseOffsetLsn(lastPersistedStreamOffset);
                        tapLogger.info("Physical WAL miner will reopen the current timeline stream after ancestor "
                                        + "archive catch-up from {}.",
                                lsnStr(resume));
                        openStreamWithWarmRetry(resume, emitFromLsn, segSize, isAlive);
                        return;
                    }
                    if (tryArchiveCurrentTimelineCatchup(sources, pageAlignDown(emitLsn), segSize, isAlive)) {
                        long resume = pageAlignDown(emitFromLsn);
                        tapLogger.info("Physical WAL miner will reopen online WAL stream after current timeline "
                                        + "archive catch-up from {}.",
                                lsnStr(resume));
                        openStreamWithWarmRetry(resume, emitFromLsn, segSize, isAlive);
                        return;
                    }
                    throw lastRemoved;
                }
                if (lastUnavailable != null) {
                    throw lastUnavailable;
                }
                throw new IllegalStateException("Physical WAL miner could not open the saved WAL on any configured "
                        + "PostgreSQL node after a timeline change. The cluster may still have ancestor WAL on disk, "
                        + "but the configured nodes did not expose a readable source for it.");
            }
        }
        clearPrimaryRestoreAfterTimelineCatchup();
        lastRemoved = null;
        lastUnavailable = null;
        if (continueOnCurrentTimeline) {
            // The ancestor catch-up just completed on a node that may itself be a
            // stranded standby (old timeline, upstream primary stopped). Its WAL
            // will never advance, so continuing the stream there would go idle and
            // stall again. Prefer any configured node that actually reports the
            // current timeline (usually the new primary).
            sources = recoveryState.isRecovering()
                    ? recoverySources(sources, isAlive) : prioritizeCurrentTimelineSources(sources);
        }
        for (TimelineSource source : sources) {
            try {
                openStreamWithWarmRetryOnSource(source, currentStart, emitStart, segSize, isAlive, false);
                return;
            } catch (Throwable e) {
                if (e instanceof StreamReadStartedException) {
                    Throwable cause = e.getCause();
                    // A stream that opened successfully can still die with
                    // "requested WAL segment ... has already been removed" when the
                    // server recycled the WAL behind the read position — the
                    // look-back anchor (old-timeline checkpoint redo right after a
                    // switchover/promote) is the common case. Treat it like an
                    // open-time removal: move on to the next configured node, which
                    // may still hold the older WAL (e.g. a standby that has not yet
                    // recycled it). All nodes failing is surfaced as lastRemoved.
                    if (isRemovedSegmentError(cause)) {
                        lastRemoved = cause;
                        tapLogger.warn("Physical WAL miner could not keep the WAL stream open on {}:{}: {}",
                                source.host, source.port, cause.getMessage());
                        continue;
                    }
                    throw cause;
                }
                if (e instanceof TapPdkRetryableEx) {
                    throw e;
                }
                if (isRemovedSegmentError(e)) {
                    lastRemoved = e;
                    tapLogger.warn("Physical WAL miner could not open stream on {}:{}: {}",
                            source.host, source.port, e.getMessage());
                    continue;
                }
                if (isSourceUnavailableBeforeStreaming(e)) {
                    lastUnavailable = e;
                    tapLogger.warn("Physical WAL miner could not connect to source {}:{}: {}",
                            source.host, source.port, e.getMessage());
                    continue;
                }
                throw e;
            }
        }
        if (lastRemoved != null) {
            if (tryArchiveCurrentTimelineCatchup(sources, emitStart, segSize, isAlive)) {
                long resume = pageAlignDown(emitFromLsn);
                tapLogger.info("Physical WAL miner will reopen online WAL stream after current timeline archive "
                                + "catch-up from {}.",
                        lsnStr(resume));
                openStreamWithWarmRetry(resume, emitFromLsn, segSize, isAlive);
                return;
            }
            throw lastRemoved;
        }
        if (lastUnavailable != null) {
            throw lastUnavailable;
        }
        throw new IllegalStateException("Physical WAL miner stream open retry exhausted without opening a stream");
    }

    private void configurePrimaryRestoreAfterTimelineCatchup(TimelineSource source, TimelineSource primarySource,
                                                             long streamStartLsn) {
        clearPrimaryRestoreAfterTimelineCatchup();
        if (!timelineChanged || source == null || primarySource == null) {
            return;
        }
        int streamTimeline = timelineForLsn(streamStartLsn);
        if (streamTimeline <= 0 || streamTimeline == currentTimeline) {
            return;
        }
        if (currentTimelineStartPoint <= 0) {
            return;
        }
        restorePrimaryAfterTimelineCatchup = true;
        restorePrimaryAtLsn = currentTimelineStartPoint;
        timelineCatchupSourceId = source.id();
        String reconnectTarget = "the current-timeline primary node";
        tapLogger.info("Physical WAL miner temporarily reads ancestor timeline {} WAL from {}. "
                        + "After the saved offset catches up to the current timeline start {}, it will switch "
                        + "to {}.",
                streamTimeline, timelineCatchupSourceId, lsnStr(restorePrimaryAtLsn), reconnectTarget);
    }

    private void clearPrimaryRestoreAfterTimelineCatchup() {
        restorePrimaryAfterTimelineCatchup = false;
        restorePrimaryAtLsn = 0L;
        timelineCatchupSourceId = null;
    }

    private void switchToCurrentTimelineResume(long resumeLsn) {
        clearPrimaryRestoreAfterTimelineCatchup();
        timelineChanged = false;
        savedTimeline = currentTimeline;
        timelineHistoryChain = Collections.emptyList();
        currentTimelineSwitchPoint = 0L;
        currentTimelineStartPoint = 0L;
        emitFromLsn = Math.max(emitFromLsn, resumeLsn);
    }

    private void openStreamExactOnSource(TimelineSource source, long startLsn, long segSize,
                                         Supplier<Boolean> isAlive) throws Throwable {
        openStreamWithWarmRetryOnSource(source, startLsn, startLsn, segSize, isAlive, true);
    }

    private void openStreamWithWarmRetryOnSource(TimelineSource source, long startLsn, long emitLsn, long segSize,
                                                 Supplier<Boolean> isAlive, boolean exactOnly) throws Throwable {
        long emitStart = pageAlignDown(emitLsn);
        long currentStart = pageAlignDown(startLsn);
        if (currentStart > emitStart) {
            currentStart = emitStart;
        }
        if (currentStart != startLsn || emitStart != emitLsn) {
            tapLogger.info("Physical WAL miner page-aligns stream open: requested_start={} aligned_start={} emit_lsn={} emit_page={}",
                    lsnStr(startLsn), lsnStr(currentStart), lsnStr(emitLsn), lsnStr(emitStart));
        }
        int maxAttempts = exactOnly ? 1 : 8; // binary search over ~10 segments → within 1 segment
        Throwable lastRemoved = null;
        boolean retriedAfterSlotCreate = false;
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            if (attempt > 0) {
                tapLogger.info("Physical WAL miner retrying stream open on {}:{} at lsn {} (attempt {}/{})",
                        source.host, source.port, lsnStr(currentStart), attempt + 1, maxAttempts);
            }
            threadException.set(null);
            lastPersistedStreamOffset = formatOffsetWithTimeline(emitFromLsn, timelineForLsn(emitFromLsn));
            try (Connection conn = DriverManager.getConnection(
                    source.config.getDatabaseUrl(), replicationProps(source.config))) {
                PGReplicationStream stream;
                try {
                    stream = startPhysicalStream(conn, source, currentStart);
                } catch (PSQLException e) {
                    String msg = e.getMessage();
                    if (isMissingReplicationSlotError(e) && !retriedAfterSlotCreate
                            && ensurePhysicalReplicationSlotOnSource(source)) {
                        retriedAfterSlotCreate = true;
                        attempt--;
                        tapLogger.info("Physical WAL miner created missing physical replication slot {} on {}:{} "
                                        + "and will retry opening the stream.",
                                slotName, source.host, source.port);
                        continue;
                    }
                    if (msg != null && (msg.contains("requested WAL segment")
                            || msg.contains("has already been removed"))) {
                        lastRemoved = e;
                        // Ancestor catch-up mode: the pre-fork segment needed to read the
                        // saved offset is gone on this node. Advancing toward emitStart is
                        // pointless (the whole ancestor range is lost) — raise the same
                        // stall signal as an idle ancestor stream that can never converge,
                        // which fails the task by default instead of silently skipping WAL.
                        if (restorePrimaryAfterTimelineCatchup) {
                            throw ancestorCatchupStalled(e);
                        }
                        if (exactOnly) {
                            throw e;
                        }
                        if (currentStart >= emitStart) {
                            // Already at the emit position and the segment is still gone:
                            // the persisted offset's WAL has been recycled. Last resort is
                            // to resume from this node's current readable position, or fail.
                            long resume = tryResumeFromRecycledOffset(source);
                            if (resume > 0) {
                                emitStart = resume;
                                currentStart = resume;
                                continue;
                            }
                            throw e;
                        }
                        currentStart = advanceStartPastRemoved(currentStart, emitStart, segSize);
                        if (attempt >= maxAttempts - 2) {
                            currentStart = emitStart;
                        }
                        continue;
                    }
                    throw e;
                }
                try {
                    activeTimelineSource = source;
                    run(stream, currentStart, segSize, isAlive);
                } catch (Throwable t) {
                    // A stream that opened successfully can still fail with
                    // "requested WAL segment ... has already been removed" once the
                    // server checks the requested segment. The common trigger after a
                    // native switchover/promote is the look-back anchor: the
                    // checkpoint-redo from the old timeline is no longer readable on
                    // the new primary because the segment was recycled. That anchor
                    // only warms the page cache — records before emitFromLsn are
                    // dropped at the commit gate — so recover by advancing the start
                    // toward emitStart and re-opening, exactly like an open-time
                    // removal. Only when the start is already at emitStart (no WAL
                    // left to skip) is the removal fatal and handed up.
                    if (isRemovedSegmentError(t) && restorePrimaryAfterTimelineCatchup) {
                        // Same ancestor catch-up degradation as open-time removal: the
                        // pre-fork segments are gone, so skipping the ancestor stream and
                        // resuming on the current timeline is the only convergent path.
                        throw ancestorCatchupStalled(t);
                    }
                    if (isRemovedSegmentError(t) && !exactOnly) {
                        if (currentStart < emitStart) {
                            lastRemoved = t;
                            currentStart = advanceStartPastRemoved(currentStart, emitStart, segSize);
                            tapLogger.warn("Physical WAL miner WAL stream was removed mid-stream on {}:{}: {}. "
                                            + "Advancing the start toward the emit position {} and re-opening "
                                            + "(page-cache look-back anchor is lost; before-images before the emit "
                                            + "position may be incomplete).",
                                    source.host, source.port, t.getMessage(), lsnStr(emitStart));
                            continue;
                        }
                        // Mid-stream removal already at the emit position: the persisted
                        // offset's WAL is recycled. Same last-resort resume as open-time.
                        long resume = tryResumeFromRecycledOffset(source);
                        if (resume > 0) {
                            emitStart = resume;
                            currentStart = resume;
                            continue;
                        }
                    }
                    throw new StreamReadStartedException(t);
                }
                return;
            }
        }
        if (lastRemoved != null) {
            if (tryArchiveCurrentTimelineCatchup(Collections.singletonList(source), emitStart, segSize, isAlive)) {
                long resume = pageAlignDown(emitFromLsn);
                tapLogger.info("Physical WAL miner will reopen online WAL stream on {}:{} after current timeline "
                                + "archive catch-up from {}.",
                        source.host, source.port, lsnStr(resume));
                openStreamWithWarmRetryOnSource(source, resume, emitFromLsn, segSize, isAlive, exactOnly);
                return;
            }
            throw lastRemoved;
        }
        throw new IllegalStateException("Physical WAL miner stream open retry exhausted without opening a stream");
    }

    /* Ancestor catch-up cannot read the saved offset's pre-fork WAL on any node
     * (the segment was recycled under the new timeline). Raise a retryable stall
     * signal; startMiner's recovery loop fails the task by default so the gap is
     * never silently skipped, unless the operator opted into unsafe timeline
     * resume (see isUnsafeTimelineResumeEnabled). */
    private TapPdkRetryableEx ancestorCatchupStalled(Throwable cause) {
        tapLogger.warn("Physical WAL miner ancestor catch-up failed on source {} at saved offset {}, "
                        + "ancestor timeline {}, current timeline {}, fork {}: {}. Other sources must be probed "
                        + "before concluding that the retained WAL is unavailable.",
                timelineCatchupSourceId, lastPersistedStreamOffset, savedTimeline, currentTimeline,
                lsnStr(restorePrimaryAtLsn), cause.getMessage());
        return new TapPdkRetryableEx("postgres", new AncestorCatchupStalledException(
                "ancestor timeline WAL could not be consumed on source " + timelineCatchupSourceId
                        + ": " + cause.getMessage()));
    }

    /**
     * Replay the missing ancestor range from an independent WAL archive. This
     * path is deliberately attempted before the fatal/unsafe decision: archive
     * replay is lossless only when every segment in the saved-offset to fork
     * range is present and decodable.
     */
    private boolean tryArchiveAncestorCatchup(long segSize, Supplier<Boolean> isAlive) throws Throwable {
        long startLsn = parseOffsetLsn(lastPersistedStreamOffset);
        long endLsn = restorePrimaryAtLsn;
        tapLogger.info("Physical WAL miner archive ancestor probe: configured={}, saved={}, end={}, timeline={}, "
                        + "timelineChanged={}, restoreCommandPresent={}.",
                postgresConfig != null, lsnStr(startLsn), lsnStr(endLsn), currentTimeline, timelineChanged,
                postgresConfig != null && EmptyKit.isNotBlank(postgresConfig.getWalArchiveRestoreCommand()));
        if (startLsn <= 0 || endLsn <= startLsn) {
            return false;
        }
        WalArchive archive = walArchive(segSize);
        if (archive == null) {
            return false;
        }
        List<WalArchive.Range> ranges = archive.ranges(startLsn, endLsn, this::timelineForLsn);
        if (ranges.isEmpty()) {
            return false;
        }
        tapLogger.info("Physical WAL miner will recover ancestor WAL from archive: {} -> {} across {} timeline range(s).",
                lsnStr(startLsn), lsnStr(endLsn), ranges.size());
        threadException.set(null);
        // Archive replay terminates at the fork point itself. The regular
        // consumer-side timeline switch signal is for online streams; archive
        // replay performs the switch explicitly after all ranges are drained.
        boolean restorePrimary = restorePrimaryAfterTimelineCatchup;
        restorePrimaryAfterTimelineCatchup = false;
        resetSpillStateForRecovery();
        resetCachesForRecovery();
        try {
            for (WalArchive.Range range : ranges) {
                if (!isAlive.get()) {
                    return false;
                }
                replayArchiveRange(archive, range, segSize, isAlive);
            }
        } finally {
            restorePrimaryAfterTimelineCatchup = restorePrimary;
        }
        long recovered = parseOffsetLsn(lastPersistedStreamOffset);
        if (recovered < endLsn) {
            throw new IOException("WAL archive replay ended before the current timeline fork: recovered "
                    + lsnStr(recovered) + ", required " + lsnStr(endLsn));
        }
        clearPrimaryRestoreAfterTimelineCatchup();
        switchToCurrentTimelineResume(endLsn);
        tapLogger.info("Physical WAL miner recovered ancestor WAL from archive through {}. "
                        + "The online stream will resume on timeline {} without skipping the saved range.",
                lsnStr(endLsn), currentTimeline);
        return true;
    }

    /*
     * Same-timeline archive catch-up for restarts after a standby was rebuilt or
     * local WAL was recycled. This is distinct from unsafe resume: every
     * archived byte between the saved emit position and the selected live source
     * readable LSN is decoded and passed through the normal commit gate before
     * the online stream is reopened at the catch-up boundary.
     */
    private boolean tryArchiveCurrentTimelineCatchup(List<TimelineSource> sources, long emitStart, long segSize,
                                                     Supplier<Boolean> isAlive) throws Throwable {
        WalArchive archive = walArchive(segSize);
        tapLogger.info("Physical WAL miner archive current-timeline probe: configured={}, saved={}, emit={}, "
                        + "timeline={}, timelineChanged={}, sourceCount={}, restoreCommandPresent={}.",
                archive != null, lsnStr(parseOffsetLsn(lastPersistedStreamOffset)), lsnStr(emitStart),
                currentTimeline, timelineChanged, sources == null ? 0 : sources.size(),
                postgresConfig != null && EmptyKit.isNotBlank(postgresConfig.getWalArchiveRestoreCommand()));
        if (archive == null || EmptyKit.isEmpty(sources) || currentTimeline <= 0) {
            return false;
        }
        if (timelineChanged && currentTimelineStartPoint > 0 && emitStart < currentTimelineStartPoint) {
            return false;
        }
        long startLsn = pageAlignDown(Math.max(parseOffsetLsn(lastPersistedStreamOffset), emitFromLsn));
        if (startLsn <= 0) {
            startLsn = pageAlignDown(emitFromLsn);
        }
        long endLsn = 0L;
        TimelineSource resumeSource = null;
        for (TimelineSource source : sources) {
            TimelineSourceState state = probeTimelineSource(source);
            int timeline = state == null ? queryCurrentTimelineOn(source) : state.timeline;
            if (timeline != currentTimeline) {
                continue;
            }
            long readable = state != null ? state.readableLsn : 0L;
            if (readable <= 0) {
                readable = queryCurrentReadableLsnOn(source);
            }
            if (readable > endLsn) {
                endLsn = readable;
                resumeSource = source;
            }
        }
        long emitLsn = Math.max(emitFromLsn, emitStart);
        if (endLsn <= emitLsn || endLsn <= startLsn) {
            tapLogger.warn("Physical WAL miner cannot recover current timeline WAL from archive: "
                            + "archive configured, currentTimeline={}, timelineChanged={}, start={}, emit={}, end={}, "
                            + "sourceCount={}.",
                    currentTimeline, timelineChanged, lsnStr(startLsn), lsnStr(emitLsn), lsnStr(endLsn), sources.size());
            return false;
        }
        WalArchive.Range range = new WalArchive.Range(startLsn, endLsn, currentTimeline);
        tapLogger.info("Physical WAL miner will recover current timeline WAL from archive after online sources "
                        + "reported recycled WAL: {} -> {} timeline {} (resume source {}:{}).",
                lsnStr(startLsn), lsnStr(endLsn), currentTimeline,
                resumeSource == null ? "unknown" : resumeSource.host,
                resumeSource == null ? 0 : resumeSource.port);
        threadException.set(null);
        resetSpillStateForRecovery();
        resetCachesForRecovery();
        replayArchiveRange(archive, range, segSize, isAlive);
        long recovered = Math.max(parseOffsetLsn(lastPersistedStreamOffset), endLsn);
        emitFromLsn = recovered;
        lastPersistedStreamOffset = formatOffsetWithTimeline(recovered, currentTimeline);
        tapLogger.info("Physical WAL miner recovered current timeline WAL from archive through {}. "
                        + "The online stream will resume without advancing through an unsafe gap.",
                lsnStr(recovered));
        return true;
    }

    private WalArchive walArchive(long segSize) {
        if (postgresConfig == null) {
            return null;
        }
        return WalArchive.from(postgresConfig.getWalArchiveDir(),
                postgresConfig.getWalArchiveRestoreCommand(), segSize);
    }

    private void replayArchiveRange(WalArchive archive, WalArchive.Range range, long segSize,
                                    Supplier<Boolean> isAlive) throws Throwable {
        recoveryStreamGeneration = recoveryState.generation();
        recoveryStreamStartLsn = Math.max(emitFromLsn, currentTimelineStartPoint);
        recoveryStreamTimeline = range.timeline;
        String initialOffset = EmptyKit.isNotBlank(lastPersistedStreamOffset)
                ? lastPersistedStreamOffset
                : formatOffsetWithTimeline(range.startLsn, range.timeline);
        lastPersistedStreamOffset = initialOffset;
        WalPageDecoder decoder = new WalPageDecoder(range.startLsn, segSize);
        EdbTdeWalDecryptor walDecryptor = newWalDecryptorIfConfigured(range.startLsn);
        AtomicBoolean inputDone = new AtomicBoolean(false);
        try (ConcurrentProcessor<WalPageDecoder.RawRecord, Decoded> processor =
                     TapExecutors.createSimple(DECODE_THREADS, DECODE_QUEUE_SIZE, "physical-wal-archive")) {
            Thread consumerThread = new Thread(() -> consumeLoop(processor, isAlive, initialOffset, inputDone));
            consumerThread.setName("physical-wal-miner-ArchiveConsumer");
            consumerThread.start();
            long cursor = range.startLsn;
            try {
                while (cursor < range.endLsn && isAlive.get() && threadException.get() == null) {
                    long segmentStart = (cursor / segSize) * segSize;
                    long chunkEnd = Math.min(range.endLsn, segmentStart + segSize);
                    Path segment = archive.obtain(range.timeline, cursor);
                    if (segment == null) {
                        throw new FileNotFoundException("WAL archive does not contain "
                                + WalArchive.segmentFileName(cursor, range.timeline, segSize)
                                + " for timeline " + range.timeline);
                    }
                    byte[] bytes = archive.readRange(segment, segmentStart, cursor, chunkEnd);
                    if (bytes.length == 0) {
                        throw new EOFException("WAL archive segment is empty at " + lsnStr(cursor)
                                + ": " + segment);
                    }
                    if (walDecryptor != null) {
                        bytes = walDecryptor.decrypt(cursor, bytes, 0, bytes.length);
                    }
                    decoder.feed(bytes, 0, bytes.length);
                    WalPageDecoder.RawRecord raw;
                    while ((raw = decoder.nextRecord()) != null) {
                        if (!submit(processor, raw, isAlive, null, new long[]{0L})) {
                            break;
                        }
                    }
                    decoder.compact();
                    cursor = chunkEnd;
                }
            } catch (Throwable t) {
                threadException.compareAndSet(null, t);
                throw t;
            } finally {
                inputDone.set(true);
                try {
                    consumerThread.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
            if (threadException.get() != null) {
                Throwable failure = threadException.get();
                if (failure instanceof TapPdkRetryableEx) {
                    throw failure;
                }
                throw new RuntimeException(failure);
            }
        }
    }

    private PGReplicationStream startPhysicalStream(Connection conn, TimelineSource source, long startLsn) throws SQLException {
        LogSequenceNumber startPosition = LogSequenceNumber.valueOf(startLsn);
        int streamTimeline = timelineForLsn(startLsn);
        if (!timelineChanged || streamTimeline <= 0 || streamTimeline == currentTimeline) {
            PGConnection pg = conn.unwrap(PGConnection.class);
            return pg.getReplicationAPI()
                    .replicationStream()
                    .physical()
                    .withSlotName(slotName)
                    .withStartPosition(startPosition)
                    .start();
        }
        String query = buildStartPhysicalReplicationQuery(slotName, startPosition, streamTimeline);
        tapLogger.info("Physical WAL miner opens ancestor timeline stream on {}:{} at lsn {} timeline {}",
                source.host, source.port, startPosition.asString(), streamTimeline);
        BaseConnection baseConnection = conn.unwrap(BaseConnection.class);
        CopyDual copyDual = (CopyDual) baseConnection.getQueryExecutor().startCopy(query, true);
        return new V3PGReplicationStream(copyDual, startPosition, TimeUnit.SECONDS.toMillis(10), ReplicationType.PHYSICAL);
    }

    static String buildStartPhysicalReplicationQuery(String slotName, LogSequenceNumber startPosition, int timeline) {
        StringBuilder query = new StringBuilder("START_REPLICATION");
        if (EmptyKit.isNotBlank(slotName)) {
            query.append(" SLOT ").append(slotName);
        }
        query.append(" PHYSICAL ").append(startPosition.asString());
        if (timeline > 0) {
            query.append(" TIMELINE ").append(timeline);
        }
        return query.toString();
    }

    /* Reader thread: serially frames the WAL byte stream (WalPageDecoder is
     * stateful) and offloads the heavy per-record decoding to a thread pool. A
     * single consumer thread drains the processor in submission order, so the
     * transaction buffer and emitted LSN sequence stay correct. */
    private void run(PGReplicationStream stream, long startLsnLong, long segSize, Supplier<Boolean> isAlive) throws Throwable {
        activeStream = stream;
        recoveryStreamGeneration = recoveryState.generation();
        recoveryStreamStartLsn = Math.max(emitFromLsn, currentTimelineStartPoint);
        recoveryStreamTimeline = timelineForLsn(startLsnLong);
        advanceSavedTimelineBaseline();
        WalPageDecoder decoder = null;
        EdbTdeWalDecryptor walDecryptor = newWalDecryptorIfConfigured(startLsnLong);
        long nextChunkLsn = startLsnLong;
        // Frame from startLsnLong (possibly the checkpoint redo) but report offsets
        // only from emitFromLsn so the saved resume point never moves backwards
        // while the cache-warming prefix is being replayed.
        String initialOffset = formatOffsetWithTimeline(emitFromLsn, timelineForLsn(emitFromLsn));
        long[] lastStatusUpdateMs = {0L};
        // Stalled-stream detection: after a cluster failover the connected standby
        // is re-joined to the new primary on a different timeline and its walsender
        // may stop delivering WAL — the stream stays "live" (slot active, no
        // error) but consumes nothing, forever. Track how long we have received no
        // WAL data; when the stall exceeds the configured timeout the source
        // timeline is probed and a failover triggers an in-process recovery (see
        // probeStallIfDue) instead of waiting for a manual task restart.
        resetStallDetection();
        long lastDataMs = System.currentTimeMillis();
        try (ConcurrentProcessor<WalPageDecoder.RawRecord, Decoded> processor =
                     TapExecutors.createSimple(DECODE_THREADS, DECODE_QUEUE_SIZE, "physical-wal-miner")) {
            Thread consumerThread = new Thread(() -> consumeLoop(processor, isAlive, initialOffset));
            consumerThread.setName("physical-wal-miner-Consumer");
            consumerThread.start();
            try {
                while (isAlive.get() && threadException.get() == null) {
                    ByteBuffer buf = stream.readPending();
                    if (buf == null) {
                        // Idle: no WAL data. This is also where a failover-induced
                        // stall surfaces — the stream stays live (slot active) but
                        // the walsender stops delivering. Probe here, NOT in the
                        // data-received branch where lastDataMs is always fresh,
                        // so a silent stall is detected and auto-recovered.
                        updateReplicationStatusIfDue(stream, lastStatusUpdateMs, false);
                        probeStallIfDue(lastDataMs);
                        TimeUnit.MILLISECONDS.sleep(10);
                        continue;
                    }
                    LogSequenceNumber recv = stream.getLastReceiveLSN();
                    if (recv != null) {
                        lastReceiveLsnForStatus.set(recv.asLong());
                        updateReplicationStatusIfDue(stream, lastStatusUpdateMs, false);
                    }
                    lastDataMs = System.currentTimeMillis();
                    int n = buf.remaining();
                    byte[] arr = new byte[n];
                    buf.get(arr);
                    long chunkStartLsn = nextChunkLsn;
                    if (recv != null) {
                        chunkStartLsn = recv.asLong() - n;
                    }
                    if (decoder == null || chunkStartLsn != nextChunkLsn) {
                        decoder = new WalPageDecoder(chunkStartLsn, segSize);
                    }
                    if (walDecryptor != null) {
                        arr = walDecryptor.decrypt(chunkStartLsn, arr, 0, n);
                    }
                    nextChunkLsn = chunkStartLsn + n;
                    decoder.feed(arr, 0, n);
                    WalPageDecoder.RawRecord raw;
                    while ((raw = decoder.nextRecord()) != null) {
                        if (!submit(processor, raw, isAlive, stream, lastStatusUpdateMs)) {
                            break;
                        }
                    }
                    decoder.compact();
                    recv = stream.getLastReceiveLSN();
                    if (recv != null) {
                        lastReceiveLsnForStatus.set(recv.asLong());
                        updateReplicationStatusIfDue(stream, lastStatusUpdateMs, false);
                    }
                }
            } catch (Throwable t) {
                if (threadException.get() == null) {
                    throw t;
                }
            } finally {
                ErrorKit.ignoreAnyError(() -> updateReplicationStatusIfDue(stream, lastStatusUpdateMs, true));
                ErrorKit.ignoreAnyError(stream::close);
                if (activeStream == stream) {
                    activeStream = null;
                }
            }
            ErrorKit.ignoreAnyError(consumerThread::join);
        }
        if (threadException.get() != null) {
            Throwable t = threadException.get();
            if (t instanceof TapPdkRetryableEx) {
                throw t;
            }
            throw new RuntimeException(t);
        }
    }

    public void stopWithException(Throwable t) {
        threadException.set(t);
        PGReplicationStream stream = activeStream;
        if (stream != null) {
            ErrorKit.ignoreAnyError(stream::close);
        }
    }

    public int knownTimelineFloor() {
        return Math.max(savedTimeline, currentTimeline);
    }

    private void resetStallDetection() {
        lastStallProbeMs = 0L;
        stallProbeFailures = 0;
        stallIdleLogged = false;
        ancestorCatchupStallCount = 0;
    }

    /* Close and drop spill state left behind by the stalled stream. The files
     * themselves stay in place (the spill dir is removed by the outer finally);
     * a re-delivered xid after recovery starts a fresh in-memory bucket and
     * writes a new spill file. */
    private void resetSpillStateForRecovery() {
        for (SpillState ss : spillStates.values()) {
            closeSpillWriterQuietly(ss);
        }
        spillStates.clear();
    }

    /* A failover moves the WAL source onto a new timeline; the page overlays
     * hold old-timeline page states whose reconstructed before-images no longer
     * apply. Recreate the page caches, decode context and DDL-watch catalog
     * overlay before re-opening the stream — the same clean state a task
     * restart gets. buildDdlWatch() re-queries the catalog on the current node;
     * if it cannot reach it (it should — the stall probe just succeeded) it
     * keeps the previous overlay and logs a warning. */
    private void resetCachesForRecovery() {
        pageCache = walLevelLogical ? null : new PageStateCache(getPageCacheCapacity());
        decodeCtx = new HeapRmgrDecoder.Ctx(pageCache, walLevelLogical,
                isWalDebugEnabled() ? tapLogger::info : null);
        buildDdlWatch();
    }

    /* Stall detection for the reader loop: when no WAL data has arrived for
     * longer than the stall timeout, probe the source node's current timeline.
     *
     * - timeline moved (known vs. live): the cluster failed over under this
     *   stream. Signal the recovery loop via stopWithException(TapPdkRetryableEx)
     *   wrapping StreamStalledException so the stream is closed cleanly, the
     *   reader/consumer threads exit, and the miner re-detects the timeline and
     *   re-opens from the last persisted offset.
     * - timeline unchanged: a healthy idle cluster (no writes) — keep waiting.
     * - probe failed: the connected node is unreachable; after a few consecutive
     *   failures hand the restart to the task framework (same signal path).
     */
    private void probeStallIfDue(long lastDataMs) {
        long now = System.currentTimeMillis();
        if (now - lastDataMs < getStallTimeoutMs()) {
            return; // WAL is flowing, or the stall window has not elapsed yet
        }
        if (now - lastStallProbeMs < getStallProbeIntervalMs()) {
            return; // probe at most once per interval while stalled
        }
        lastStallProbeMs = now;
        long idleMs = now - lastDataMs;
        int liveTimeline = queryActiveTimeline();
        int clusterTimeline = queryMaxTimelineAcrossSources();
        // Reference the timeline the stream is currently expected to run on (the
        // recovery loop refreshes currentTimeline after each recovery) rather than
        // the persisted offset's tag: right after a recovery the offset still
        // carries its old-timeline tag until the first commit, so comparing against
        // it would miss a failback to the offset's original timeline.
        int knownTimeline = currentTimeline > 0 ? currentTimeline : savedTimeline;
        if (clusterTimeline > 0 && knownTimeline > 0 && clusterTimeline > knownTimeline) {
            // The cluster has already advanced to a higher timeline while the node
            // this stream is connected to is still stranded on the old one — its
            // upstream primary was promoted away or stopped and a native PG cluster
            // does not rejoin standbys automatically. No WAL can ever flow on this
            // stream: hand the recovery loop the signal so it re-probes every
            // configured node and re-opens on the current primary.
            tapLogger.warn("Physical WAL miner WAL stream has been idle for {} ms and the cluster has advanced "
                            + "to timeline {} while this stream's node still reports {} — the node is stranded "
                            + "behind the current primary (a native PG cluster does not rejoin standbys "
                            + "automatically). The miner will re-open the stream on the current timeline "
                            + "from the last persisted offset {}.",
                    idleMs, clusterTimeline, liveTimeline > 0 ? liveTimeline : "unknown",
                    lastPersistedStreamOffset);
            stopWithException(new TapPdkRetryableEx("postgres", new StreamStalledException(
                    "Physical WAL stream stalled: the connected node is stranded on timeline "
                            + knownTimeline + " while the cluster is on " + clusterTimeline)));
            return;
        }
        if (liveTimeline > 0 && knownTimeline > 0 && liveTimeline != knownTimeline) {
            tapLogger.warn("Physical WAL miner WAL stream has been idle for {} ms and the source node timeline "
                            + "changed from {} to {} — the cluster failed over while the stream was connected. "
                            + "The miner will re-detect the timeline and re-open the stream from the last "
                            + "persisted offset {}.",
                    idleMs, knownTimeline, liveTimeline, lastPersistedStreamOffset);
            stopWithException(new TapPdkRetryableEx("postgres", new StreamStalledException(
                    "Physical WAL stream stalled after timeline change " + knownTimeline + " -> " + liveTimeline)));
            return;
        }
        if (restorePrimaryAfterTimelineCatchup && liveTimeline > 0) {
            // Ancestor catch-up mode with an idle stream. The stream is reading
            // pre-fork WAL from an old timeline, but nothing is flowing: the
            // ancestor segments are usually missing on every node (recycled, or
            // overwritten by the same-numbered segment on a later timeline, e.g.
            // timeline 6's segment 5 was replaced by timeline 7's segment 5), so
            // the walsender can never deliver past the gap and the catch-up can
            // never reach restorePrimaryAtLsn. Waiting longer will not help; after
            // a few idle probes the catch-up is treated as stalled, which fails
            // the task by default instead of skipping the already-unavailable
            // ancestor range (see isUnsafeTimelineResumeEnabled).
            ancestorCatchupStallCount++;
            if (ancestorCatchupStallCount >= ANCESTOR_CATCHUP_STALL_LIMIT) {
                tapLogger.warn("Physical WAL miner ancestor catch-up stream has been idle for {} ms across {} "
                                + "probes while trying to catch up to the current timeline start {} — the "
                                + "ancestor WAL segments are no longer available on any node (recycled or "
                                + "overwritten by later timelines). WAL between the saved offset {} and the "
                                + "current timeline start is no longer retrievable.",
                        idleMs, ancestorCatchupStallCount, lsnStr(restorePrimaryAtLsn),
                        lastPersistedStreamOffset);
                stopWithException(new TapPdkRetryableEx("postgres", new AncestorCatchupStalledException(
                        "Ancestor timeline WAL is not flowing during catch-up (segments unavailable); "
                                + "resume from the current timeline start " + lsnStr(restorePrimaryAtLsn))));
                return;
            }
            tapLogger.warn("Physical WAL miner ancestor catch-up stream idle for {} ms (probe {}/{}) — ancestor "
                            + "WAL segments may be missing on the connected node.",
                    idleMs, ancestorCatchupStallCount, ANCESTOR_CATCHUP_STALL_LIMIT);
            return;
        }
        if (liveTimeline <= 0) {
            stallProbeFailures++;
            if (stallProbeFailures >= STALL_PROBE_FAILURE_LIMIT) {
                tapLogger.warn("Physical WAL miner WAL stream has been idle for {} ms and the source node could not "
                                + "be reached for {} consecutive timeline probes. Handing the restart to the task "
                                + "framework.",
                        idleMs, stallProbeFailures);
                stopWithException(new TapPdkRetryableEx("postgres", new StreamStalledException(
                        "Physical WAL stream stalled and the source node is unreachable")));
                return;
            }
            tapLogger.warn("Physical WAL miner WAL stream has been idle for {} ms and the timeline probe failed "
                            + "(attempt {}/{}). Keeping the stream open and retrying the probe.",
                    idleMs, stallProbeFailures, STALL_PROBE_FAILURE_LIMIT);
            return;
        }
        stallProbeFailures = 0;
        if (!stallIdleLogged) {
            tapLogger.info("Physical WAL miner WAL stream idle for {} ms — no recent WAL activity on source timeline "
                            + "{} and no failover detected. Keeping the stream open.",
                    idleMs, liveTimeline);
            stallIdleLogged = true;
        }
    }

    /* How long a WAL stream may sit without any received data before the miner
     * suspects a failover-induced stall and probes the source timeline. Tune via
     * system property tapdata.wal.stall.timeout.ms or env TAPDATA_WAL_STALL_TIMEOUT_MS.
     * Must exceed the cluster's election/failover latency so a healthy but idle
     * cluster is never misclassified; 60s is a safe default for a ~30s failover
     * window. */
    private long getStallTimeoutMs() {
        return parsePositiveLong("tapdata.wal.stall.timeout.ms", "TAPDATA_WAL_STALL_TIMEOUT_MS", 60_000L);
    }

    /* Minimum interval between timeline probes while a stream is stalled. */
    private long getStallProbeIntervalMs() {
        return parsePositiveLong("tapdata.wal.stall.probe.interval.ms", "TAPDATA_WAL_STALL_PROBE_INTERVAL_MS", 10_000L);
    }

    private static long parsePositiveLong(String sysProp, String envName, long fallback) {
        String raw = System.getProperty(sysProp);
        if (raw == null || raw.trim().isEmpty()) {
            raw = System.getenv(envName);
        }
        if (raw == null || raw.trim().isEmpty()) {
            return fallback;
        }
        try {
            long v = Long.parseLong(raw.trim());
            return v > 0 ? v : fallback;
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /* Offer a record for parallel decoding, blocking with backpressure until the
     * processor accepts it; returns false if shutdown or a decode error aborts. */
    private boolean submit(ConcurrentProcessor<WalPageDecoder.RawRecord, Decoded> processor,
                           WalPageDecoder.RawRecord raw, Supplier<Boolean> isAlive,
                           PGReplicationStream stream, long[] lastStatusUpdateMs) throws Exception {
        while (isAlive.get() && threadException.get() == null) {
            // Check if DDL barrier is active - if so, pause submission until
            // consumer thread clears it after downstream acknowledges schema update
            synchronized (ddlBarrierLock) {
                while (ddlBarrierActive && isAlive.get() && threadException.get() == null) {
                    tapLogger.info("Physical WAL miner reader thread paused - waiting for DDL barrier to clear");
                    try {
                        ddlBarrierLock.wait(1000);  // Wait max 1 second, then recheck conditions
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                    updateReplicationStatusIfDue(stream, lastStatusUpdateMs, false);
                }
            }
            if (processor.runAsync(raw, this::decodeUnit, 1, TimeUnit.SECONDS)) {
                return true;
            }
            if (stream != null) {
                updateReplicationStatusIfDue(stream, lastStatusUpdateMs, false);
            }
        }
        return false;
    }

    /* Send a standby status update to prevent wal_sender_timeout disconnects.
     * IMPORTANT: this does NOT advance the replication slot. The slot's
     * confirmed_flush_lsn is only advanced on transaction COMMIT via the
     * connector's flushOffset path. Reporting the receive LSN as "flushed"
     * would allow WAL to be recycled before the consumer has actually
     * committed the data — a process crash at that point would lose the
     * uncommitted WAL segment. */
    private void updateReplicationStatusIfDue(PGReplicationStream stream, long[] lastStatusUpdateMs, boolean force) throws Exception {
        long now = System.currentTimeMillis();
        if (!force && now - lastStatusUpdateMs[0] < REPLICATION_STATUS_INTERVAL_MS) {
            return;
        }
        // Only send a status update if we have received at least some WAL;
        // the flushed/applied LSNs are left at their last committed values
        // so the slot is NOT advanced here — this is purely a keepalive.
        long recvLong = lastReceiveLsnForStatus.get();
        if (recvLong <= 0) {
            return;
        }
        try {
            stream.forceUpdateStatus();
            lastStatusUpdateMs[0] = now;
        } catch (Exception e) {
            if (force || !(e instanceof org.postgresql.util.PSQLException)) {
                throw e;
            }
            // Shutdown-time Broken Pipe is expected and swallowed
            tapLogger.warn("Physical WAL miner failed to update replication status: {}", e.getMessage());
        }
    }

    /* Consumer thread: drains decoded units in submission order, buffers heap
     * changes per transaction and flushes them on COMMIT, preserving LSN order. */
    private void consumeLoop(ConcurrentProcessor<WalPageDecoder.RawRecord, Decoded> processor,
                             Supplier<Boolean> isAlive, String initialOffset) {
        consumeLoop(processor, isAlive, initialOffset, null);
    }

    private void consumeLoop(ConcurrentProcessor<WalPageDecoder.RawRecord, Decoded> processor,
                             Supplier<Boolean> isAlive, String initialOffset, AtomicBoolean inputDone) {
        List<TapEvent> batch = new ArrayList<>();
        // The persisted resume offset must always sit on a transaction boundary.
        // Emitted batches only ever contain committed changes, so saving a
        // mid-transaction position (a buffered HEAP record, or the reader's receive
        // LSN that runs ahead of the consumer) would, on restart, make PG resend
        // only the records at/after that point — replaying an in-flight transaction
        // partially. That surfaces downstream as duplicate inserts / primary-key
        // conflicts (or silently drops the skipped half). Advance it on COMMIT/ABORT
        // only.
        String lastCommitOffset = initialOffset;
        // Furthest position the consumer has actually processed. Lets the resume
        // offset progress during idle, but only when no transaction is open so it
        // remains a safe boundary (anything the reader fetched beyond it is re-read
        // on restart).
        String lastProcessedOffset = initialOffset;
        long lastHeartbeat = System.currentTimeMillis();
        lastPersistedStreamOffset = initialOffset;
        int idleAfterInputDone = 0;
        try {
            while (shouldContinueConsuming(isAlive)) {
                Decoded d;
                try {
                    d = processor.get(1, TimeUnit.SECONDS);
                } catch (ConcurrentProcessorApplyException e) {
                    threadException.set(e.getCause() != null ? e.getCause() : e);
                    return;
                }
                if (d != null) {
                    idleAfterInputDone = 0;
                    String safeOffsetBeforeApply = lastCommitOffset;
                    // Hold offsets back during the cache-warming prefix so a crash
                    // there cannot rewind the saved resume point below the emit
                    // position (which would re-emit snapshot/prior changes).
                    if (d.nextLsn >= emitFromLsn) {
                        lastProcessedOffset = d.offset;
                        if (d.kind == Decoded.COMMIT || d.kind == Decoded.ABORT) {
                            lastCommitOffset = d.offset;
                        }
                    }
                    batch = applyDecoded(d, batch, safeOffsetBeforeApply);
                    if (batch.size() >= recordSize) {
                        consumer.accept(batch, lastCommitOffset);
                        rememberPersistedStreamOffset(lastCommitOffset);
                        batch = new ArrayList<>();
                        maybeRestorePrimaryAfterTimelineCatchup(lastCommitOffset);
                    }
                } else if (!batch.isEmpty()) {
                    consumer.accept(batch, lastCommitOffset);
                    rememberPersistedStreamOffset(lastCommitOffset);
                    batch = new ArrayList<>();
                    lastHeartbeat = System.currentTimeMillis();
                    maybeRestorePrimaryAfterTimelineCatchup(lastCommitOffset);
                    idleAfterInputDone = 0;
                } else if (System.currentTimeMillis() - lastHeartbeat >= HEARTBEAT_INTERVAL_MS) {
                    // Idle with nothing buffered: advance to the caught-up position
                    // only when no transaction is open; otherwise hold at the last
                    // committed boundary so the open transaction's earlier changes
                    // are not skipped on restart.
                    String hb = pendingByXid.isEmpty() ? lastProcessedOffset : lastCommitOffset;
                    consumer.accept(Collections.singletonList(new HeartbeatEvent().init().referenceTime(System.currentTimeMillis())), hb);
                    rememberPersistedStreamOffset(hb);
                    lastHeartbeat = System.currentTimeMillis();
                    maybeRestorePrimaryAfterTimelineCatchup(hb);
                    idleAfterInputDone = 0;
                } else if (inputDone != null && inputDone.get() && ++idleAfterInputDone >= 2) {
                    break;
                }
            }
        } catch (Exception e) {
            threadException.set(e);
        }
    }

    private boolean shouldContinueConsuming(Supplier<Boolean> isAlive) {
        return isAlive.get() && threadException.get() == null;
    }

    private void rememberPersistedStreamOffset(String offset) {
        if (EmptyKit.isNotBlank(offset)) {
            lastPersistedStreamOffset = offset;
            completeRecoveryIfCaughtUp(offset);
        }
    }

    private void completeRecoveryIfCaughtUp(String offset) {
        if (!recoveryState.isRecovering() || restorePrimaryAfterTimelineCatchup
                || timelineChanged || recoveryStreamTimeline != currentTimeline
                || currentTimeline <= 0 || parseOffsetLsn(offset) <= recoveryStreamStartLsn
                || !offset.endsWith(",timeline=" + currentTimeline)) {
            return;
        }
        TimelineSourceState source = probeTimelineSource(activeTimelineSource);
        if (source == null || source.timeline != currentTimeline) {
            return;
        }
        if (queryMaxTimelineAcrossSources() > currentTimeline) {
            recoveryState.begin();
            return;
        }
        if (recoveryState.complete(recoveryStreamGeneration)) {
            tapLogger.info("Physical WAL primary-first recovery complete: source={}, timeline={}, consumer-confirmed offset={}; "
                    + "current recovery generation confirmed without unsafe resume; earlier skipped WAL is not restored, standby preference may resume",
                    source.source.id(), currentTimeline, offset);
        }
    }

    private void maybeRestorePrimaryAfterTimelineCatchup(String persistedOffset) {
        if (!restorePrimaryAfterTimelineCatchup || restorePrimaryAtLsn <= 0 || EmptyKit.isBlank(persistedOffset)) {
            return;
        }
        long persistedLsn = parseOffsetLsn(persistedOffset);
        if (persistedLsn < restorePrimaryAtLsn) {
            return;
        }
        String sourceId = timelineCatchupSourceId;
        String restoreAt = lsnStr(restorePrimaryAtLsn);
        String reconnectTarget = "the current-timeline primary node";
        clearPrimaryRestoreAfterTimelineCatchup();
        throw new TapPdkRetryableEx("postgres", new TimelineCatchupRetryException("Physical WAL miner has caught up "
                + "ancestor timeline WAL from " + sourceId + " to the current timeline start " + restoreAt
                + ". Switching CDC to " + reconnectTarget + "."));
    }

    private long parseOffsetLsn(String offset) {
        if (EmptyKit.isBlank(offset)) {
            return 0L;
        }
        String lsn = offset.split(",", 2)[0].trim();
        try {
            return LogSequenceNumber.valueOf(lsn).asLong();
        } catch (RuntimeException ignored) {
            return 0L;
        }
    }

    /* Decode unit executed on pool threads.
     *
     * Fast path: when wal_level=logical, DML WAL carries enough tuple bytes to
     * decode without PageStateCache. The worker may pre-decode those records
     * with logicalFastDecodeCtx, which has no cache and no page-state tracking.
     *
     * Slow path: replica-level WAL and any DDL-sensitive record are decoded on
     * the consumer thread in WAL order. Workers must not mutate page cache,
     * catalog pending changes, or DDL state.
     *
     * Any unchecked exception from XLogRecord.parse is swallowed here and the
     * record is downgraded to OTHER. Letting it escape would surface as a
     * ConcurrentProcessorApplyException on get() and kill the entire miner. */
    private Decoded decodeUnit(WalPageDecoder.RawRecord raw) {
        Decoded d = new Decoded();
        d.offset = formatOffsetWithTimeline(raw.nextLsn, timelineForLsn(raw.nextLsn));
        d.nextLsn = raw.nextLsn;
        try {
            XLogRecord rec = XLogRecord.parse(raw);
            d.rec = rec;
            if (rec.rmid == RM_HEAP_ID || rec.rmid == RM_HEAP2_ID) {
                d.kind = Decoded.HEAP;
                // Buffer under the top-level xid so subtransaction (savepoint /
                // PL-pgSQL EXCEPTION) changes flush on the top-level COMMIT instead
                // of leaking forever under their subxid.
                d.xid = rec.topXid != 0 ? rec.topXid : rec.xid;
                XLogRecord.BlockRef b0 = rec.block(0);
                d.relNumber = b0 != null ? b0.relNumber : 0;
                if (walLevelLogical) {
                    // Only logical-level WAL is safe to pre-decode: the context
                    // below cannot touch PageStateCache. Consumer validates the
                    // schema version and same-xid DDL state before using d.redos.
                    RelationInfo rel = resolveRelForFastDecode(d.relNumber);
                    if (rel != null) {
                        d.rel = rel;
                        String tableKey = rel.schema + "." + rel.table;
                        d.schemaVersion = schemaVersions.getOrDefault(tableKey, 0);
                        d.redos = decodeHeapLogicalFast(rec, rel);
                    }
                }
            } else if (rec.rmid == RM_TRANSACTION_ID) {
                d.xid = rec.xid;
                int op = rec.info & XLOG_XACT_OPMASK;
                if (op == XLOG_XACT_COMMIT || op == XLOG_XACT_COMMIT_PREPARED) {
                    d.kind = Decoded.COMMIT;
                    d.commitMillis = readCommitMillis(rec.mainData);
                    d.subxids = readSubxacts(rec.mainData, rec.info);
                } else if (op == XLOG_XACT_ABORT || op == XLOG_XACT_ABORT_PREPARED) {
                    d.kind = Decoded.ABORT;
                    d.subxids = readSubxacts(rec.mainData, rec.info);
                } else if (op == XLOG_XACT_ASSIGNMENT) {
                    d.kind = Decoded.ASSIGNMENT;
                    XactAssignment assignment = readAssignment(rec.mainData);
                    d.xid = assignment.topXid != 0 ? assignment.topXid : rec.xid;
                    d.subxids = assignment.subxids;
                }
            } else if (rec.rmid == RM_XLOG_ID) {
                d.kind = Decoded.XLOG;
            }
        } catch (RuntimeException ex) {
            tapLogger.warn("skip WAL record at lsn={} due to parse error: {}",
                    lsnStr(raw.lsn), ex.getMessage());
            d.kind = Decoded.OTHER;
            d.rec = null;
        }
        return d;
    }

    /* Pool-thread lookup for the logical fast path. This deliberately does not
     * apply or consume pendingColumnChanges: those are WAL-order side effects and
     * belong to resolveRelForConsumer(). */
    private RelationInfo resolveRelForFastDecode(long relNumber) {
        if (relNumber <= 0) {
            return null;
        }
        if (pgAttributeRelNode > 0 && relNumber == pgAttributeRelNode) {
            return null;
        }
        RelationInfo rel = catalog.lookup(relNumber);
        if (rel == null || !allowed(rel)) {
            return null;
        }
        return rel;
    }

    /* Consumer-thread relation resolution. Called from applyDecoded after any
     * catalog DDL updates for earlier LSNs have already been applied, guaranteeing
     * the DML decode sees the correct column layout. */
    private RelationInfo resolveRelForConsumer(long relNumber) {
        if (relNumber <= 0) {
            return null;
        }
        RelationInfo rel = catalog.lookup(relNumber);
        if (rel == null || !allowed(rel)) {
            return null;
        }
        // Apply and consume any pending DDL column changes for this table.
        // Keyed by schema.table, not relfilenode, because DDL detection uses
        // pg_attribute.attrelid (pg_class OID) which may differ from relfilenode
        // after TRUNCATE / VACUUM FULL.
        String tableKey = rel.schema + "." + rel.table;
        List<RelationCatalog.PgAttributeChange> pending = pendingColumnChanges.remove(tableKey);
        if (pending != null) {
            if (isWalDebugEnabled()) {
                tapLogger.info("[WAL-DEBUG] applying {} pending pg_attribute change(s) to {}.{} before DML decode; beforeColumns={}",
                        pending.size(), rel.schema, rel.table, columnLayout(rel));
            }
            rel = catalog.applyPendingChangesWithTypeInfo(rel, pending);
            catalog.cache(relNumber, rel);
            if (isWalDebugEnabled()) {
                tapLogger.info("[WAL-DEBUG] applied pending pg_attribute changes to {}.{}; afterColumns={}",
                        rel.schema, rel.table, columnLayout(rel));
            }
        }
        return rel;
    }

    /* Side-effect-free pool decode for wal_level=logical. Never call this for
     * replica-level WAL: old/new tuple reconstruction may require PageStateCache
     * and must run in consumer WAL order. */
    private List<NormalRedo> decodeHeapLogicalFast(XLogRecord rec, RelationInfo rel) {
        List<NormalRedo> redos;
        try {
            redos = HeapRmgrDecoder.decode(rec, rel, logicalFastDecodeCtx);
        } catch (RuntimeException ex) {
            tapLogger.warn("skip logical fast heap record at lsn={} rel={}.{} due to decode error: {}",
                    lsnStr(rec.lsn), rel.schema, rel.table, ex.getMessage());
            return Collections.emptyList();
        }
        for (NormalRedo r : redos) {
            r.setCdcSequenceId(rec.lsn);
            r.setSourceXid(rec.xid);
        }
        return expandKeyUpdates(redos, rel);
    }

    /* Consumer-side heap decode + page-state maintenance. Must run on the
     * single consumer thread because PageStateCache mutations and the
     * mini-redo applied by HeapRmgrDecoder are not thread-safe. A decode
     * failure on a single record is logged and the record is skipped — the
     * stream must keep advancing so the slot can be released. */
    private List<NormalRedo> decodeHeapOnConsumer(XLogRecord rec, RelationInfo rel) {
        List<NormalRedo> redos;
        try {
            redos = HeapRmgrDecoder.decode(rec, rel, decodeCtx);
        } catch (RuntimeException ex) {
            tapLogger.warn("skip heap record at lsn={} rel={}.{} due to decode error: {}",
                    lsnStr(rec.lsn), rel.schema, rel.table, ex.getMessage());
            return Collections.emptyList();
        }
        for (NormalRedo r : redos) {
            r.setCdcSequenceId(rec.lsn);   // source LSN, used to order a transaction's changes
            r.setSourceXid(rec.xid);
        }
        return expandKeyUpdates(redos, rel);
    }

    /* A heap UPDATE that changes a primary-key / replica-identity column value is
     * not idempotent under the at-least-once replay inherent to CDC bootstrap and
     * resume: re-applying "UPDATE ... SET pk=B WHERE pk=A" after the row has
     * already moved to B (the ABA case) makes the target miss the old row and
     * fall back to inserting B, which collides with the existing B and surfaces
     * downstream as a duplicate-key conflict. Rewrite such an UPDATE as
     * DELETE(before) + INSERT(after) so each half survives replay (delete-missing
     * is a no-op, insert is upserted). Requires a before-image carrying the key
     * columns; when it is unavailable (page-cache miss under wal_level=replica)
     * the original UPDATE is kept unchanged. */
    static List<NormalRedo> expandKeyUpdates(List<NormalRedo> redos, RelationInfo rel) {
        if (rel.keyColumns == null || rel.keyColumns.isEmpty()) {
            return redos;
        }
        List<NormalRedo> out = null;
        for (int i = 0; i < redos.size(); i++) {
            NormalRedo r = redos.get(i);
            if (isKeyChangingUpdate(r, rel.keyColumns)) {
                if (out == null) {
                    out = new ArrayList<>(redos.subList(0, i));
                }
                out.add(asDelete(r));
                out.add(asInsert(r));
            } else if (out != null) {
                out.add(r);
            }
        }
        return out == null ? redos : out;
    }

    static boolean isKeyChangingUpdate(NormalRedo r, List<String> keyColumns) {
        if (!NormalRedo.OperationEnum.UPDATE.name().equals(r.getOperation())) {
            return false;
        }
        Map<String, Object> before = r.getUndoRecord();
        Map<String, Object> after = r.getRedoRecord();
        if (before == null || after == null) {
            return false;
        }
        for (String k : keyColumns) {
            if (!before.containsKey(k)) {
                return false;   // key not recovered in the before-image: cannot tell, keep the UPDATE
            }
            if (!Objects.equals(before.get(k), after.get(k))) {
                return true;
            }
        }
        return false;
    }

    private static NormalRedo asDelete(NormalRedo u) {
        NormalRedo d = copyMeta(u);
        d.setOperation(NormalRedo.OperationEnum.DELETE.name());
        d.setUndoRecord(u.getUndoRecord());   // before-image identifies the old-key row to remove
        return d;
    }

    private static NormalRedo asInsert(NormalRedo u) {
        NormalRedo i = copyMeta(u);
        i.setOperation(NormalRedo.OperationEnum.INSERT.name());
        i.setRedoRecord(u.getRedoRecord());   // after-image is the new-key row to (up)insert
        return i;
    }

    /* Carry forward only the fields set at decode time; timestamp and
     * cdcSequenceStr are stamped later in the COMMIT drain loop. */
    private static NormalRedo copyMeta(NormalRedo u) {
        NormalRedo c = new NormalRedo();
        c.setNameSpace(u.getNameSpace());
        c.setTableName(u.getTableName());
        c.setTransactionId(u.getTransactionId());
        c.setCdcSequenceId(u.getCdcSequenceId());
        c.setSourceXid(u.getSourceXid());
        return c;
    }

    /* Drop cached pages only for a relation-wide rewrite (truncate). Per-page
     * maintenance (prune/vacuum/freeze/visibility) is deliberately a no-op: with
     * the logical overlay the visible tuple at every live offset is unchanged by
     * those records, and under wal_level=replica dropping a hot page would leave
     * it without an FPI to reseed from until the next checkpoint — exactly the
     * desync that stranded later UPDATE/DELETE with a null before-image. */
    private void invalidateForMaintenance(XLogRecord rec) {
        if (pageCache == null) {
            return;
        }
        if (rec.rmid == RM_HEAP_ID && rec.heapOp() == XLOG_HEAP_TRUNCATE) {
            // Payload lists relids but parsing them adds little value here;
            // truncate is rare in OLTP, so we drop every block ref carried by
            // the record (and accept the small risk of a stale entry for a
            // relation referenced only by the relid list).
            for (XLogRecord.BlockRef b : rec.blocks) {
                pageCache.invalidateRelation(b.relNumber);
            }
            if (isWalDebugEnabled()) {
                tapLogger.info("[WAL-DEBUG] TRUNCATE rmid={} lsn={} cacheSize={}", rec.rmid, lsnStr(rec.lsn), pageCache.size());
            }
            return;
        }
        if (isWalDebugEnabled() && rec.rmid == RM_HEAP2_ID) {
            int op = rec.heapOp();
            if (op == XLOG_HEAP2_PRUNE || op == XLOG_HEAP2_VACUUM
                    || op == XLOG_HEAP2_FREEZE_PAGE || op == XLOG_HEAP2_VISIBLE) {
                tapLogger.info("[WAL-DEBUG] HEAP2 maint (no-op) op=0x{} blocks={} lsn={}",
                        Integer.toHexString(op), rec.blocks.size(), lsnStr(rec.lsn));
            }
        }
    }

    /* Emit a one-line debug summary every time a checkpoint record floats by:
     * each checkpoint resets the per-page FPI-required flag, which is the
     * pivot for understanding why a given record does/doesn't carry an FPI. */
    private void logCheckpointIfAny(XLogRecord rec) {
        if (!isWalDebugEnabled() || rec.rmid != RM_XLOG_ID) {
            return;
        }
        int op = rec.info & XLR_RMGR_INFO_MASK;
        if (op == XLOG_CHECKPOINT_SHUTDOWN || op == XLOG_CHECKPOINT_ONLINE) {
            tapLogger.info("[WAL-DEBUG] CHECKPOINT kind={} lsn={} mainDataLen={} cacheSize={}",
                    op == XLOG_CHECKPOINT_SHUTDOWN ? "SHUTDOWN" : "ONLINE",
                    lsnStr(rec.lsn),
                    rec.mainData == null ? 0 : rec.mainData.length,
                    pageCache == null ? -1 : pageCache.size());
        } else if (op == XLOG_FPI || op == XLOG_FPI_FOR_HINT) {
            tapLogger.info("[WAL-DEBUG] FPI lsn={} blocks={} forHint={}",
                    lsnStr(rec.lsn), rec.blocks.size(), op == XLOG_FPI_FOR_HINT);
        }
    }

    /* Seed the page cache from *every* full-page image a record carries, no matter
     * which resource manager wrote it. PG takes an FPI on the first modification of
     * a page after a checkpoint (full_page_writes), and that image can ride on a
     * standalone XLOG_FPI / XLOG_FPI_FOR_HINT record or on a heap2 maintenance
     * record (prune/vacuum/freeze/visibility) — not only on the heap
     * INSERT/UPDATE/DELETE the decoder seeds from. Capturing the rest lets a later
     * FPI-less UPDATE/DELETE on a cold page still recover a before-image, mirroring
     * walminer's full-FPW replay. Index/system pages resolve to a null relation and
     * are skipped; RI-FULL and non-allowed relations don't use the cache. */
    private void seedFpisFromRecord(XLogRecord rec) {
        if ((pageCache == null && catalogPageCache == null) || rec.blocks.isEmpty()) {
            return;
        }
        for (XLogRecord.BlockRef b : rec.blocks) {
            if (!b.hasImage || b.image.length == 0) {
                continue;
            }
            // pg_attribute pages resolve to no user relation; seed them into the
            // dedicated catalog overlay so a later FPI-less catalog UPDATE can
            // reconstruct its before/after tuple from this page image.
            if (catalogPageCache != null && b.relNumber == pgAttributeRelNode) {
                byte[] catPage = PageImageExtractor.reconstructPage(b);
                if (catPage != null) {
                    catalogPageCache.getOrCreate(b.relNumber, b.blockNumber).seedFromImage(catPage);
                }
                continue;
            }
            if (pageCache == null) {
                continue;
            }
            RelationInfo rel = catalog.lookup(b.relNumber);
            if (rel == null || !allowed(rel)) {
                continue;
            }
            byte[] page = PageImageExtractor.reconstructPage(b);
            if (page == null) {
                continue;
            }
            CachedPage cp = pageCache.getOrCreate(b.relNumber, b.blockNumber);
            boolean applied = cp.seedFromImage(page);
            if (isWalDebugEnabled()) {
                if (applied) {
                    tapLogger.info("[WAL-DEBUG] SEED rel={}.{} blk={} offsets={} (FPI rmid={} info=0x{})",
                            rel.schema, rel.table, b.blockNumber, cp.size(),
                            rec.rmid, Integer.toHexString(rec.info & 0xFF));
                } else {
                    tapLogger.info("[WAL-DEBUG] SEED-SKIP rel={}.{} blk={} (empty/will-init FPI; kept {} tuples rmid={} info=0x{})",
                            rel.schema, rel.table, b.blockNumber, cp.size(),
                            rec.rmid, Integer.toHexString(rec.info & 0xFF));
                }
            }
        }
    }

    /* Parse the subtransaction xids carried in an xl_xact_commit / xl_xact_abort
     * body. Layout after the record header: xact_time(8) [+ xinfo(4) if HAS_INFO]
     * [+ dbinfo(8) if HAS_DBINFO] [+ nsubxacts(4) + subxids if HAS_SUBXACTS]. */
    static long[] readSubxacts(byte[] mainData, int info) {
        if (mainData == null || (info & XLOG_XACT_HAS_INFO) == 0) {
            return EMPTY_SUBXACTS;
        }
        try {
            WalByteReader r = WalByteReader.borrow(mainData);
            r.skip(8);                       // xact_time (TimestampTz)
            long xinfo = r.readUInt32();     // xl_xact_xinfo
            if ((xinfo & XACT_XINFO_HAS_DBINFO) != 0) {
                r.skip(8);                   // xl_xact_dbinfo: dbId(4) + tsId(4)
            }
            if ((xinfo & XACT_XINFO_HAS_SUBXACTS) != 0) {
                int n = (int) r.readUInt32();
                if (n <= 0) {
                    return EMPTY_SUBXACTS;
                }
                long[] subs = new long[n];
                for (int i = 0; i < n; i++) {
                    subs[i] = r.readUInt32();
                }
                return subs;
            }
        } catch (RuntimeException ignore) {
            // malformed/short body: degrade gracefully to no subxacts
        }
        return EMPTY_SUBXACTS;
    }

    static XactAssignment readAssignment(byte[] mainData) {
        if (mainData == null || mainData.length < 8) {
            return XactAssignment.EMPTY;
        }
        try {
            WalByteReader r = WalByteReader.borrow(mainData);
            long topXid = r.readUInt32();
            int n = (int) r.readUInt32();
            if (topXid == 0 || n <= 0) {
                return topXid == 0 ? XactAssignment.EMPTY : new XactAssignment(topXid, EMPTY_SUBXACTS);
            }
            long[] subs = new long[n];
            for (int i = 0; i < n; i++) {
                subs[i] = r.readUInt32();
            }
            return new XactAssignment(topXid, subs);
        } catch (RuntimeException ignore) {
            return XactAssignment.EMPTY;
        }
    }

    /* Consumer-thread application of the ordered decode result to the per-xid
     * buffer. Heap records are used from the worker only on the logical fast
     * path and only when no DDL invalidation is visible. Otherwise the consumer
     * re-decodes in WAL order with the current catalog/page-cache state.
     *
     * FPI seeding runs here in WAL order, ensuring page cache state matches the
     * actual WAL sequence regardless of pool-thread ordering. */
    private List<TapEvent> applyDecoded(Decoded d, List<TapEvent> batch, String safeOffsetBeforeApply) {
        if (d.rec != null) {
            // Seed from FPIs carried by *any* record, in strict WAL order.
            seedFpisFromRecord(d.rec);
        }
        switch (d.kind) {
            case Decoded.HEAP:
                if (d.rec == null) {
                    return batch;
                }
                long xid = topXidFor(d.xid);
                // Check whether the logical fast-path pre-decode is still valid.
                // Re-decode on consumer when:
                //   1. This xid has DDL pending (same-xid DDL/DML interleaving)
                //   2. Schema version changed (cross-xid DDL between decode and apply)
                //   3. Pre-decode was not possible (d.redos == null)
                RelationInfo current = d.relNumber > 0 ? catalog.lookup(d.relNumber) : null;
                String tableKey = current != null ? current.schema + "." + current.table : null;
                int currentSchemaVersion = tableKey != null ? schemaVersions.getOrDefault(tableKey, 0) : -1;
                boolean ddlPending = ddlPendingXids.contains(xid);
                boolean redoValid = walLevelLogical && d.redos != null && !ddlPending
                        && (d.schemaVersion == currentSchemaVersion || currentSchemaVersion == -1);

                if (redoValid) {
                    // Logical fast-path result is safe — just append.
                    if (!d.redos.isEmpty()) {
                        appendRedos(xid, d.redos);
                        pendingRedoCount += d.redos.size();
                        checkPendingPressure();
                    }
                } else {
                    // Re-decode on consumer with correct catalog
                    d.rel = resolveRelForConsumer(d.relNumber);
                    if (d.rel != null) {
                        List<NormalRedo> redos = decodeHeapOnConsumer(d.rec, d.rel);
                        if (!redos.isEmpty()) {
                            appendRedos(xid, redos);
                            pendingRedoCount += redos.size();
                            checkPendingPressure();
                        }
                    } else {
                        detectCatalogDdl(d.rec, xid);
                    }
                }
                invalidateForMaintenance(d.rec);
                break;
            case Decoded.ASSIGNMENT:
                registerSubxids(d.xid, d.subxids);
                break;
            case Decoded.XLOG:
                if (d.rec != null) {
                    logCheckpointIfAny(d.rec);
                }
                break;
            case Decoded.COMMIT:
                long[] commitSubxids = subxidsForTop(d.xid, d.subxids);
                Set<Long> committedXids = committedXids(d.xid, d.subxids);
                // Debug: log the subxids we parsed from this COMMIT
                if (isWalDebugEnabled() && commitSubxids.length > 0) {
                    tapLogger.info("[WAL-DEBUG] COMMIT xid={} has {} subxids: {}",
                            d.xid, commitSubxids.length, java.util.Arrays.toString(commitSubxids));
                }
                // Drain DDL redos first (pg_attribute changes) - these are processed
                // separately from normal DML and used to synthesize DDL events.
                List<NormalRedo> ddlChanges = drainDdlRedos(d.xid, commitSubxids);
                ddlChanges.removeIf(r -> !isCommittedRedo(r, committedXids));
                ddlChanges.sort(Comparator.comparingLong(PhysicalWalLogMiner::redoLsn));

                // Drain normal DML via streaming k-way merge
                try (DrainResult dr = drainTransaction(d.xid, commitSubxids)) {
                    // Always drain (frees the per-xid buffers and keeps the page cache
                    // in step), but suppress commits that landed before the emit
                    // position: their records only served to warm the cache and were
                    // already captured by the snapshot / a prior offset.
                    if (d.rec != null && d.rec.lsn < emitFromLsn) {
                        // Early exit for warm-up transactions, but must still clean up
                        // DDL tracking state to prevent memory leaks
                        clearDdlPending(d.xid, commitSubxids);
                        clearSubxidAssignments(d.xid, commitSubxids);
                        clearPendingColumnChanges(d.xid, commitSubxids);
                        break;
                    }

                    // Time-based filtering: drop transactions committed before the filter time
                    if (filterStartTimeMs != null && d.commitMillis < filterStartTimeMs) {
                        if (isWalDebugEnabled()) {
                            tapLogger.info("[WAL-DEBUG] FILTER-DROP transaction xid={} with commit time {} < filter time {}",
                                    d.xid, d.commitMillis, filterStartTimeMs);
                        }
                        clearDdlPending(d.xid, commitSubxids);
                        clearSubxidAssignments(d.xid, commitSubxids);
                        clearPendingColumnChanges(d.xid, commitSubxids);
                        break;
                    }

                    int emitted = 0;
                    int emittedDdl = 0;
                    int ddlIndex = 0;
                    int totalRedos = dr.count;
                    int skipped = 0;
                    while (dr.iterator.hasNext()) {
                        NormalRedo r = dr.iterator.next();
                        long dmlLsn = redoLsn(r);
                        while (ddlIndex < ddlChanges.size()
                                && redoLsn(ddlChanges.get(ddlIndex)) <= dmlLsn) {
                            batch = emitDdlAndWait(ddlChanges.get(ddlIndex++), d.commitMillis, batch, safeOffsetBeforeApply, d.xid);
                            emittedDdl++;
                        }
                        if (!isCommittedRedo(r, committedXids)) {
                            skipped++;
                            if (isWalDebugEnabled()) {
                                tapLogger.info("[WAL-DEBUG] SKIP rolled-back xid={} op={} {}.{} lsn={}",
                                        r.getSourceXid(), r.getOperation(), r.getNameSpace(), r.getTableName(),
                                        lsnStr(redoLsn(r)));
                            }
                            continue;
                        }
                        r.setTimestamp(d.commitMillis);
                        r.setCdcSequenceStr(d.offset);
                        TapEvent ev = toEvent(r);
                        if (ev != null) {
                            batch.add(ev);
                            emitted++;
                            trackNullImage(r);
                            if (isWalDebugEnabled()) {
                                tapLogger.info("[WAL-DEBUG] EMIT op={} {}.{} lsn={} before={} after={}",
                                        r.getOperation(), r.getNameSpace(), r.getTableName(),
                                        lsnStr(redoLsn(r)), r.getUndoRecord(), r.getRedoRecord());
                            }
                            // Batch-flush mid-COMMIT so multi-million-row
                            // transactions don't pile all TapEvents in memory.
                            //
                            // IMPORTANT — duplicate-on-crash-replay trade-off:
                            // These intermediate batches use safeOffsetBeforeApply
                            // (the offset of the previous COMMIT), NOT the current
                            // transaction's offset. This is intentional:
                            //
                            // 1. If we used the current offset, a crash mid-COMMIT
                            //    would save a position inside the transaction, and
                            //    on restart the PRE-commit portion of this xid's
                            //    WAL would be skipped → data LOSS.
                            //
                            // 2. With safeOffsetBeforeApply, a crash mid-COMMIT
                            //    rewinds to the previous transaction boundary. PG
                            //    re-decodes this entire xid → already-emitted
                            //    internal batches are produced again → downstream
                            //    MUST be idempotent (upsert or dedup semantics).
                            //
                            // The final batch (after the while loop) uses the
                            // current COMMIT offset via consumeLoop's normal
                            // lastCommitOffset, so a successful full drain
                            // advances the resume point past this xid.
                            if (batch.size() >= recordSize && dr.iterator.hasNext()) {
                                consumer.accept(batch, safeOffsetBeforeApply);
                                batch = new ArrayList<>();
                            }
                        }
                    }
                    while (ddlIndex < ddlChanges.size()) {
                        batch = emitDdlAndWait(ddlChanges.get(ddlIndex++), d.commitMillis, batch, safeOffsetBeforeApply, d.xid);
                        emittedDdl++;
                    }
                    if (isWalDebugEnabled()) {
                        tapLogger.info("[WAL-DEBUG] COMMIT drain xid={} redos={} emitted={} skipped={} ddl={} subxids={} offset={}",
                                d.xid, totalRedos, emitted, skipped, emittedDdl, commitSubxids.length, d.offset);
                    }
                    clearDdlPending(d.xid, commitSubxids);
                    clearSubxidAssignments(d.xid, commitSubxids);
                    clearPendingColumnChanges(d.xid, commitSubxids);
                }
                break;
            case Decoded.ABORT:
                long[] abortSubxids = subxidsForTop(d.xid, d.subxids);
                boolean subtransactionAbort = subxidToTopXid.containsKey(d.xid);
                if (subtransactionAbort) {
                    discardTransaction(d.xid, d.subxids);
                } else {
                    discardTransaction(d.xid, abortSubxids);
                }
                List<NormalRedo> abortedDdls = drainDdlRedos(d.xid, abortSubxids);
                // Revert in-memory RelationCatalog changes from aborted DDL
                if (!abortedDdls.isEmpty()) {
                    rebuildCatalogOverlaysFromBufferedDdl();
                    if (isWalDebugEnabled()) {
                        tapLogger.info("[WAL-DEBUG] ABORT xid={} with {} DDL changes; catalog invalidated",
                                d.xid, abortedDdls.size());
                    }
                }
                // Clear DDL tracking for aborted transactions. If this transaction
                // had activated the barrier, clear it unconditionally to prevent deadlock.
                synchronized (ddlBarrierLock) {
                    boolean wasTracked = clearDdlPendingLocked(d.xid, abortSubxids);
                    if (wasTracked && ddlBarrierActive) {
                        // This aborted transaction might have activated the barrier,
                        // clear it to allow reader to resume
                        ddlBarrierActive = false;
                        ddlBarrierLock.notifyAll();
                        tapLogger.info("Physical WAL miner DDL barrier cleared after ABORT xid={}", d.xid);
                    }
                }
                clearSubxidAssignments(d.xid, abortSubxids);
                clearPendingColumnChanges(d.xid, abortSubxids);
                break;
            default:
                break;
        }
        return batch;
    }

    private long topXidFor(long xid) {
        Long top = subxidToTopXid.get(xid);
        return top == null ? xid : top;
    }

    private long[] subxidsForTop(long topXid, long[] walSubxids) {
        return mergeSubxids(topXid, walSubxids, subxidToTopXid);
    }

    static Set<Long> committedXids(long topXid, long[] walSubxids) {
        Set<Long> committed = new HashSet<>();
        if (topXid != 0) {
            committed.add(topXid);
        }
        if (walSubxids != null) {
            for (long sub : walSubxids) {
                if (sub != 0) {
                    committed.add(sub);
                }
            }
        }
        return committed;
    }

    static boolean isCommittedRedo(NormalRedo redo, Set<Long> committedXids) {
        Long sourceXid = redo.getSourceXid();
        return sourceXid == null || committedXids.contains(sourceXid);
    }

    static long[] mergeSubxids(long topXid, long[] walSubxids, Map<Long, Long> assignments) {
        if ((walSubxids == null || walSubxids.length == 0) && (assignments == null || assignments.isEmpty())) {
            return EMPTY_SUBXACTS;
        }
        LinkedHashSet<Long> merged = new LinkedHashSet<>();
        if (walSubxids != null) {
            for (long sub : walSubxids) {
                if (sub != 0 && sub != topXid) {
                    merged.add(sub);
                }
            }
        }
        if (assignments != null && topXid != 0) {
            for (Map.Entry<Long, Long> e : assignments.entrySet()) {
                Long parent = e.getValue();
                Long sub = e.getKey();
                if (Objects.equals(parent, topXid) && sub != null && sub != 0 && sub != topXid) {
                    merged.add(sub);
                }
            }
        }
        if (merged.isEmpty()) {
            return EMPTY_SUBXACTS;
        }
        long[] out = new long[merged.size()];
        int i = 0;
        for (Long sub : merged) {
            out[i++] = sub;
        }
        return out;
    }

    private void registerSubxids(long topXid, long[] subxids) {
        if (topXid == 0 || subxids == null || subxids.length == 0) {
            return;
        }
        for (long sub : subxids) {
            if (sub != 0 && sub != topXid) {
                subxidToTopXid.put(sub, topXid);
            }
        }
        if (isWalDebugEnabled()) {
            tapLogger.info("[WAL-DEBUG] XACT assignment topXid={} subxids={}",
                    topXid, Arrays.toString(subxids));
        }
    }

    private void clearSubxidAssignments(long topXid, long[] subxids) {
        subxidToTopXid.remove(topXid);
        if (subxids != null && subxids.length > 0) {
            for (long sub : subxids) {
                subxidToTopXid.remove(sub);
            }
        }
        subxidToTopXid.entrySet().removeIf(e -> Objects.equals(e.getValue(), topXid));
    }

    private void clearPendingColumnChanges(long topXid, long[] subxids) {
        // Pending column changes are keyed by OID, not XID. At COMMIT/ABORT time
        // we don't know which OIDs this transaction affected without scanning all
        // entries. Since pending changes only accumulate for the edge case where
        // DDL precedes first DML (rare), we keep them until the next resolveRel
        // applies them. The worst case is a slow leak if DDLs keep happening
        // without DML — but that's an unusual CDC pattern.
        //
        // For the common path, pendingColumnChanges entries are empty because
        // catalog.applyPgAttributeChange returned true (cache hit).
    }

    private void rebuildCatalogOverlaysFromBufferedDdl() {
        catalog.invalidate();
        pendingColumnChanges.clear();
        List<NormalRedo> remaining = new ArrayList<>();
        for (List<NormalRedo> redos : ddlRedosByXid.values()) {
            remaining.addAll(redos);
        }
        remaining.sort(Comparator.comparingLong(PhysicalWalLogMiner::redoLsn));
        for (NormalRedo r : remaining) {
            bufferPendingColumnChange(r);
        }
    }

    private void bufferPendingColumnChange(NormalRedo r) {
        Long attrelid = readAttrelid(r);
        if (attrelid == null) {
            return;
        }
        MonitoredTable mt = monitoredOidToName.get(attrelid);
        if (mt == null) {
            return;
        }
        Integer attnum = readInt(r.getRedoRecord(), "attnum");
        if (attnum == null) {
            attnum = readInt(r.getUndoRecord(), "attnum");
        }
        String attname = readStr(r.getRedoRecord(), "attname");
        if (attname == null) {
            attname = readStr(r.getUndoRecord(), "attname");
        }
        Long atttypid = readLong(r.getRedoRecord(), "atttypid");
        if (atttypid == null) {
            atttypid = readLong(r.getUndoRecord(), "atttypid");
        }
        Integer attlen = readInt(r.getRedoRecord(), "attlen");
        if (attlen == null) {
            attlen = readInt(r.getUndoRecord(), "attlen");
        }
        String attalignStr = readStr(r.getRedoRecord(), "attalign");
        if (attalignStr == null) {
            attalignStr = readStr(r.getUndoRecord(), "attalign");
        }
        Boolean attisdropped = readBool(r.getRedoRecord(), "attisdropped");
        if (attisdropped == null) {
            attisdropped = readBool(r.getUndoRecord(), "attisdropped");
        }
        if (attnum == null || attname == null || atttypid == null || attlen == null) {
            return;
        }
        char attalign = (attalignStr != null && !attalignStr.isEmpty()) ? attalignStr.charAt(0) : 'c';
        String tableKey = mt.schema + "." + mt.table;
        pendingColumnChanges.computeIfAbsent(tableKey, k -> new ArrayList<>())
                .add(new RelationCatalog.PgAttributeChange(
                        r.getOperation(), attnum, attname, atttypid, attlen, attalign,
                        Boolean.TRUE.equals(attisdropped)));
    }

    /** Build a streaming, LSN-ordered iterator over the buffered changes for a
     * top-level xid together with all of its subtransaction xids. Spill files are
     * opened as ObjectInputStreams and merged via a k-way PriorityQueue so that
     * COMMIT-time heap is bounded to O(num_streams), not O(total_rows). */
    private DrainResult drainTransaction(long topXid, long[] subxids) {
        List<RedoStream> streams = new ArrayList<>();
        List<Path> spillFiles = new ArrayList<>();
        int count = 0;

        try {
            // Close spill writers BEFORE reading to avoid file locking issues
            closeSpillWriterForXid(topXid);
            if (subxids != null) {
                for (long sub : subxids) {
                    closeSpillWriterForXid(sub);
                }
            }

            count += collectStreams(topXid, streams, spillFiles);
            if (subxids != null) {
                for (long sub : subxids) {
                    count += collectStreams(sub, streams, spillFiles);
                }
            }

            pendingRedoCount -= count;
            if (pendingRedoCount < 0) {
                pendingRedoCount = 0;
            }

            Iterator<NormalRedo> merged = kwayMerge(streams);
            return new DrainResult(merged, count, spillFiles);
        } catch (RuntimeException e) {
            closeStreams(streams);
            deleteFiles(spillFiles);
            throw e;
        }
    }

    /* Remove and return the buffered pg_attribute changes under a top-level xid
     * (and any of its subtransactions). Mirrors drainTransaction so catalog DDL
     * buffered under a savepoint flushes on the top-level COMMIT. */
    private List<NormalRedo> drainDdlRedos(long topXid, long[] subxids) {
        List<NormalRedo> all = new ArrayList<>();
        List<NormalRedo> top = ddlRedosByXid.remove(topXid);
        if (top != null) {
            all.addAll(top);
        }
        if (subxids != null) {
            for (long sub : subxids) {
                List<NormalRedo> bucket = ddlRedosByXid.remove(sub);
                if (bucket != null) {
                    all.addAll(bucket);
                }
            }
        }
        return all;
    }

    private List<TapEvent> emitDdlAndWait(NormalRedo ddlRedo, long commitMillis,
                                          List<TapEvent> batch, String offset, long xid) {
        int before = batch.size();
        emitDdlEvents(Collections.singletonList(ddlRedo), commitMillis, batch);
        if (batch.size() == before) {
            return batch;
        }
        synchronized (ddlBarrierLock) {
            ddlBarrierActive = true;
            tapLogger.info("Physical WAL miner DDL barrier activated for xid={} lsn={} - reader thread will pause",
                    xid, lsnStr(redoLsn(ddlRedo)));
        }
        try {
            tapLogger.info("Physical WAL miner flushing DDL batch with {} events for xid={}, offset={}",
                    batch.size(), xid, offset);
            consumer.accept(batch, offset);
            tapLogger.info("Physical WAL miner waiting for downstream DDL processing (xid={}, lsn={})",
                    xid, lsnStr(redoLsn(ddlRedo)));
            TimeUnit.MILLISECONDS.sleep(500);
            return new ArrayList<>();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("DDL wait interrupted", e);
        } finally {
            synchronized (ddlBarrierLock) {
                ddlBarrierActive = false;
                ddlBarrierLock.notifyAll();
                tapLogger.info("Physical WAL miner DDL barrier cleared for xid={} lsn={} - reader thread resuming",
                        xid, lsnStr(redoLsn(ddlRedo)));
            }
        }
    }

    private void clearDdlPending(long topXid, long[] subxids) {
        synchronized (ddlBarrierLock) {
            clearDdlPendingLocked(topXid, subxids);
        }
    }

    private boolean clearDdlPendingLocked(long topXid, long[] subxids) {
        boolean removed = ddlPendingXids.remove(topXid);
        if (subxids != null) {
            for (long sub : subxids) {
                removed |= ddlPendingXids.remove(sub);
            }
        }
        return removed;
    }

    private void checkPendingPressure() {
        if (pendingRedoCount < PENDING_REDO_WARN_THRESHOLD) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastPendingWarnMs >= PENDING_WARN_INTERVAL_MS) {
            lastPendingWarnMs = now;
            int spilled = spillStates.size();
            tapLogger.warn("Physical WAL miner has buffered {} uncommitted changes across {} open transactions"
                            + (spilled > 0 ? " ({} transaction(s) spilled to disk)" : "")
                            + "; check for long-running transactions on the source to avoid excessive memory use",
                    pendingRedoCount, pendingByXid.size(), spilled);
        }
    }

    private void appendRedos(long xid, List<NormalRedo> redos) {
        SpillState ss = spillStates.get(xid);
        if (ss != null && ss.writer != null) {
            spillRedos(xid, ss, redos);
            return;
        }
        List<NormalRedo> bucket = pendingByXid.computeIfAbsent(xid, k -> new ArrayList<>());
        bucket.addAll(redos);
        if (bucket.size() >= getSpillThreshold()) {
            ss = spillStates.computeIfAbsent(xid, k -> new SpillState());
            spillRedos(xid, ss, bucket);
            bucket.clear();
        }
    }

    /* Once a transaction crosses the spill threshold, keep appending its later
     * NormalRedo objects directly to disk instead of repeatedly growing and
     * serialising a large ArrayList. Called on the consumer thread only. */
    private void spillRedos(long xid, SpillState ss, List<NormalRedo> redos) {
        if (redos.isEmpty()) {
            return;
        }
        if (ss.writer == null) {
            openSpillWriter(xid, ss);
        }
        try {
            for (NormalRedo r : redos) {
                ss.writer.writeObject(r);
                ss.spilledCount++;
                ss.objectsSinceReset++;
                if (ss.objectsSinceReset >= SPILL_STREAM_RESET_INTERVAL) {
                    ss.writer.reset();
                    ss.objectsSinceReset = 0;
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("Physical WAL miner failed to append " + redos.size()
                    + " NormalRedo objects for xid=" + xid + " to spill file " + ss.currentFile
                    + "; aborting miner so WAL can be replayed", e);
        }
    }

    private void openSpillWriter(long xid, SpillState ss) {
        Path file = spillDir.resolve("spill_" + xid + "_" + ss.files.size() + ".dat");
        OutputStream fos = null;
        try {
            fos = Files.newOutputStream(file);
            BufferedOutputStream bos = new BufferedOutputStream(fos, 256 * 1024);
            ss.writer = new ObjectOutputStream(bos);
            fos = null; // owned by ObjectOutputStream now
            ss.currentFile = file;
            ss.files.add(file);
            tapLogger.info("Physical WAL miner opened spill file for xid={} at {}", xid, file);
        } catch (IOException e) {
            if (fos != null) {
                try {
                    fos.close();
                } catch (IOException ignored) {
                }
            }
            throw new IllegalStateException("Physical WAL miner cannot open spill file " + file
                    + " for xid=" + xid + "; aborting miner so WAL can be replayed", e);
        }
    }

    private void closeSpillWriter(SpillState ss) {
        if (ss == null || ss.writer == null) {
            return;
        }
        try {
            ss.writer.close();
        } catch (IOException e) {
            throw new IllegalStateException("Physical WAL miner failed to close spill file "
                    + ss.currentFile + "; aborting miner so WAL can be replayed", e);
        } finally {
            ss.writer = null;
            ss.currentFile = null;
            ss.objectsSinceReset = 0;
        }
    }

    private void closeSpillWriterQuietly(SpillState ss) {
        if (ss == null || ss.writer == null) {
            return;
        }
        try {
            ss.writer.close();
        } catch (IOException ignored) {
        } finally {
            ss.writer = null;
            ss.currentFile = null;
            ss.objectsSinceReset = 0;
        }
    }

    /**
     * Close the spill writer for a specific xid if it exists. Called before
     * COMMIT/ABORT to ensure the file is properly flushed and closed before
     * reading begins, avoiding file locking issues on some platforms.
     */
    private void closeSpillWriterForXid(long xid) {
        SpillState ss = spillStates.get(xid);
        if (ss != null) {
            closeSpillWriter(ss);
        }
    }

    /* Per-xid spill state: ordered list of spill files written oldest-first, plus
     * a running count of objects that have been evicted to disk. */
    private static final class SpillState {
        final List<Path> files = new ArrayList<>();
        ObjectOutputStream writer;
        Path currentFile;
        int objectsSinceReset;
        int spilledCount;
    }

    /* Delete all remaining spill files and the spill directory. Called at miner
     * shutdown; any in-flight transaction's spilled rows are lost (the slot
     * rewinds to the last committed boundary on restart). */
    private void cleanupAllSpills() {
        for (SpillState ss : spillStates.values()) {
            closeSpillWriterQuietly(ss);
            for (Path file : ss.files) {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException e) {
                    tapLogger.warn("Physical WAL miner could not delete spill file {} during shutdown: {}",
                            file, e.getMessage());
                }
            }
        }
        spillStates.clear();
        if (spillDir != null) {
            try {
                // Walk depth-first so only empty dirs remain for deleteIfExists
                Files.walk(spillDir)
                        .sorted(Comparator.reverseOrder())
                        .forEach(p -> {
                            try {
                                Files.deleteIfExists(p);
                            } catch (IOException ignored) {
                            }
                        });
            } catch (IOException e) {
                tapLogger.warn("Physical WAL miner could not clean spill directory {}: {}",
                        spillDir, e.getMessage());
            }
        }
    }

    // ── Streaming spill merge for COMMIT ────────────────────────────────
    //
    // Instead of reading all spill files back into a single List at COMMIT time
    // (which would defeat the purpose of spilling for multi-million-row
    // transactions), the k-way merge below streams records directly from spill
    // files via ObjectInputStream, merging across xids with a PriorityQueue
    // ordered by source LSN. This bounds COMMIT-time heap to O(num_streams)
    // rather than O(total_rows).

    /**
     * A closeable, sorted stream of NormalRedo objects from one source (in-memory
     * list or on-disk spill file).
     */
    private interface RedoStream extends AutoCloseable, Iterator<NormalRedo> {
        /**
         * LSN of the next record, or {@code Long.MAX_VALUE} if exhausted.
         */
        long peekLsn();
    }

    private static class InMemoryRedoStream implements RedoStream {
        private final Iterator<NormalRedo> iter;
        private NormalRedo next;

        InMemoryRedoStream(List<NormalRedo> list) {
            this.iter = list.iterator();
            advance();
        }

        private void advance() {
            next = iter.hasNext() ? iter.next() : null;
        }

        @Override
        public boolean hasNext() {
            return next != null;
        }

        @Override
        public NormalRedo next() {
            NormalRedo r = next;
            advance();
            return r;
        }

        @Override
        public long peekLsn() {
            Long id = next != null ? next.getCdcSequenceId() : null;
            return id == null ? Long.MAX_VALUE : id;
        }

        @Override
        public void close() {
        }
    }

    private static class SpillFileRedoStream implements RedoStream {
        final Path file;
        private final ObjectInputStream ois;
        private NormalRedo next;

        SpillFileRedoStream(Path file) throws IOException {
            this.file = file;
            this.ois = new ObjectInputStream(
                    new BufferedInputStream(Files.newInputStream(file), 256 * 1024));
            advance();
        }

        private void advance() {
            try {
                Object obj = ois.readObject();
                next = obj instanceof NormalRedo ? (NormalRedo) obj : null;
            } catch (EOFException e) {
                next = null;
            } catch (Exception e) {
                next = null;
                throw new IllegalStateException("Physical WAL miner failed to read from spill file "
                        + file + "; aborting commit so WAL can be replayed", e);
            }
        }

        @Override
        public boolean hasNext() {
            return next != null;
        }

        @Override
        public NormalRedo next() {
            NormalRedo r = next;
            advance();
            return r;
        }

        @Override
        public long peekLsn() {
            Long id = next != null ? next.getCdcSequenceId() : null;
            return id == null ? Long.MAX_VALUE : id;
        }

        @Override
        public void close() {
            try {
                ois.close();
            } catch (IOException ignored) {
            }
        }
    }

    private static class SequentialRedoStream implements RedoStream {
        private final List<Path> files;
        private int fileIndex;
        private SpillFileRedoStream current;

        SequentialRedoStream(List<Path> files) {
            this.files = files;
            openNextNonEmpty();
        }

        private void openNextNonEmpty() {
            closeCurrent();
            current = null;
            while (fileIndex < files.size()) {
                Path file = files.get(fileIndex++);
                try {
                    current = new SpillFileRedoStream(file);
                    if (current.hasNext()) {
                        return;
                    }
                    closeCurrent();
                    current = null;
                } catch (IOException e) {
                    throw new IllegalStateException("Physical WAL miner cannot open spill file "
                            + file + "; aborting commit so WAL can be replayed", e);
                }
            }
        }

        private void closeCurrent() {
            if (current != null) {
                current.close();
            }
        }

        @Override
        public boolean hasNext() {
            return current != null && current.hasNext();
        }

        @Override
        public NormalRedo next() {
            NormalRedo r = current.next();
            if (!current.hasNext()) {
                openNextNonEmpty();
            }
            return r;
        }

        @Override
        public long peekLsn() {
            return current == null ? Long.MAX_VALUE : current.peekLsn();
        }

        @Override
        public void close() {
            closeCurrent();
        }
    }

    /**
     * Result of draining a transaction for COMMIT: a merged LSN-ordered iterator
     * plus metadata for count tracking and spill file cleanup.
     */
    private static final class DrainResult implements AutoCloseable {
        final Iterator<NormalRedo> iterator;
        final int count;
        private final List<Path> spillFiles;

        DrainResult(Iterator<NormalRedo> iterator, int count, List<Path> spillFiles) {
            this.iterator = iterator;
            this.count = count;
            this.spillFiles = spillFiles;
        }

        @Override
        public void close() {
            if (iterator instanceof AutoCloseable) {
                try {
                    ((AutoCloseable) iterator).close();
                } catch (Exception ignored) {
                }
            }
            deleteFiles(spillFiles);
        }
    }

    private static void closeStreams(List<RedoStream> streams) {
        for (RedoStream stream : streams) {
            try {
                stream.close();
            } catch (Exception ignored) {
            }
        }
    }

    private static void deleteFiles(List<Path> files) {
        for (Path file : files) {
            try {
                Files.deleteIfExists(file);
            } catch (IOException ignored) {
            }
        }
    }

    /**
     * Discard a transaction's buffered changes without reading them (ABORT path).
     * Removes from pendingByXid, deletes spill files, adjusts pendingRedoCount.
     */
    private void discardTransaction(long topXid, long[] subxids) {
        // Close spill writers first to ensure files are properly closed
        closeSpillWriterForXid(topXid);
        if (subxids != null) {
            for (long sub : subxids) {
                closeSpillWriterForXid(sub);
            }
        }

        int removed = discardBucket(topXid);
        if (subxids != null) {
            for (long sub : subxids) {
                removed += discardBucket(sub);
            }
        }
        pendingRedoCount -= removed;
        if (pendingRedoCount < 0) {
            pendingRedoCount = 0;
        }
    }

    private int discardBucket(long xid) {
        List<NormalRedo> inMem = pendingByXid.remove(xid);
        int memCount = inMem != null ? inMem.size() : 0;
        SpillState ss = spillStates.remove(xid);
        if (ss != null) {
            closeSpillWriterQuietly(ss);
            for (Path file : ss.files) {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException ignored) {
                }
            }
            return memCount + ss.spilledCount;
        }
        return memCount;
    }

    /**
     * K-way merge of sorted RedoStreams, producing LSN-ordered output.
     * The returned iterator implements {@link AutoCloseable} so that
     * {@link DrainResult#close()} can close every underlying stream
     * (and its {@link ObjectInputStream}) even when the merge wraps
     * multiple spill files.
     */
    private static Iterator<NormalRedo> kwayMerge(List<RedoStream> streams) {
        if (streams.isEmpty()) {
            return Collections.emptyIterator();
        }
        if (streams.size() == 1) {
            // RedoStream already extends AutoCloseable; the single-stream
            // case is detected by the instanceof check in DrainResult.close().
            return streams.get(0);
        }
        PriorityQueue<RedoStream> pq = new PriorityQueue<>(
                Comparator.comparingLong(RedoStream::peekLsn));
        for (RedoStream s : streams) {
            if (s.hasNext()) {
                pq.add(s);
            }
        }
        // Wrap in an AutoCloseable so DrainResult.close() can clean up
        // all underlying ObjectInputStreams.
        return new MergedRedoIterator(pq, streams);
    }

    /**
     * An {@link Iterator}&lt;{@link NormalRedo}&gt; that is also
     * {@link AutoCloseable} — closes every constituent {@link RedoStream}
     * when the merge is done or the transaction is discarded.
     */
    private static final class MergedRedoIterator implements Iterator<NormalRedo>, AutoCloseable {
        private final PriorityQueue<RedoStream> pq;
        private final List<RedoStream> streams;

        MergedRedoIterator(PriorityQueue<RedoStream> pq, List<RedoStream> streams) {
            this.pq = pq;
            this.streams = streams;
        }

        @Override
        public boolean hasNext() {
            return !pq.isEmpty();
        }

        @Override
        public NormalRedo next() {
            RedoStream s = pq.poll();
            NormalRedo r = s.next();
            if (s.hasNext()) {
                pq.add(s);
            }
            return r;
        }

        @Override
        public void close() {
            for (RedoStream s : streams) {
                try {
                    s.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    /**
     * Collect streams for one xid, removing it from pendingByXid and spillStates.
     * Spill files are represented as one lazy sequential stream, so each xid opens
     * at most one spill file at a time. Returns the total record count.
     */
    private int collectStreams(long xid, List<RedoStream> streams, List<Path> spillFiles) {
        List<NormalRedo> inMem = pendingByXid.remove(xid);
        int memCount = inMem != null ? inMem.size() : 0;
        SpillState ss = spillStates.remove(xid);
        int spilledCount = 0;

        if (ss != null) {
            spilledCount = ss.spilledCount;
            spillFiles.addAll(ss.files);
            // Writer is already closed by drainTransaction/discardTransaction before calling this
            if (!ss.files.isEmpty()) {
                streams.add(new SequentialRedoStream(ss.files));
            }
        }

        if (inMem != null && !inMem.isEmpty()) {
            streams.add(new InMemoryRedoStream(inMem));
        }

        return memCount + spilledCount;
    }

    /* Track UPDATE/DELETE emitted without a before-image — a page-state cache
     * miss under wal_level=replica. When the cache is bounded the page's
     * FPI-seeded overlay may have been evicted; when unbounded the page's
     * post-checkpoint FPI simply falls outside the read window (rows last written
     * before the warm-up anchor, typical of FIFO/queue tables). Warn periodically
     * with the applicable levers rather than per-record. */
    private void trackNullImage(NormalRedo r) {
        if (pageCache == null) {
            return;
        }
        String op = r.getOperation();
        boolean missing = ("UPDATE".equals(op) || "DELETE".equals(op)) && r.getUndoRecord() == null;
        if (!missing) {
            return;
        }
        nullImageCount++;
        long now = System.currentTimeMillis();
        if (now - lastNullImageWarnMs >= NULL_IMAGE_WARN_INTERVAL_MS) {
            lastNullImageWarnMs = now;
            if (getPageCacheCapacity() > 0) {
                tapLogger.warn("Physical WAL miner has emitted {} UPDATE/DELETE without a before-image due to "
                                + "page-state cache misses under wal_level=replica. This affects large/cold tables whose "
                                + "working set exceeds the page cache ({} pages) within a checkpoint cycle. Raise "
                                + "TAPDATA_WAL_getPageCacheCapacity(), or use "
                                + "wal_level=logical with REPLICA IDENTITY FULL for future changes.",
                        nullImageCount, getPageCacheCapacity());
            } else {
                tapLogger.warn("Physical WAL miner has emitted {} UPDATE/DELETE without a before-image under "
                                + "wal_level=replica. The page cache is unbounded, so these are pages whose "
                                + "post-checkpoint FPI falls outside the read window (rows last written before the warm-up "
                                + "anchor, e.g. deletes on FIFO/queue tables). For future changes, "
                                + "use wal_level=logical with REPLICA IDENTITY FULL.",
                        nullImageCount);
            }
        }
    }

    private static long redoLsn(NormalRedo r) {
        Long id = r.getCdcSequenceId();
        return id == null ? 0L : id;
    }

    /* Carrier for one decoded WAL record passed from pool threads to the consumer. */
    private static final class Decoded {
        static final int OTHER = 0;
        static final int HEAP = 1;
        static final int COMMIT = 2;
        static final int ABORT = 3;
        static final int XLOG = 4;
        static final int ASSIGNMENT = 5;
        int kind = OTHER;
        long xid;
        String offset;
        long nextLsn;          // LSN just past this record; basis for the emit gate
        long commitMillis;
        long[] subxids;
        XLogRecord rec;
        /* relfilenode from the WAL block reference — resolved to RelationInfo
         * on the consumer thread so DDL-updated catalog columns are visible. */
        long relNumber;
        /* Relation snapshot used by the logical fast path, or consumer-resolved
         * relation for the ordered fallback path. */
        RelationInfo rel;
        /** Logical fast-path redos from pool thread (null means consumer must decode). */
        List<NormalRedo> redos;
        /** Schema version at decodeUnit time; if mismatch detected at consumer, re-decode. */
        int schemaVersion;
    }

    static final class XactAssignment {
        static final XactAssignment EMPTY = new XactAssignment(0, EMPTY_SUBXACTS);
        final long topXid;
        final long[] subxids;

        XactAssignment(long topXid, long[] subxids) {
            this.topXid = topXid;
            this.subxids = subxids == null ? EMPTY_SUBXACTS : subxids;
        }
    }

    private TapEvent toEvent(NormalRedo r) {
        TapRecordEvent ev;
        Map<String, Object> after = r.getRedoRecord();
        Map<String, Object> before = r.getUndoRecord();
        if (("UPDATE".equals(r.getOperation()) && (after == null || after.isEmpty()))
                || ("DELETE".equals(r.getOperation()) && (before == null || before.isEmpty())
                    && (after == null || after.isEmpty()))) {
            throw new IllegalStateException("Missing WAL row for " + r.getOperation() + " on "
                    + r.getNameSpace() + "." + r.getTableName() + " at " + lsnStr(redoLsn(r))
                    + ". Do not skip this transaction. Retry from the last committed offset with retained WAL for page recovery."
                    + " If reconstruction is impossible, resnapshot from a consistent position."
                    + (walLevelLogical ? "" : " For future changes use wal_level=logical with REPLICA IDENTITY FULL."));
        }
        switch (NormalRedo.OperationEnum.valueOf(r.getOperation())) {
            case INSERT:
                ev = new TapInsertRecordEvent().init().after(r.getRedoRecord());
                break;
            case UPDATE:
                ev = new TapUpdateRecordEvent().init().after(r.getRedoRecord()).before(r.getUndoRecord());
                break;
            case DELETE:
                ev = new TapDeleteRecordEvent().init().before(before != null && !before.isEmpty() ? before : after);
                break;
            default:
                return null;
        }
        ev.setTableId(r.getTableName());
        ev.setReferenceTime(r.getTimestamp());
        if (withSchema) {
            ev.setNamespaces(Lists.newArrayList(r.getNameSpace(), r.getTableName()));
        }
        return ev;
    }

    private boolean allowed(RelationInfo rel) {
        if (withSchema) {
            return allowTables.contains(rel.schema + "." + rel.table);
        }
        return rel.schema.equals(postgresConfig.getSchema()) && allowTables.contains(rel.table);
    }

    private static String columnLayout(RelationInfo rel) {
        if (rel == null || rel.columns == null) {
            return "[]";
        }
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < rel.columns.size(); i++) {
            ColumnInfo c = rel.columns.get(i);
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(c.attnum).append(':').append(c.name);
            if (c.dropped) {
                sb.append("(dropped)");
            }
        }
        return sb.append(']').toString();
    }

    private void buildAllowSet() {
        if (withSchema) {
            if (schemaTableMap != null) {
                schemaTableMap.forEach((schema, tables) -> tables.forEach(t -> allowTables.add(schema + "." + t)));
            }
        } else if (tableList != null) {
            allowTables.addAll(tableList);
        }
    }

    /* Prepare the data needed to attribute pg_attribute catalog changes back to a
     * monitored table: (1) the pg_class OID of every monitored relation, (2) the
     * on-disk relfilenode of pg_catalog.pg_attribute (a mapped catalog whose
     * pg_class.relfilenode is 0, so pg_relation_filenode() is used), and (3) that
     * catalog's column layout for tuple deformation. Any failure degrades to "DDL
     * detection disabled" (logged) rather than aborting the miner.
     *
     * IMPORTANT: Uses a REPEATABLE READ transaction to get a consistent catalog snapshot
     * and avoids connection leaks by NOT calling getConnection() directly. */
    private void buildDdlWatch() {
        // buildDdlWatch is re-entered by the failover recovery loop; start from a
        // clean slate so dropped tables do not linger as monitored OIDs and stale
        // column snapshots cannot feed a wrong DDL diff on the new timeline.
        monitoredOidToName.clear();
        schemaSnapshots.clear();
        // All catalog queries use JdbcContext.query() which properly manages connection
        // pooling via try-with-resources. We execute them all in sequence; while not
        // in a single transaction, the DDL barrier mechanism prevents concurrent DDL
        // from corrupting the WAL stream by pausing decode when DDL is detected.
        try {
            postgresJdbcContext.query(
                    "SELECT c.oid, n.nspname, c.relname FROM pg_class c "
                            + "JOIN pg_namespace n ON c.relnamespace = n.oid "
                            + "WHERE c.relkind IN ('r','m','p')",
                    rs -> {
                        while (rs.next()) {
                            String schema = rs.getString("nspname");
                            String table = rs.getString("relname");
                            if (isMonitored(schema, table)) {
                                monitoredOidToName.put(rs.getLong("oid"), new MonitoredTable(schema, table));
                            }
                        }
                    });
        } catch (Throwable e) {
            tapLogger.warn("Physical WAL miner could not map monitored tables to OIDs; DDL detection on pg_attribute is disabled: {}", e.getMessage());
            return;
        }
        try {
            long[] node = {0L};
            postgresJdbcContext.queryWithNext(
                    "SELECT pg_relation_filenode('pg_catalog.pg_attribute'::regclass) AS f",
                    rs -> node[0] = rs.getLong("f"));
            pgAttributeRelNode = node[0];
            List<ColumnInfo> columns = new ArrayList<>();
            postgresJdbcContext.query(
                    "SELECT attname, attnum, atttypid, attlen, attalign, attisdropped FROM pg_attribute "
                            + "WHERE attrelid = 'pg_catalog.pg_attribute'::regclass AND attnum > 0 ORDER BY attnum",
                    rs -> {
                        while (rs.next()) {
                            String align = rs.getString("attalign");
                            columns.add(new ColumnInfo(
                                    rs.getString("attname"),
                                    rs.getInt("attnum"),
                                    rs.getLong("atttypid"),
                                    rs.getInt("attlen"),
                                    align == null || align.isEmpty() ? 'c' : align.charAt(0),
                                    rs.getBoolean("attisdropped")));
                        }
                    });
            pgAttributeRel = new RelationInfo("pg_catalog", "pg_attribute", columns, Collections.emptyList(), false);
        } catch (Throwable e) {
            tapLogger.warn("Physical WAL miner could not resolve pg_attribute layout; DDL detection is disabled: {}", e.getMessage());
            pgAttributeRel = null;
            return;
        }
        // Give the catalog its own page overlay so FPI-less pg_attribute UPDATEs
        // (DROP/RENAME/ALTER COLUMN) reconstruct their before/after tuple images
        // from an earlier FPI on the same page, mirroring the user-table cache.
        catalogPageCache = new PageStateCache(getPageCacheCapacity());
        catalogDecodeCtx = new HeapRmgrDecoder.Ctx(catalogPageCache, false,
                isWalDebugEnabled() ? tapLogger::info : null,
                this::fetchToastValue);
        // Baseline column layout for every monitored table; later pg_attribute
        // changes are diffed against this to derive the concrete field DDL.
        try {
            schemaSnapshots.putAll(loadSchemas(monitoredOidToName.keySet()));
        } catch (Throwable e) {
            tapLogger.warn("Physical WAL miner could not load initial column snapshots; the first DDL diff may be incomplete: {}", e.getMessage());
        }
        tapLogger.info("Physical WAL miner DDL watch enabled: pg_attribute relfilenode={}, monitoring {} table OID(s)",
                pgAttributeRelNode, monitoredOidToName.size());
    }

    private boolean isMonitored(String schema, String table) {
        if (withSchema) {
            return allowTables.contains(schema + "." + table);
        }
        return schema.equals(postgresConfig.getSchema()) && allowTables.contains(table);
    }

    /* Consumer-thread inspection of a heap record that did not resolve to a
     * monitored user table: when it targets pg_catalog.pg_attribute and its
     * attrelid is a monitored table's OID, the change is a catalog mutation that
     * accompanies a DDL (ADD/DROP/ALTER COLUMN, DROP TABLE) on the source. The
     * decoded pg_attribute tuple is buffered under the transaction's top-level
     * xid and turned into concrete field DDL on COMMIT (drainDdlRedos +
     * emitDdlEvents), so a DDL is emitted only once its transaction commits and
     * in stream order. The decode always runs (even during the cache-warming
     * prefix) so the catalog page overlay stays current; pre-emit commits drain
     * and discard the buffer at the commit gate. */
    private void detectCatalogDdl(XLogRecord rec, long xid) {
        if (pgAttributeRel == null || pgAttributeRelNode <= 0) {
            return;
        }
        XLogRecord.BlockRef b0 = rec.block(0);
        if (b0 == null || b0.relNumber != pgAttributeRelNode) {
            // A catalog heap record on some other table. Surface insert/multi-insert
            // misses only under WAL debug so a relfilenode mismatch (e.g. pg_attribute
            // rewritten) on an ADD COLUMN can be spotted without flooding the log.
            if (isWalDebugEnabled() && b0 != null
                    && (rec.heapOp() == XLOG_HEAP_INSERT || rec.heapOp() == XLOG_HEAP2_MULTI_INSERT)) {
                tapLogger.info("[WAL-DEBUG] catalog heap op=0x{} on relNode={} (pg_attribute relNode={}) lsn={}",
                        Integer.toHexString(rec.heapOp()), b0.relNumber, pgAttributeRelNode, lsnStr(rec.lsn));
            }
            return;
        }
        List<NormalRedo> redos;
        try {
            redos = HeapRmgrDecoder.decode(rec, pgAttributeRel, catalogDecodeCtx);
        } catch (RuntimeException ex) {
            tapLogger.warn("Physical WAL miner failed to decode a pg_attribute change at lsn={}: {}",
                    lsnStr(rec.lsn), ex.getMessage());
            return;
        }
        // pg_attribute is written only by DDL, so an always-on summary here is rare
        // and makes a missed ADD/DROP/ALTER COLUMN diagnosable from the log alone.
        tapLogger.info("Physical WAL miner pg_attribute change: rmid={} op=0x{} lsn={} decodedRows={}",
                rec.rmid, Integer.toHexString(rec.heapOp()), lsnStr(rec.lsn), redos.size());
        for (NormalRedo r : redos) {
            Long attrelid = readAttrelid(r);
            boolean monitored = attrelid != null && monitoredOidToName.containsKey(attrelid);
            Integer attnum = readInt(r.getRedoRecord(), "attnum");
            if (attnum == null) {
                attnum = readInt(r.getUndoRecord(), "attnum");
            }
            String attname = readStr(r.getRedoRecord(), "attname");
            if (attname == null) {
                attname = readStr(r.getUndoRecord(), "attname");
            }
            tapLogger.info("Physical WAL miner pg_attribute row: op={} attrelid={} attnum={} attname={} monitored={}",
                    r.getOperation(), attrelid, attnum, attname, monitored);
            if (monitored) {
                // DDL redos are stored ONLY in ddlRedosByXid, NOT in pendingByXid.
                // They should not be emitted as normal DML (pg_attribute changes are
                // internal to PostgreSQL). Instead, they are used to synthesize DDL events.
                ddlRedosByXid.computeIfAbsent(xid, k -> new ArrayList<>()).add(r);

                // Update the in-memory RelationCatalog so that subsequent DML in
                // this same transaction decodes with the correct column layout.
                // Without this, a DML after ADD COLUMN still uses the old column
                // count and produces wrong/missing column data.
                MonitoredTable mt = monitoredOidToName.get(attrelid);
                String op = r.getOperation();
                Long atttypid = readLong(r.getRedoRecord(), "atttypid");
                if (atttypid == null) atttypid = readLong(r.getUndoRecord(), "atttypid");
                Integer attlen = readInt(r.getRedoRecord(), "attlen");
                if (attlen == null) attlen = readInt(r.getUndoRecord(), "attlen");
                String attalignStr = readStr(r.getRedoRecord(), "attalign");
                if (attalignStr == null) attalignStr = readStr(r.getUndoRecord(), "attalign");
                char attalign = (attalignStr != null && !attalignStr.isEmpty()) ? attalignStr.charAt(0) : 'c';
                Boolean attisdropped = readBool(r.getRedoRecord(), "attisdropped");
                if (attisdropped == null) attisdropped = readBool(r.getUndoRecord(), "attisdropped");
                if (attisdropped == null) attisdropped = false;

                if (mt != null && atttypid != null && attlen != null && attnum != null && attnum > 0 && attname != null) {
                    boolean applied = catalog.applyPgAttributeChange(
                            mt.schema, mt.table, op, attnum, attname,
                            atttypid, attlen, attalign, attisdropped);
                    String tableKey = mt.schema + "." + mt.table;
                    if (applied) {
                        // Increment schema version so pool-thread pre-decodes
                        // with the old version are detected and re-decoded.
                        schemaVersions.merge(tableKey, 1, Integer::sum);
                        // Catalog cache was updated in-place — any stale pending
                        // entries for this table are now superseded.
                        pendingColumnChanges.remove(tableKey);
                    } else {
                        // RelationInfo not cached yet — buffer for when it is loaded.
                        // Keyed by schema.table (not attrelid/relfilenode) because
                        // DDL detection uses pg_attribute.attrelid (pg_class OID)
                        // while DML block refs carry relfilenode, and the two may
                        // differ after TRUNCATE/VACUUM FULL.
                        pendingColumnChanges
                                .computeIfAbsent(tableKey, k -> new ArrayList<>())
                                .add(new RelationCatalog.PgAttributeChange(
                                        op, attnum, attname, atttypid, attlen, attalign, attisdropped));
                    }
                    if (isWalDebugEnabled()) {
                        tapLogger.info("[WAL-DEBUG] catalog column update applied={} {}.{} op={} attnum={} attname={}",
                                applied, mt.schema, mt.table, op, attnum, attname);
                    }
                } else if (isWalDebugEnabled() && mt != null && attnum != null && attnum <= 0) {
                    tapLogger.info("[WAL-DEBUG] catalog column update ignored system column {}.{} op={} attnum={} attname={}",
                            mt.schema, mt.table, r.getOperation(), attnum, attname);
                }

                // Mark this transaction as containing DDL - when its COMMIT is seen,
                // reader thread will be blocked until downstream acknowledges schema update
                synchronized (ddlBarrierLock) {
                    ddlPendingXids.add(xid);
                    tapLogger.info("Physical WAL miner marked xid={} as DDL transaction", xid);
                }
            }
        }
    }

    /* attrelid is pg_attribute's first column (the owning relation's OID), decoded
     * by PgTypeDecoder as a Long. Prefer the after-image; fall back to the
     * before-image for deletes. */
    private static Long readAttrelid(NormalRedo r) {
        Long v = readLong(r.getRedoRecord(), "attrelid");
        return v != null ? v : readLong(r.getUndoRecord(), "attrelid");
    }

    /* Turn each buffered pg_attribute change of a committed transaction into a
     * concrete field DDL, in stream order. The operation drives the kind of DDL:
     * INSERT is an added column; UPDATE is a drop (attisdropped), rename, type or
     * nullability change inferred by diffing the tuple's before/after images
     * (with the snapshot as the before-image fallback); DELETE is the per-column
     * removal of a dropped table. The snapshot is advanced after each change so
     * sequential edits to the same column within the transaction classify. */
    private void emitDdlEvents(List<NormalRedo> changes, long commitMillis, List<TapEvent> batch) {
        changes.sort(Comparator.comparingLong(PhysicalWalLogMiner::redoLsn));
        for (NormalRedo r : changes) {
            Long oid = readAttrelid(r);
            if (oid == null) {
                continue;
            }
            MonitoredTable t = monitoredOidToName.get(oid);
            if (t == null) {
                continue;
            }
            Map<Integer, ColSnap> snap = schemaSnapshots.computeIfAbsent(oid, k -> new LinkedHashMap<>());
            String op = r.getOperation();
            if (NormalRedo.OperationEnum.INSERT.name().equals(op)) {
                emitInsert(r.getRedoRecord(), snap, t, commitMillis, batch);
            } else if (NormalRedo.OperationEnum.UPDATE.name().equals(op)) {
                emitUpdate(r.getUndoRecord(), r.getRedoRecord(), snap, t, commitMillis, batch);
            } else if (NormalRedo.OperationEnum.DELETE.name().equals(op)) {
                Integer attnum = readInt(r.getUndoRecord(), "attnum");
                if (attnum != null) {
                    snap.remove(attnum);   // DROP TABLE removes every pg_attribute row
                }
            }
        }
    }

    /* INSERT on pg_attribute == ADD COLUMN: read the new column's metadata
     * straight from the inserted tuple, emit TapNewFieldEvent and record it in
     * the snapshot. System columns (attnum <= 0) are skipped. */
    private void emitInsert(Map<String, Object> after, Map<Integer, ColSnap> snap,
                            MonitoredTable t, long commitMillis, List<TapEvent> batch) {
        Integer attnum = readInt(after, "attnum");
        if (attnum == null || attnum <= 0) {
            return;
        }
        String name = readStr(after, "attname");
        if (name == null) {
            return;
        }
        boolean dropped = Boolean.TRUE.equals(readBool(after, "attisdropped"));
        boolean notNull = Boolean.TRUE.equals(readBool(after, "attnotnull"));
        String type = resolveType(readLong(after, "atttypid"), readInt(after, "atttypmod"));
        if (!dropped) {
            TapTable table = withSchema ? tableMap.get(t.schema + "." + t.table) : tableMap.get(t.table);
            batch.add(stamp(new TapNewFieldEvent().field(new TapField(name, type).nullable(!notNull).pos(table.getMaxPos() + 1)), t, commitMillis));
            tapLogger.info("Physical WAL miner synthesized ADD COLUMN {} {} on {}.{} from a pg_attribute insert.",
                    name, type, t.schema, t.table);
        }
        snap.put(attnum, new ColSnap(name, type, notNull, dropped));
    }

    /* UPDATE on pg_attribute: classify the change by diffing the after-image
     * against the before-image (the WAL old tuple when present, otherwise the
     * snapshot). attisdropped flipping true is a DROP COLUMN; attname change is a
     * rename; atttypid/atttypmod or attnotnull change is an attribute change. An
     * absent after-image (unrecoverable replica delta) is logged and skipped. */
    private void emitUpdate(Map<String, Object> before, Map<String, Object> after,
                            Map<Integer, ColSnap> snap, MonitoredTable t, long commitMillis, List<TapEvent> batch) {
        Integer attnum = readInt(after, "attnum");
        if (attnum == null) {
            attnum = readInt(before, "attnum");
        }
        if (attnum == null || attnum <= 0) {
            return;
        }
        if (after == null || after.get("attname") == null) {
            tapLogger.warn("Physical WAL miner could not decode a pg_attribute update for {}.{} (attnum={}); "
                    + "the after-image is unavailable under wal_level=replica. Use "
                    + "wal_level=logical for reliable ALTER/DROP/RENAME COLUMN capture.", t.schema, t.table, attnum);
            return;
        }
        ColSnap old = snap.get(attnum);
        String afterName = readStr(after, "attname");
        String afterType = resolveType(readLong(after, "atttypid"), readInt(after, "atttypmod"));
        boolean afterNotNull = Boolean.TRUE.equals(readBool(after, "attnotnull"));
        boolean afterDropped = Boolean.TRUE.equals(readBool(after, "attisdropped"));
        // Before-image: prefer the WAL old tuple, fall back to the snapshot.
        String beforeName = before != null && before.get("attname") != null ? readStr(before, "attname")
                : (old != null ? old.name : null);
        String beforeType = before != null && before.get("atttypid") != null
                ? resolveType(readLong(before, "atttypid"), readInt(before, "atttypmod"))
                : (old != null ? old.dataType : null);
        Boolean beforeNotNull = before != null && before.get("attnotnull") != null ? readBool(before, "attnotnull")
                : (old != null ? old.notNull : null);
        boolean beforeDropped = before != null && before.get("attisdropped") != null
                ? Boolean.TRUE.equals(readBool(before, "attisdropped"))
                : (old != null && old.dropped);

        if (afterDropped && !beforeDropped) {
            String fname = beforeName != null ? beforeName : afterName;
            batch.add(stamp(new TapDropFieldEvent().fieldName(fname), t, commitMillis));
            tapLogger.info("Physical WAL miner synthesized DROP COLUMN {} on {}.{} from a pg_attribute update.",
                    fname, t.schema, t.table);
        } else if (!afterDropped) {
            if (beforeName != null && !beforeName.equals(afterName)) {
                batch.add(stamp(new TapAlterFieldNameEvent().nameChange(ValueChange.create(beforeName, afterName)), t, commitMillis));
                tapLogger.info("Physical WAL miner synthesized RENAME COLUMN {} -> {} on {}.{} from a pg_attribute update.",
                        beforeName, afterName, t.schema, t.table);
            }
            boolean typeChanged = afterType != null && beforeType != null && !beforeType.equals(afterType);
            boolean nullChanged = beforeNotNull != null && beforeNotNull != afterNotNull;
            if (typeChanged || nullChanged) {
                TapAlterFieldAttributesEvent ev = new TapAlterFieldAttributesEvent().fieldName(afterName);
                if (typeChanged) {
                    ev.dataType(ValueChange.create(beforeType, afterType));
                }
                if (nullChanged) {
                    ev.nullable(ValueChange.create(!beforeNotNull, !afterNotNull));
                }
                batch.add(stamp(ev, t, commitMillis));
                tapLogger.info("Physical WAL miner synthesized ALTER COLUMN {} on {}.{} (typeChanged={}, nullChanged={}) from a pg_attribute update.",
                        afterName, t.schema, t.table, typeChanged, nullChanged);
            }
        }
        snap.put(attnum, new ColSnap(afterName, afterType != null ? afterType : beforeType, afterNotNull, afterDropped));
    }

    /* Resolve atttypid + atttypmod to the SQL type name format_type reports
     * (e.g. "character varying(50)"), caching each (typid, typmod) so the lookup
     * runs once. Returns null when the type cannot be resolved. */
    private String resolveType(Long typid, Integer typmod) {
        if (typid == null) {
            return null;
        }
        int mod = typmod == null ? -1 : typmod;
        String key = typid + ":" + mod;
        String cached = typeNameCache.get(key);
        if (cached != null) {
            return cached;
        }
        String[] out = {null};
        try {
            postgresJdbcContext.queryWithNext(
                    "SELECT format_type(" + typid + ", " + mod + ") AS t",
                    rs -> out[0] = rs.getString("t"));
        } catch (Throwable e) {
            return null;
        }
        if (out[0] != null) {
            typeNameCache.put(key, out[0]);
        }
        return out[0];
    }

    private static Integer readInt(Map<String, Object> m, String key) {
        Object v = m == null ? null : m.get(key);
        if (v instanceof Number) {
            return ((Number) v).intValue();
        }
        if (v == null) {
            return null;
        }
        try {
            return Integer.parseInt(v.toString());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Long readLong(Map<String, Object> m, String key) {
        Object v = m == null ? null : m.get(key);
        if (v instanceof Number) {
            return ((Number) v).longValue();
        }
        if (v == null) {
            return null;
        }
        try {
            return Long.parseLong(v.toString());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Boolean readBool(Map<String, Object> m, String key) {
        Object v = m == null ? null : m.get(key);
        if (v instanceof Boolean) {
            return (Boolean) v;
        }
        if (v instanceof Number) {
            return ((Number) v).intValue() != 0;
        }
        if (v == null) {
            return null;
        }
        return Boolean.parseBoolean(v.toString());
    }

    private static String readStr(Map<String, Object> m, String key) {
        Object v = m == null ? null : m.get(key);
        return v == null ? null : v.toString();
    }

    /* Stamp a freshly built field DDL event with the target table identity and the
     * source commit time, mirroring how toEvent() tags DML so DDL and DML for the
     * same table line up downstream. */
    private <T extends TapBaseEvent> T stamp(T ev, MonitoredTable t, long commitMillis) {
        ev.setTableId(t.table);
        ev.setTime(System.currentTimeMillis());
        ev.setReferenceTime(commitMillis);
        if (withSchema) {
            ev.setNamespaces(Lists.newArrayList(t.schema, t.table));
        }
        return ev;
    }

    /* Load the live column layout (attnum -> ColSnap, in physical order, including
     * dropped tombstones) for a set of relation OIDs in a single pg_attribute
     * query. format_type renders the SQL type with its modifier so type changes
     * diff on the same string the catalog reports. */
    private Map<Long, Map<Integer, ColSnap>> loadSchemas(Collection<Long> oids) throws java.sql.SQLException {
        Map<Long, Map<Integer, ColSnap>> result = new HashMap<>();
        if (oids == null || oids.isEmpty()) {
            return result;
        }
        StringBuilder in = new StringBuilder();
        for (Long oid : oids) {
            if (in.length() > 0) {
                in.append(',');
            }
            in.append(oid);
        }
        postgresJdbcContext.query(
                "SELECT attrelid, attnum, attname, attnotnull, attisdropped, "
                        + "format_type(atttypid, atttypmod) AS data_type FROM pg_attribute "
                        + "WHERE attnum > 0 AND attrelid IN (" + in + ") ORDER BY attrelid, attnum",
                rs -> {
                    while (rs.next()) {
                        long oid = rs.getLong("attrelid");
                        result.computeIfAbsent(oid, k -> new LinkedHashMap<>())
                                .put(rs.getInt("attnum"), new ColSnap(
                                        rs.getString("attname"),
                                        rs.getString("data_type"),
                                        rs.getBoolean("attnotnull"),
                                        rs.getBoolean("attisdropped")));
                    }
                });
        return result;
    }

    /* Schema/table name a monitored OID resolves to, used to tag synthesized DDL. */
    private static final class MonitoredTable {
        final String schema;
        final String table;

        MonitoredTable(String schema, String table) {
            this.schema = schema;
            this.table = table;
        }

        @Override
        public String toString() {
            return schema + "." + table;
        }
    }

    /* Minimal column attributes needed to diff two layouts into field DDL: the
     * name, the format_type-rendered SQL type, the NOT NULL flag, and whether the
     * column is a dropped tombstone (attisdropped). */
    private static final class ColSnap {
        final String name;
        final String dataType;
        final boolean notNull;
        final boolean dropped;

        ColSnap(String name, String dataType, boolean notNull, boolean dropped) {
            this.name = name;
            this.dataType = dataType;
            this.notNull = notNull;
            this.dropped = dropped;
        }
    }

    private static final class TimelineSource {
        final String host;
        final int port;
        final PostgresConfig config;

        private TimelineSource(PostgresConfig config) {
            this.config = config;
            this.host = config.getHost();
            this.port = config.getPort();
        }

        String id() {
            return host + ":" + port;
        }
    }

    private static final class TimelineSourceState {
        final TimelineSource source;
        final String host;
        final int port;
        boolean inRecovery;
        int timeline;
        long readableLsn;

        private TimelineSourceState(TimelineSource source) {
            this.source = source;
            this.host = source.host;
            this.port = source.port;
        }

        String id() {
            return source.id();
        }
    }

    private static final class TimelineHistoryEntry {
        final int timeline;
        final long switchPoint;

        private TimelineHistoryEntry(int timeline, long switchPoint) {
            this.timeline = timeline;
            this.switchPoint = switchPoint;
        }
    }

    private Properties replicationProps() {
        return replicationProps(postgresConfig);
    }

    private Properties replicationProps(PostgresConfig config) {
        Properties props = new Properties();
        PGProperty.USER.set(props, config.getUser());
        PGProperty.PASSWORD.set(props, config.getPassword());
        PGProperty.REPLICATION.set(props, "database");
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(props, "9.4");
        PGProperty.PREFER_QUERY_MODE.set(props, "simple");
        return props;
    }

    private Properties normalProps(PostgresConfig config) {
        Properties props = new Properties();
        PGProperty.USER.set(props, config.getUser());
        PGProperty.PASSWORD.set(props, config.getPassword());
        PGProperty.PREFER_QUERY_MODE.set(props, "simple");
        return props;
    }

    private List<TimelineSource> timelineSources() {
        LinkedHashMap<String, TimelineSource> sources = new LinkedHashMap<>();
        addTimelineSource(sources, postgresConfig.getHost(), postgresConfig.getPort());
        if ("master-slave".equals(postgresConfig.getDeploymentMode()) && EmptyKit.isNotEmpty(postgresConfig.getMasterSlaveAddress())) {
            for (LinkedHashMap<String, Integer> hostPort : postgresConfig.getMasterSlaveAddress()) {
                if (hostPort == null) {
                    continue;
                }
                Object host = hostPort.get("host");
                Object port = hostPort.get("port");
                if (host == null || port == null) {
                    continue;
                }
                addTimelineSource(sources, String.valueOf(host), port instanceof Number ? ((Number) port).intValue() : Integer.parseInt(String.valueOf(port)));
            }
        }
        return new ArrayList<>(sources.values());
    }

    private void addTimelineSource(Map<String, TimelineSource> sources, String host, int port) {
        if (EmptyKit.isBlank(host) || port <= 0) {
            return;
        }
        try {
            PostgresConfig config = (PostgresConfig) postgresConfig.copy();
            config.setHost(host);
            config.setPort(port);
            sources.putIfAbsent(host + ":" + port, new TimelineSource(config));
        } catch (Exception e) {
            tapLogger.warn("Physical WAL miner cannot clone PostgreSQL config for candidate source {}:{}: {}",
                    host, port, e.getMessage());
        }
    }

    private String queryCurrentLsn() {
        String[] lsn = {"0/0"};
        // recovery-aware: a standby cannot run pg_current_wal_flush_lsn(), use the last replayed lsn there.
        // Use flush (not insert) position — same reason as timestampToStreamOffset:
        // pg_current_wal_lsn() is the insert pointer and can be ahead of the flush pointer by
        // up to one WAL page, causing physical START_REPLICATION to fail with "requested starting
        // point is ahead of the WAL flush position".
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.queryWithNext(
                CURRENT_WAL_FLUSH_LSN_SQL,
                rs -> lsn[0] = rs.getString(1)));
        return lsn[0];
    }

    /* Open a dedicated connection to the given configured node and run a single
     * scalar query, feeding the first result row to the consumer. SQL
     * exceptions propagate to the caller, which decides how to handle a failed
     * probe (wrap in ErrorKit.ignoreAnyError for best-effort probes). This is
     * the shared plumbing for every per-node probe below. */
    private void queryOnSource(TimelineSource source, String sql, ResultSetConsumer consumer) throws SQLException {
        try (Connection conn = DriverManager.getConnection(
                source.config.getDatabaseUrl(), normalProps(source.config));
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                consumer.accept(rs);
            }
        }
    }

    /* Current readable LSN on the given configured node — the highest position
     * from which a fresh physical stream could start there. Recovery-aware: a
     * standby reports its replayed position (pg_current_wal_flush_lsn() is
     * unavailable on a hot standby). Returns 0 when the node is unreachable. */
    private long queryCurrentReadableLsnOn(TimelineSource source) {
        if (source == null) {
            return 0L;
        }
        String[] lsn = {"0/0"};
        ErrorKit.ignoreAnyError(() -> queryOnSource(source, CURRENT_WAL_FLUSH_LSN_SQL,
                rs -> lsn[0] = rs.getString(1)));
        return parseOffsetLsn(lsn[0]);
    }

    /* Last-resort recovery when the persisted offset cannot be read anywhere:
     * the WAL segment holding it (and everything up to the emit position) has
     * already been recycled — typically after a failover where the physical
     * slot does not move to the new primary and wal_keep_size is too small to
     * cover the offset flush window plus the retry delay. The affected changes
     * are physically gone, so the only convergent options are failing the task
     * or resuming from the node's current readable position. Resume (and
     * advance the emit position / persisted offset to it) with a loud warning
     * about the gap. Returns the new page-aligned start, or 0 when there is
     * nothing to resume to (node unreachable or no newer readable position). */
    private long tryResumeFromRecycledOffset(TimelineSource source) {
        if (!isUnsafeTimelineResumeEnabled()) {
            return 0L;
        }
        long readable = queryCurrentReadableLsnOn(source);
        long savedEmit = emitFromLsn;
        long resume = computeRecycledResume(readable, savedEmit);
        if (resume <= 0) {
            return 0L;
        }
        long newEmit = Math.max(readable, savedEmit);
        recoveryState.markUnsafe();
        emitFromLsn = newEmit;
        lastPersistedStreamOffset = formatOffsetWithTimeline(newEmit, timelineForLsn(newEmit));
        tapLogger.warn("Physical WAL miner persisted offset {} is no longer readable on {}:{} — the WAL "
                        + "segment has been recycled. Resuming from the current readable position {}. Any "
                        + "changes between the persisted offset and that position that were not already "
                        + "delivered to the target are LOST. To avoid this, keep the WAL (wal_keep_size / "
                        + "max_slot_wal_keep_size) large enough to cover the offset flush window and the "
                        + "failover retry delay.",
                lsnStr(savedEmit), source.host, source.port, lsnStr(newEmit));
        return resume;
    }

    /* Current timeline ID, probed from the node the live WAL stream is
     * actually connected to (activeTimelineSource) — the base JDBC context may
     * point at a different node (e.g. the primary) than the standby the stream
     * fell through to. Falls back to the base context when no source is
     * recorded. Returns 0 when both probes fail. */
    private int queryActiveTimeline() {
        TimelineSource source = activeTimelineSource;
        if (source != null) {
            int tli = queryCurrentTimelineOn(source);
            if (tli > 0) {
                return tli;
            }
            tapLogger.warn("Physical WAL miner timeline probe of the active stream node {}:{} failed, "
                            + "falling back to the base JDBC context.",
                    source.host, source.port);
        }
        return queryCurrentTimeline();
    }

    /* Highest timeline currently observed across every configured node. After a
     * failover the new primary (and any standby that has caught up) reports the
     * post-failover timeline, while a standby stranded behind the stopped old
     * primary still reports the pre-failover one — the maximum is therefore the
     * authoritative "what the cluster runs on now" answer. It is also immune to
     * which node the WAL stream happens to be connected to: activeTimelineSource
     * can point at a stale standby after a failed ancestor catch-up, and probing
     * only it previously drove currentTimeline backwards, which made stall
     * detection re-fire forever (rapid stall-recovery loop -> task error).
     * Returns 0 when every node is unreachable. */
    /* After an ancestor catch-up completes, the stream must continue on a node
     * that actually runs the current timeline. The node the catch-up ran on may
     * itself be a stranded standby (old timeline, upstream primary stopped —
     * native PG does not rejoin standbys automatically), whose WAL will never
     * advance. Probe the configured nodes, put the current-timeline ones first
     * and prefer the node whose readable LSN is furthest ahead; unreachable or
     * off-timeline nodes stay in the second group so the open loop still falls
     * back to them if nothing on the current timeline can open a stream. */
    private List<TimelineSource> recoverySources(List<TimelineSource> sources, Supplier<Boolean> isAlive) throws InterruptedException {
        for (int attempt = 0; attempt < 3 && isAlive.get(); attempt++) {
            List<TimelineSource> ordered = new ArrayList<>(prioritizeCurrentTimelineSources(sources));
            for (TimelineSource source : ordered) {
                TimelineSourceState state = probeTimelineSource(source);
                if (state != null && state.timeline > currentTimeline) {
                    throw new TapPdkRetryableEx("postgres", new IllegalStateException(
                            "Timeline advanced during recovery source selection; retry from the saved offset"));
                }
                if (state != null && !state.inRecovery && state.timeline == currentTimeline) {
                    ordered.remove(source);
                    ordered.add(0, source);
                    return ordered;
                }
            }
            if (attempt < 2) {
                TimeUnit.SECONDS.sleep(1);
            }
        }
        return prioritizeCurrentTimelineSources(sources);
    }

    private List<TimelineSource> prioritizeCurrentTimelineSources(List<TimelineSource> sources) {
        if (currentTimeline <= 0 || sources.size() <= 1) {
            return sources;
        }
        List<TimelineSourceState> onCurrent = new ArrayList<>();
        List<TimelineSource> others = new ArrayList<>();
        for (TimelineSource source : sources) {
            TimelineSourceState state = probeTimelineSource(source);
            if (state != null && state.timeline == currentTimeline) {
                onCurrent.add(state);
            } else {
                others.add(source);
            }
        }
        if (onCurrent.isEmpty()) {
            return sources; // no reachable node reports the current timeline — keep original order
        }
        onCurrent.sort(Comparator.comparing((TimelineSourceState state) -> state.inRecovery)
                .thenComparing(Comparator.comparingLong((TimelineSourceState state) -> state.readableLsn).reversed()));
        List<TimelineSource> prioritized = new ArrayList<>(sources.size());
        for (TimelineSourceState state : onCurrent) {
            prioritized.add(state.source);
        }
        prioritized.addAll(others);
        return prioritized;
    }

    private int queryMaxTimelineAcrossSources() {
        if (postgresConfig == null) {
            return 0;
        }
        List<TimelineSource> sources = timelineSources();
        if (EmptyKit.isEmpty(sources)) {
            return 0;
        }
        int maxTli = 0;
        for (TimelineSource source : sources) {
            int tli = queryCurrentTimelineOn(source);
            if (tli > maxTli) {
                maxTli = tli;
            }
        }
        return maxTli;
    }

    /* Current timeline ID, probed from the given configured node. Same probes
     * as queryCurrentTimeline() but over a dedicated connection to the node
     * (used when the live WAL stream runs on a different node than the base
     * JDBC context). Returns 0 when both probes fail. */
    private int queryCurrentTimelineOn(TimelineSource source) {
        if (source == null) {
            return 0;
        }
        int[] tli = {0};
        // On standbys, pg_walfile_name() and pg_control_checkpoint() can be
        // blocked during recovery. The receiver view carries the timeline
        // currently streamed from the upstream primary.
        ErrorKit.ignoreAnyError(() -> queryOnSource(source, TIMELINE_FROM_WAL_RECEIVER_SQL,
                rs -> tli[0] = rs.getInt(1)));
        if (tli[0] > 0) {
            return tli[0];
        }
        // Use the WAL file name first — after promote (e.g. EFM switchover),
        // pg_control_checkpoint() may still reflect the OLD timeline until the
        // first checkpoint completes. The WAL file name always carries the
        // actual running timeline ID, making it the reliable primary source.
        ErrorKit.ignoreAnyError(() -> queryOnSource(source, TIMELINE_FROM_WAL_FILE_SQL,
                rs -> tli[0] = parseTimelineFromWalFileName(rs.getString(1))));
        if (tli[0] > 0) {
            return tli[0];
        }
        // Fallback: pg_control_checkpoint() — usable only after the first
        // checkpoint on the current timeline catches up the control file.
        ErrorKit.ignoreAnyError(() -> queryOnSource(source, TIMELINE_FROM_CONTROL_SQL,
                rs -> tli[0] = rs.getInt(1)));
        return tli[0];
    }

    private TimelineSourceState probeTimelineSource(TimelineSource source) {
        if (source == null) {
            return null;
        }
        try {
            TimelineSourceState state = new TimelineSourceState(source);
            queryOnSource(source, "SELECT pg_is_in_recovery()", rs -> state.inRecovery = rs.getBoolean(1));
            state.timeline = queryCurrentTimelineOn(source);
            state.readableLsn = queryCurrentReadableLsnOn(source);
            return state;
        } catch (Exception e) {
            tapLogger.warn("Physical WAL miner failed to probe timeline health for {}:{}: {}",
                    source.host, source.port, e.getMessage());
            return null;
        }
    }

    /* Current timeline ID, probed from the running WAL file name first (which
     * always reflects the actual timeline even before the first checkpoint after
     * promote), falling back to pg_control_checkpoint(). Returns 0 when both
     * probes fail. */
    private int queryCurrentTimeline() {
        int[] tli = {0};
        // On standbys, pg_walfile_name() and pg_control_checkpoint() can be
        // blocked during recovery. The receiver view carries the timeline
        // currently streamed from the upstream primary.
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.queryWithNext(TIMELINE_FROM_WAL_RECEIVER_SQL,
                rs -> tli[0] = rs.getInt(1)));
        if (tli[0] > 0) {
            return tli[0];
        }
        // Use the WAL file name first — after promote (e.g. EFM switchover),
        // pg_control_checkpoint() may still reflect the OLD timeline until the
        // first checkpoint completes. The WAL file name always carries the
        // actual running timeline ID, making it the reliable primary source.
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.queryWithNext(TIMELINE_FROM_WAL_FILE_SQL,
                rs -> tli[0] = parseTimelineFromWalFileName(rs.getString(1))));
        if (tli[0] > 0) {
            return tli[0];
        }
        // Fallback: pg_control_checkpoint() — usable only after the first
        // checkpoint on the current timeline catches up the control file.
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.queryWithNext(TIMELINE_FROM_CONTROL_SQL,
                rs -> tli[0] = rs.getInt(1)));
        return tli[0];
    }

    /* Parse the timeline ID out of a WAL file name (the first 8 hex chars of
     * the file name), or 0 when the value is blank. */
    private static int parseTimelineFromWalFileName(String hex) {
        return EmptyKit.isNotBlank(hex) ? Integer.parseUnsignedInt(hex, 16) : 0;
    }

    /* Read the PG timeline history file for the current timeline. Prefer the
     * node that owns the active WAL stream, then the configured candidates,
     * then the base JDBC context. In EFM/automatic failover topologies the base
     * context can lag behind VIP movement or still point at the old primary. */
    private String queryTimelineHistoryContent(int currentTimeline) {
        String historyFile = String.format("pg_wal/%08X.history", currentTimeline);
        timelineHistoryReadError = null;
        for (TimelineSource source : timelineHistorySources()) {
            String content = queryTimelineHistoryContentOn(source, historyFile);
            if (content != null) {
                return content;
            }
        }
        WalArchive archive = postgresConfig == null ? null : WalArchive.from(postgresConfig.getWalArchiveDir(),
                postgresConfig.getWalArchiveRestoreCommand(), DEFAULT_WAL_SEGMENT_SIZE);
        if (archive != null) {
            try {
                Path history = archive.obtainHistory(currentTimeline);
                if (history != null) {
                    return new String(Files.readAllBytes(history), java.nio.charset.StandardCharsets.UTF_8);
                }
            } catch (Exception e) {
                timelineHistoryReadError = "archive: " + e.getMessage();
                tapLogger.warn("Physical WAL miner cannot read timeline history {} from WAL archive: {}",
                        historyFile, e.getMessage());
            }
        }
        String content = queryTimelineHistoryContentOnBase(historyFile);
        if (content != null) {
            return content;
        }
        return null;
    }

    private List<TimelineSource> timelineHistorySources() {
        LinkedHashMap<String, TimelineSource> sources = new LinkedHashMap<>();
        TimelineSource active = activeTimelineSource;
        if (active != null) {
            sources.put(active.id(), active);
        }
        if (postgresConfig != null) {
            for (TimelineSource source : timelineSources()) {
                sources.putIfAbsent(source.id(), source);
            }
        }
        return new ArrayList<>(sources.values());
    }

    private String queryTimelineHistoryContentOn(TimelineSource source, String historyFile) {
        if (source == null) {
            return null;
        }
        String[] content = {null};
        try {
            queryOnSource(source, "SELECT pg_read_file('" + historyFile + "')",
                    rs -> content[0] = rs.getString(1));
        } catch (Exception t) {
            timelineHistoryReadError = source.id() + ": " + t.getMessage();
            tapLogger.warn("Physical WAL miner cannot read timeline history {} from {}: {}",
                    historyFile, source.id(), t.getMessage());
        }
        return content[0];
    }

    private String queryTimelineHistoryContentOnBase(String historyFile) {
        String[] content = {null};
        try {
            postgresJdbcContext.queryWithNext(
                    "SELECT pg_read_file('" + historyFile + "')",
                    rs -> content[0] = rs.getString(1));
        } catch (Exception t) {
            timelineHistoryReadError = "base: " + t.getMessage();
        }
        return content[0];
    }

    private long queryUnsafeTimelineResumeLsn(long failedStartLsn) {
        if (!isUnsafeTimelineResumeEnabled()) {
            return 0L;
        }
        String content = queryTimelineHistoryContent(currentTimeline);
        if (content == null) {
            String historyFile = String.format("pg_wal/%08X.history", currentTimeline);
            tapLogger.warn("Physical WAL miner unsafe timeline resume is enabled, but {} cannot be read: {}",
                    historyFile, timelineHistoryReadError);
            return 0L;
        }
        long currentTimelineStart = parseLastTimelineSwitchPoint(content);
        if (currentTimelineStart <= failedStartLsn) {
            return 0L;
        }
        return currentTimelineStart;
    }

    private int timelineForLsn(long lsn) {
        if (!timelineChanged || currentTimeline <= 0 || EmptyKit.isEmpty(timelineHistoryChain)) {
            return currentTimeline;
        }
        int timeline = savedTimeline > 0 ? savedTimeline : currentTimeline;
        for (int i = 0; i < timelineHistoryChain.size(); i++) {
            TimelineHistoryEntry entry = timelineHistoryChain.get(i);
            if (lsn < entry.switchPoint) {
                break;
            }
            if (i + 1 < timelineHistoryChain.size()) {
                timeline = timelineHistoryChain.get(i + 1).timeline;
            } else {
                timeline = currentTimeline;
            }
        }
        return timeline > 0 ? timeline : currentTimeline;
    }

    private boolean isRemovedSegmentError(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            String msg = cur.getMessage();
            if (msg != null && (msg.contains("requested WAL segment")
                    || msg.contains("has already been removed"))) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private boolean isMissingReplicationSlotError(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            String msg = cur.getMessage();
            if (msg != null && msg.contains("replication slot")
                    && msg.contains("does not exist")) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private boolean isSourceUnavailableBeforeStreaming(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof java.net.ConnectException
                    || cur instanceof java.net.SocketTimeoutException
                    || cur instanceof java.net.NoRouteToHostException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private boolean isTimelineCatchupRetry(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof TimelineCatchupRetryException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private boolean ensurePhysicalReplicationSlotOnSource(TimelineSource source) {
        if (source == null || EmptyKit.isBlank(slotName)) {
            return false;
        }
        try (Connection conn = DriverManager.getConnection(
                source.config.getDatabaseUrl(), normalProps(source.config))) {
            try (PreparedStatement exists = conn.prepareStatement(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name = ?")) {
                exists.setString(1, slotName);
                try (ResultSet rs = exists.executeQuery()) {
                    if (rs.next()) {
                        return true;
                    }
                }
            }
            try (PreparedStatement create = conn.prepareStatement(
                    "SELECT pg_create_physical_replication_slot(?)")) {
                create.setString(1, slotName);
                create.execute();
                return true;
            }
        } catch (Exception e) {
            tapLogger.warn("Physical WAL miner could not create missing physical replication slot {} on {}:{}: {}",
                    slotName, source.host, source.port, e.getMessage());
            return false;
        }
    }

    private boolean isUnsafeTimelineResumeEnabled() {
        return Boolean.TRUE.equals(postgresConfig.getWalUnsafeTimelineResume())
                || Boolean.parseBoolean(System.getenv("TAPDATA_WAL_UNSAFE_TIMELINE_RESUME"))
                || Boolean.getBoolean("tapdata.wal.unsafe.timeline.resume");
    }

    static long parseTimelineSwitchPoint(String historyContent, int savedTimeline) {
        if (EmptyKit.isBlank(historyContent) || savedTimeline <= 0) {
            return 0L;
        }
        String[] lines = historyContent.split("\n");
        for (String rawLine : lines) {
            String line = rawLine.trim();
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split("\\s+");
            if (parts.length < 2) {
                continue;
            }
            int parentTimeline;
            try {
                parentTimeline = Integer.parseInt(parts[0]);
            } catch (RuntimeException ignored) {
                continue;
            }
            if (parentTimeline == savedTimeline) {
                try {
                    return LogSequenceNumber.valueOf(parts[1].trim()).asLong();
                } catch (RuntimeException ignored) {
                    return 0L;
                }
            }
        }
        return 0L;
    }

    static List<TimelineHistoryEntry> parseTimelineHistoryChain(String historyContent) {
        if (EmptyKit.isBlank(historyContent)) {
            return Collections.emptyList();
        }
        List<TimelineHistoryEntry> entries = new ArrayList<>();
        String[] lines = historyContent.split("\n");
        for (String rawLine : lines) {
            String line = rawLine.trim();
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split("\\s+");
            if (parts.length < 2) {
                continue;
            }
            try {
                int timeline = Integer.parseInt(parts[0]);
                long switchPoint = LogSequenceNumber.valueOf(parts[1].trim()).asLong();
                entries.add(new TimelineHistoryEntry(timeline, switchPoint));
            } catch (RuntimeException ignored) {
                // Ignore comments and malformed history lines.
            }
        }
        entries.sort(Comparator.comparingLong(entry -> entry.switchPoint));
        return entries;
    }

    static long parseLastTimelineSwitchPoint(String historyContent) {
        if (EmptyKit.isBlank(historyContent)) {
            return 0L;
        }
        long switchPoint = 0L;
        String[] lines = historyContent.split("\n");
        for (String rawLine : lines) {
            String line = rawLine.trim();
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split("\\s+");
            if (parts.length < 2) {
                continue;
            }
            try {
                Integer.parseInt(parts[0]);
                switchPoint = LogSequenceNumber.valueOf(parts[1].trim()).asLong();
            } catch (RuntimeException ignored) {
                // Ignore comments and malformed history lines.
            }
        }
        return switchPoint;
    }

    /* Encode the current timeline into the offset string so a future restart
     * can detect timeline changes. Format: "LSN,timeline=N". Backward-
     * compatible: older offsets without the annotation are parsed as
     * savedTimeline=0 (unknown) and skip the timeline check. */
    private String formatOffsetWithTimeline(long lsn) {
        return formatOffsetWithTimeline(lsn, currentTimeline);
    }

    private String formatOffsetWithTimeline(long lsn, int timeline) {
        if (currentTimeline <= 0) {
            // Guard: timeline not yet queried — emit bare LSN so the offset
            // is still valid (just without timeline protection).
            return lsnStr(lsn);
        }
        int offsetTimeline = timeline > 0 ? timeline : currentTimeline;
        return lsnStr(lsn) + ",timeline=" + offsetTimeline;
    }

    private static final class StreamReadStartedException extends Exception {
        private StreamReadStartedException(Throwable cause) {
            super(cause);
        }
    }

    /* Internal signal: the WAL stream stalled because the cluster failed over
     * under it (the source node's timeline moved). Wrapped in TapPdkRetryableEx
     * by probeStallIfDue; the startMiner recovery loop recognizes it via
     * isStallRecoverySignal and re-opens the stream in-process instead of
     * handing the restart to the task framework. */
    private static final class StreamStalledException extends RuntimeException {
        private StreamStalledException(String message) {
            super(message);
        }
    }

    private static final class TimelineCatchupRetryException extends RuntimeException {
        private TimelineCatchupRetryException(String message) {
            super(message);
        }
    }

    /* Internal signal: the miner is in ancestor catch-up mode but the ancestor
     * WAL stream is idle and cannot converge — the pre-fork segments are no
     * longer available on any node. Wrapped in TapPdkRetryableEx by
     * probeStallIfDue; the startMiner recovery loop recognizes it via
     * isAncestorCatchupStallSignal and skips the catch-up, resuming on the
     * current timeline from its start point. */
    private static final class AncestorCatchupStalledException extends RuntimeException {
        private AncestorCatchupStalledException(String message) {
            super(message);
        }
    }

    private byte[] fetchToastValue(long toastRelId, long valueId) {
        if (toastRelId <= 0 || valueId <= 0) {
            return null;
        }
        // The TOAST pointer stores the TOAST table's own OID (pg_class.oid of
        // pg_toast_<n>), NOT the owning table's OID. The toast relation's name
        // is pg_toast_<owningOid> and can differ from pg_toast_<toastRelId> once
        // OIDs and relfilenodes diverge (e.g. after a table rebuild), so resolve
        // the real relation name through pg_class instead of string-concatenating
        // the pointer value into a table name.
        String[] toastTable = {null};
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.query(
                "SELECT relname FROM pg_class WHERE oid = " + toastRelId,
                rs -> {
                    if (rs.next()) {
                        toastTable[0] = rs.getString(1);
                    }
                }));
        if (toastTable[0] == null) {
            tapLogger.warn("TAP-12765 fetchToastValue: no pg_class row for oid {} (valueId={}); returning null",
                    toastRelId, valueId);
            return null;
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            postgresJdbcContext.query(
                    "SELECT chunk_data FROM pg_toast." + toastTable[0]
                            + " WHERE chunk_id = " + valueId + " ORDER BY chunk_seq",
                    rs -> {
                        while (rs.next()) {
                            byte[] chunk = rs.getBytes(1);
                            if (chunk != null && chunk.length > 0) {
                                out.write(chunk, 0, chunk.length);
                            }
                        }
                    });
        } catch (Throwable e) {
            tapLogger.warn("TAP-12765 fetchToastValue: query pg_toast.{} chunk_id={} failed: {}",
                    toastTable[0], valueId, e.getMessage());
            return null;
        }
        if (out.size() == 0) {
            tapLogger.warn("TAP-12765 fetchToastValue: pg_toast.{} chunk_id={} returned 0 bytes",
                    toastTable[0], valueId);
            return null;
        }
        tapLogger.info("TAP-12765 fetchToastValue: pg_toast.{} chunk_id={} fetched {} bytes",
                toastTable[0], valueId, out.size());
        return out.toByteArray();
    }

    /* Best-effort LSN string -> long; 0 on blank/parse failure so callers can
     * treat it as "unknown" without throwing during startup. */
    private static long lsnAsLong(String lsn) {
        try {
            return EmptyKit.isBlank(lsn) ? 0L : LogSequenceNumber.valueOf(lsn).asLong();
        } catch (RuntimeException e) {
            return 0L;
        }
    }

    /* Redo pointer of the latest checkpoint (or, on a standby, the latest
     * restartpoint) from the control file. Replaying WAL from here guarantees we
     * observe every page's first post-checkpoint FPI, which is what seeds the
     * page-state cache for FPI-less UPDATE/DELETE recovery under wal_level=replica.
     * Needs read access to pg_control_checkpoint(); on any failure we return 0 and
     * the caller falls back to starting at the emit position (before-image coverage
     * then improves only after the next natural checkpoint). */
    private long queryCheckpointRedoLsn() {
        String[] lsn = {null};
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.queryWithNext(
                "SELECT redo_lsn FROM pg_control_checkpoint()", rs -> lsn[0] = rs.getString(1)));
        if (EmptyKit.isBlank(lsn[0])) {
            return 0L;
        }
        try {
            return LogSequenceNumber.valueOf(lsn[0]).asLong();
        } catch (RuntimeException e) {
            return 0L;
        }
    }

    /* Oldest LSN this slot still guarantees readable: PostgreSQL never recycles
     * WAL at or after a slot's restart_lsn. Reading before it fails the stream
     * with "requested WAL segment ... has already been removed". We use it to
     * clamp the warm-up anchor so rewinding to a prior checkpoint redo never
     * requests recycled segments. Returns 0 when the slot has no restart_lsn yet
     * (never streamed) or on any error, so the caller leaves the anchor unclamped. */
    private long querySlotRestartLsn() {
        if (EmptyKit.isBlank(slotName)) {
            return 0L;
        }
        String[] lsn = {null};
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.query(
                "SELECT restart_lsn FROM pg_replication_slots WHERE slot_name = '" + slotName + "'",
                rs -> {
                    if (rs.next()) {
                        lsn[0] = rs.getString(1);
                    }
                }));
        if (EmptyKit.isBlank(lsn[0])) {
            return 0L;
        }
        try {
            return LogSequenceNumber.valueOf(lsn[0]).asLong();
        } catch (RuntimeException e) {
            return 0L;
        }
    }

    /* SHOW wal_level → 'logical' means PostgreSQL already logs full tuples
     * for UPDATE/DELETE without us needing the page cache; we then disable
     * the cache so heap decoding stays a pure function with no extra memory
     * footprint. Any error degrades to "assume not logical" (cache on),
     * which is the safe choice. */
    private boolean queryWalLevelLogical() {
        String[] level = {null};
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.queryWithNext(
                "SHOW wal_level", rs -> level[0] = rs.getString(1)));
        return level[0] != null && "logical".equalsIgnoreCase(level[0].trim());
    }

    private boolean queryIsInRecovery() {
        boolean[] inRecovery = {false};
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.queryWithNext(
                "SELECT pg_is_in_recovery()", rs -> inRecovery[0] = rs.getBoolean(1)));
        return inRecovery[0];
    }

    /* Issue a CHECKPOINT against the source so subsequent modifications carry
     * fresh FPIs and the page-state cache can seed itself on every page it
     * encounters. Three failure modes are handled in-place:
     *
     *  - hot standby: CHECKPOINT becomes a restartpoint that writes no WAL,
     *    so we skip and surface a clear warning telling the operator to run
     *    CHECKPOINT on the primary;
     *  - insufficient role (CHECKPOINT requires superuser or
     *    pg_checkpoint role): we log a warning and continue with reduced
     *    before-image coverage until the next natural checkpoint;
     *  - any other SQLException: best-effort, do not abort startup.
     */
    private boolean forceSeedCheckpoint() {
        if (queryIsInRecovery()) {
            tapLogger.warn("Physical WAL miner is connected to a standby (hot recovery); CHECKPOINT here would not "
                    + "emit FPIs into the WAL stream. Run CHECKPOINT on the primary before starting the task to "
                    + "ensure full UPDATE/DELETE before-image recovery, or use wal_level=logical with REPLICA IDENTITY FULL.");
            return false;
        }
        try {
            long t0 = System.currentTimeMillis();
            postgresJdbcContext.execute("CHECKPOINT");
            tapLogger.info("Physical WAL miner: seed CHECKPOINT issued (took {} ms) — subsequent page modifications will carry FPIs",
                    System.currentTimeMillis() - t0);
            return true;
        } catch (Throwable e) {
            tapLogger.warn("Physical WAL miner could not issue seed CHECKPOINT ({}); before-image coverage will "
                    + "improve only after the next natural checkpoint. Grant pg_checkpoint role to the user, or "
                    + "use wal_level=logical with REPLICA IDENTITY FULL for future changes.", e.getMessage());
            return false;
        }
    }

    private long querySegmentSize() {
        String[] raw = {null};
        ErrorKit.ignoreAnyError(() -> postgresJdbcContext.queryWithNext(
                "SHOW wal_segment_size", rs -> raw[0] = rs.getString(1)));
        long parsed = parseSize(raw[0]);
        return parsed > 0 ? parsed : DEFAULT_WAL_SEGMENT_SIZE;
    }

    static long parseSpillThresholdFromEnv() {
        String val = System.getenv("TAPDATA_WAL_SPILL_THRESHOLD");
        if (val == null || val.trim().isEmpty()) {
            return 500_000L;
        }
        try {
            long parsed = Long.parseLong(val.trim());
            return parsed > 0 ? parsed : 500_000L;
        } catch (NumberFormatException e) {
            System.err.println("[PhysicalWalLogMiner] Invalid TAPDATA_WAL_SPILL_THRESHOLD='" + val
                    + "', using default 500000: " + e.getMessage());
            return 500_000L;
        }
    }

    static int parseCapacity(String text, int fallback) {
        if (text == null || text.trim().isEmpty()) {
            return fallback;
        }
        try {
            int v = Integer.parseInt(text.trim());
            return v > 0 ? v : fallback;
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    static long parseSize(String text) {
        if (text == null) {
            return 0;
        }
        String t = text.trim().toLowerCase();
        long mult = 1;
        if (t.endsWith("gb")) {
            mult = 1024L * 1024 * 1024;
            t = t.substring(0, t.length() - 2);
        } else if (t.endsWith("mb")) {
            mult = 1024L * 1024;
            t = t.substring(0, t.length() - 2);
        } else if (t.endsWith("kb")) {
            mult = 1024L;
            t = t.substring(0, t.length() - 2);
        } else if (t.endsWith("b")) {
            t = t.substring(0, t.length() - 1);
        }
        try {
            return Long.parseLong(t.trim()) * mult;
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    static long readCommitMillis(byte[] mainData) {
        if (mainData == null || mainData.length < 8) {
            return System.currentTimeMillis();
        }
        long micros = WalByteReader.borrow(mainData).readInt64();
        return (micros + PG_EPOCH_MICROS) / 1000L;
    }

    static String lsnStr(long lsn) {
        return LogSequenceNumber.valueOf(lsn).asString();
    }

    private static long pageAlignDown(long lsn) {
        return (lsn / XLOG_BLCKSZ) * XLOG_BLCKSZ;
    }

    /* Advance the start LSN after a "requested WAL segment ... has already been
     * removed" failure: move halfway toward emitStart (at least one segment),
     * page-aligned, clamped at emitStart. The removed segment typically holds
     * only look-back/warm-up WAL before the emit position, so skipping forward
     * loses no emitted events. Returns emitStart when no progress is possible. */
    static long advanceStartPastRemoved(long currentStart, long emitStart, long segSize) {
        long remaining = emitStart - currentStart;
        if (remaining <= 0) {
            return emitStart;
        }
        long next = pageAlignDown(currentStart + Math.max(remaining / 2, segSize));
        return Math.min(next, emitStart);
    }

    /* Decide the last-resort resume position when the persisted offset's WAL
     * segment has been recycled: resume from the node's current readable LSN,
     * page-aligned, but only when it is actually ahead of the saved emit
     * position (otherwise there is nothing to gain and the failure must stand).
     * Returns 0 when no resume is possible. */
    static long computeRecycledResume(long readableLsn, long savedEmitLsn) {
        if (readableLsn <= 0 || readableLsn <= savedEmitLsn) {
            return 0L;
        }
        return pageAlignDown(readableLsn);
    }
}
