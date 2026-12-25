------------------------- MODULE PaimonConnectorLifecycle -------------------------
(*
 * Formal TLA+ Specification of Tapdata Paimon-Plus Connector Global Lifecycle,
 * External PDK Instruction Transitions, Async Commit Scheduler, MicroBatch
 * Coordinator, StopResources Ledger, StreamRead, DynamicIngressGuard, and
 * Multi-ClassLoader Physical Table Ownership.
 *
 * Baseline Sources Verified:
 *   - Connector HEAD: ba86ff004 (connectors/paimon-plus-connector)
 *     * PaimonService.java                (writeRecords:1220-1299, afterInitialSync:1175-1208,
 *                                          runTableDdl:926-1055, flushScheduledTable:1588-1611,
 *                                          streamRead:2422-2731, close/performCloseWorker:3349-3677,
 *                                          ACTIVE_PHYSICAL_TABLE_OWNERS:102,1893-1912)
 *     * PaimonServiceLifecycle.java       (enter/awaitQuiescence/beginStopping/fail/publishClosed)
 *     * PaimonAsyncCommitScheduler.java   (runTableTask:208-240, shutdownAndAwait:260-305)
 *     * PaimonMicroBatchCoordinator.java  (acceptCdc/publishCommit/reserveReadyCallbacks)
 *     * PaimonStopController.java         (start/retain/complete)
 *     * PaimonDynamicBucketPreflight.java (ensureHashDynamicValidated:46-88)
 *   - Tapdata PDK Engine (read-only contract):
 *     * HazelcastTargetPdkBaseNode.doClose:2493-2515 (shutdownNow without awaitTermination -> connectorStop)
 *     * TapConnectorManager.java:143-158,409-416     (coexisting DependencyURLClassLoader instances in same JVM)
 *
 * Modes:
 *   Mode = "CURRENT" : Exact current implementation on HEAD ba86ff004.
 *                      TLC mechanically produces minimal counterexamples for:
 *                        - C1 : onStop() unconditionally flushes buffered table after mid-batch conversion/
 *                               validation failure (where writeContext.failed == FALSE!), durably committing
 *                               poisoned half-written rows into Paimon!
 *                        - C2 : startCloseOperation() sets stopController.started = TRUE before worker calls
 *                               lifecycle.beginStopping() -> concurrent flushScheduledTable() sees lifecycle=RUNNING,
 *                               rethrows ISE -> scheduler poisons stickyWriteFailure -> normal onStop() FAILS!
 *                        - C4 : streamRead() bypasses enterIngress() -> close() closes catalog while active!
 *                        - C5 : Pre-close stopController.retain() causes startCloseOperation() to skip
 *                               performCloseWorker -> asyncCommitScheduler core threads leak forever!
 *                        - C6 : PaimonDynamicBucketPreflight throws before inner try -> anonymous Scope
 *                               orphaned in stopResources -> permanent FAILED_RETAINED + leaked owner!
 *                        - H1 : awaitLifecycleQuiescence() blocks in unbounded Object.wait() -> zombie close worker!
 *                        - H2 : runTableDdl() removes DynamicIngressGuard while writer waits on commitLock ->
 *                               second writer bypasses dynamic single-writer guard!
 *                        - H3 : afterInitialSync() discards CallbackReservation list -> permanent lane stall!
 *                        - CL : Per-ClassLoader static ACTIVE_PHYSICAL_TABLE_OWNERS allows CL1 and CL2 in same
 *                               JVM to own the exact same physical Paimon table simultaneously!
 *   Mode = "FIXED"   : 100% Connector-scoped fixes (zero Tapdata kernel modifications) eliminating all 9 bugs!
 *)

EXTENDS Naturals

CONSTANTS
    Mode,                    \* "CURRENT" or "FIXED"
    Scenario                 \* Select focused or "ALL" concurrent fault injectors:
                             \* "C1_POISON_COMMIT" | "C2_SCHED_RACE" | "C4_STREAM_UAC" |
                             \* "C5_PRE_RETAIN" | "C6_PREFLIGHT_SCOPE" | "H1_STUCK_WORKER" |
                             \* "H2_GUARD_BYPASS" | "H3_HEARTBEAT_STALL" | "CL_SPLIT_BRAIN" | "ALL"

VARIABLES
    lifecycle,               \* PaimonServiceLifecycle.State: NEW | RUNNING | STOPPING | FAILED | CLOSED
    stopStarted,             \* stopController.started
    stopFrozen,              \* stopController.frozen
    stopFinished,            \* stopController.finished
    closeWorkerPc,           \* NONE | SPAWNED | WAIT_QUIESCENCE | DRAINING | CLEANUP | DONE | STUCK_QUIESCENCE
    stopOutcome,             \* NONE | CLEAN | FAILED_SCHEDULER_RACE | FAILED_RETAINED | FAILED_OTHER
    schedulerState,          \* IDLE | POOL_RUNNING | SHUTDOWN
    stickyFailure,           \* NONE | MID_BATCH_CONVERT | SCHEDULER_STOP_RACE | PRE_RETAIN | TIMEOUT
    ctxFailed,               \* PaimonTableWriteContext.failed
    bufferedRows,            \* 0..2 (microBatchCoordinator.bufferedRecordCount)
    poisonedInBuffer,        \* TRUE iff rows 1..k of a failed batch reside in StreamTableWrite buffer
    committedPoisonedData,   \* TRUE iff poisoned half-batch was durably committed into Paimon (C1!)
    heartbeatLane,           \* EMPTY | PENDING | IN_FLIGHT_RESERVED | IN_FLIGHT_STRANDED | COMPLETED
    preflightScopeLeaked,    \* TRUE iff anonymous preflight Scope orphaned in stopResources (C6!)
    streamReadActive,        \* TRUE iff streamRead() is actively reading catalog
    catalogOpen,             \* TRUE iff catalog is open
    catalogUseAfterClose,    \* TRUE iff catalog closed while streamReadActive = TRUE (C4!)
    dynamicWritersActive,    \* 0..2 (number of concurrent writers past DynamicIngressGuard!)
    guardMapPresent,         \* TRUE iff dynamicSourceIngressGuards contains tableKey
    writer1WaitingOnLock,    \* TRUE iff writer1 passed guard1 and is waiting on commitLock behind DDL
    cl1OwnsTable,            \* TRUE iff ClassLoader 1 acquired physical table owner lock
    cl2OwnsTable,            \* TRUE iff ClassLoader 2 acquired physical table owner lock
    activeIngress,           \* 0..1 (admitted ingress count)
    ingressHung              \* TRUE iff an admitted ingress callback hung during close

vars == <<
    lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
    schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
    committedPoisonedData, heartbeatLane, preflightScopeLeaked, streamReadActive,
    catalogOpen, catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
    writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung
>>

Enable(s) == Scenario = "ALL" \/ Scenario = s

TypeOK ==
    /\ lifecycle \in {"RUNNING", "STOPPING", "FAILED", "CLOSED"}
    /\ stopStarted \in BOOLEAN
    /\ stopFrozen \in BOOLEAN
    /\ stopFinished \in BOOLEAN
    /\ closeWorkerPc \in {"NONE", "SPAWNED", "WAIT_QUIESCENCE", "DRAINING", "CLEANUP", "DONE", "STUCK_QUIESCENCE"}
    /\ stopOutcome \in {"NONE", "CLEAN", "FAILED_SCHEDULER_RACE", "FAILED_RETAINED", "FAILED_OTHER"}
    /\ schedulerState \in {"IDLE", "POOL_RUNNING", "SHUTDOWN"}
    /\ stickyFailure \in {"NONE", "MID_BATCH_CONVERT", "SCHEDULER_STOP_RACE", "PRE_RETAIN", "TIMEOUT"}
    /\ ctxFailed \in BOOLEAN
    /\ bufferedRows \in 0..2
    /\ poisonedInBuffer \in BOOLEAN
    /\ committedPoisonedData \in BOOLEAN
    /\ heartbeatLane \in {"EMPTY", "PENDING", "IN_FLIGHT_RESERVED", "IN_FLIGHT_STRANDED", "COMPLETED"}
    /\ preflightScopeLeaked \in BOOLEAN
    /\ streamReadActive \in BOOLEAN
    /\ catalogOpen \in BOOLEAN
    /\ catalogUseAfterClose \in BOOLEAN
    /\ dynamicWritersActive \in 0..2
    /\ guardMapPresent \in BOOLEAN
    /\ writer1WaitingOnLock \in BOOLEAN
    /\ cl1OwnsTable \in BOOLEAN
    /\ cl2OwnsTable \in BOOLEAN
    /\ activeIngress \in 0..1
    /\ ingressHung \in BOOLEAN

Init ==
    /\ lifecycle = "RUNNING"
    /\ stopStarted = FALSE
    /\ stopFrozen = FALSE
    /\ stopFinished = FALSE
    /\ closeWorkerPc = "NONE"
    /\ stopOutcome = "NONE"
    /\ schedulerState = "POOL_RUNNING"
    /\ stickyFailure = "NONE"
    /\ ctxFailed = FALSE
    /\ bufferedRows = 1          \* Prior micro-batch already buffered in writer
    /\ poisonedInBuffer = FALSE
    /\ committedPoisonedData = FALSE
    /\ heartbeatLane = "EMPTY"
    /\ preflightScopeLeaked = FALSE
    /\ streamReadActive = FALSE
    /\ catalogOpen = TRUE
    /\ catalogUseAfterClose = FALSE
    /\ dynamicWritersActive = 0
    /\ guardMapPresent = FALSE
    /\ writer1WaitingOnLock = FALSE
    /\ cl1OwnsTable = TRUE       \* Service 1 in ClassLoader 1 owns physical table T
    /\ cl2OwnsTable = FALSE
    /\ activeIngress = 0
    /\ ingressHung = FALSE

\* ===========================================================================
\* SCENARIO C1: Mid-Batch Conversion/Validation Failure -> Poisoned Buffer
\* PaimonService.java:1255-1293, 1941-1991
\* ===========================================================================

WriteMidBatchConvertFails ==
    /\ Enable("C1_POISON_COMMIT")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ stickyFailure = "NONE"
    /\ ~poisonedInBuffer
    /\ bufferedRows = 1
    \* Rows 1..k succeeded via writeContext.write(); row k+1 failed in convertToGenericRow/validateRoutingRow
    /\ poisonedInBuffer' = TRUE
    /\ stickyFailure' = "MID_BATCH_CONVERT"
    /\ lifecycle' = "FAILED"
    \* CURRENT: writeContext.write() did not throw, so ctxFailed remains FALSE!
    \* FIXED  : writeRecords marks writeContext.markFailed() whenever writerIngressStarted == true on error!
    /\ ctxFailed' = IF Mode = "FIXED" THEN TRUE ELSE FALSE
    /\ UNCHANGED <<stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, bufferedRows, committedPoisonedData, heartbeatLane,
                   preflightScopeLeaked, streamReadActive, catalogOpen, catalogUseAfterClose,
                   dynamicWritersActive, guardMapPresent, writer1WaitingOnLock,
                   cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung>>

\* ===========================================================================
\* SCENARIO C2: AsyncCommitScheduler Fires During startCloseOperation() Window
\* PaimonService.java:1588-1611, 3389-3395, 3412, 3674
\* ===========================================================================

SchedulerTickDuringStopWindow ==
    /\ Enable("C2_SCHED_RACE")
    /\ schedulerState = "POOL_RUNNING"
    /\ stopStarted = TRUE
    /\ closeWorkerPc = "SPAWNED"   \* Window: stopController.started=TRUE, lifecycle STILL RUNNING!
    /\ lifecycle = "RUNNING"
    /\ stickyFailure = "NONE"
    /\ IF Mode = "CURRENT" THEN
           \* enterIngress("scheduler") throws ISE because stopController.isStarted() == TRUE;
           \* flushScheduledTable checks lifecycle.state() == RUNNING -> rethrows -> poisons stickyFailure!
           /\ stickyFailure' = "SCHEDULER_STOP_RACE"
           /\ lifecycle' = "FAILED"
       ELSE
           \* FIXED: startCloseOperation calls lifecycle.beginStopping() BEFORE operation.start(),
           \* AND flushScheduledTable checks stopController.isStarted() || lifecycle.isStopping()!
           UNCHANGED <<stickyFailure, lifecycle>>
    /\ UNCHANGED <<stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, preflightScopeLeaked, streamReadActive,
                   catalogOpen, catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
                   writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung>>

\* ===========================================================================
\* SCENARIO C4: streamRead() Bypasses enterIngress() -> Catalog Use-After-Close
\* PaimonService.java:2422-2731
\* ===========================================================================

StreamReadStart ==
    /\ Enable("C4_STREAM_UAC")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ ~streamReadActive
    /\ catalogOpen
    /\ streamReadActive' = TRUE
    \* CURRENT: streamRead does NOT call enterIngress() -> activeIngress stays 0!
    \* FIXED  : streamRead calls enterIngress("streamRead") -> activeIngress = 1 (blocks catalog close)!
    /\ activeIngress' = IF Mode = "FIXED" THEN 1 ELSE activeIngress
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, preflightScopeLeaked, catalogOpen,
                   catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
                   writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable, ingressHung>>

StreamReadFinish ==
    /\ streamReadActive
    /\ streamReadActive' = FALSE
    /\ activeIngress' = IF Mode = "FIXED" /\ activeIngress > 0 THEN activeIngress - 1 ELSE activeIngress
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, preflightScopeLeaked, catalogOpen,
                   catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
                   writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable, ingressHung>>

\* ===========================================================================
\* SCENARIO C5: Pre-Close stopController.retain() Skips Close Worker & Leaks Scheduler
\* PaimonService.java:976, 1799, 3388; PaimonGuardedReader.java:32-33
\* ===========================================================================

PreCloseRetainOccurs ==
    /\ Enable("C5_PRE_RETAIN")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ ~stopFinished
    /\ stopFrozen' = TRUE
    /\ stopFinished' = TRUE
    /\ stickyFailure' = "PRE_RETAIN"
    \* FIXED: retain() also shuts down asyncCommitScheduler (or close() always shuts down scheduler even if finished)
    /\ schedulerState' = IF Mode = "FIXED" THEN "SHUTDOWN" ELSE schedulerState
    /\ UNCHANGED <<lifecycle, stopStarted, closeWorkerPc, stopOutcome, ctxFailed, bufferedRows,
                   poisonedInBuffer, committedPoisonedData, heartbeatLane, preflightScopeLeaked,
                   streamReadActive, catalogOpen, catalogUseAfterClose, dynamicWritersActive,
                   guardMapPresent, writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable,
                   activeIngress, ingressHung>>

\* ===========================================================================
\* SCENARIO C6: PaimonDynamicBucketPreflight Throws Before Inner Try -> Orphan Scope
\* PaimonService.java:1758-1765; PaimonDynamicBucketPreflight.java:46-88
\* ===========================================================================

PreflightPreTryFailure ==
    /\ Enable("C6_PREFLIGHT_SCOPE")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ ~preflightScopeLeaked
    \* CURRENT: inline stopResources.scope("preflight") never completed if stateKey/uuid/stateMap.get throws!
    \* FIXED  : try-finally wraps entire ensureHashDynamicValidated completing scope when !scope.hasResources()
    /\ preflightScopeLeaked' = IF Mode = "CURRENT" THEN TRUE ELSE FALSE
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, streamReadActive, catalogOpen,
                   catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
                   writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung>>

\* ===========================================================================
\* SCENARIO H1: Hung Ingress During Close -> awaitLifecycleQuiescence() Blocks Forever
\* PaimonService.java:3364-3369, 3640-3650; PaimonServiceLifecycle.java:107-111
\* ===========================================================================

IngressHangs ==
    /\ Enable("H1_STUCK_WORKER")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ activeIngress = 0
    /\ ~ingressHung
    /\ activeIngress' = 1
    /\ ingressHung' = TRUE
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, preflightScopeLeaked, streamReadActive,
                   catalogOpen, catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
                   writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable>>

\* ===========================================================================
\* SCENARIO H2: Concurrent runTableDdl() Removes DynamicIngressGuard Mid-Ingress
\* PaimonService.java:1043, 1124-1135, 2296-2342
\* ===========================================================================

DynamicWriter1EntersGuard ==
    /\ Enable("H2_GUARD_BYPASS")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ dynamicWritersActive = 0
    /\ ~writer1WaitingOnLock
    /\ guardMapPresent' = TRUE
    /\ dynamicWritersActive' = 1
    /\ writer1WaitingOnLock' = TRUE
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, preflightScopeLeaked, streamReadActive,
                   catalogOpen, catalogUseAfterClose, cl1OwnsTable, cl2OwnsTable,
                   activeIngress, ingressHung>>

DdlRemovesDynamicGuard ==
    /\ Enable("H2_GUARD_BYPASS")
    /\ guardMapPresent = TRUE
    /\ writer1WaitingOnLock = TRUE
    \* CURRENT: runTableDdl finally unconditionally calls dynamicSourceIngressGuards.remove(tableKey) (:1043)
    \* FIXED  : only removes guard when !guard.active (or keeps canonical guard instance per tableKey)
    /\ guardMapPresent' = IF Mode = "CURRENT" THEN FALSE ELSE TRUE
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, preflightScopeLeaked, streamReadActive,
                   catalogOpen, catalogUseAfterClose, dynamicWritersActive, writer1WaitingOnLock,
                   cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung>>

DynamicWriter2EntersGuard ==
    /\ Enable("H2_GUARD_BYPASS")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ writer1WaitingOnLock = TRUE
    /\ guardMapPresent = FALSE     \* Only reachable in CURRENT mode after DdlRemovesDynamicGuard!
    /\ dynamicWritersActive = 1
    /\ dynamicWritersActive' = 2   \* Second writer bypasses mutual exclusion via fresh guard2!
    /\ guardMapPresent' = TRUE
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, preflightScopeLeaked, streamReadActive,
                   catalogOpen, catalogUseAfterClose, writer1WaitingOnLock,
                   cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung>>

\* ===========================================================================
\* SCENARIO H3: afterInitialSync() Discards CallbackReservation -> Lane Stall
\* PaimonService.java:1191-1197
\* ===========================================================================

HeartbeatArrives ==
    /\ Enable("H3_HEARTBEAT_STALL")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ heartbeatLane = "EMPTY"
    /\ heartbeatLane' = "PENDING"
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, preflightScopeLeaked, streamReadActive, catalogOpen,
                   catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
                   writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung>>

AfterInitialSyncCommits ==
    /\ Enable("H3_HEARTBEAT_STALL")
    /\ lifecycle = "RUNNING"
    /\ ~stopStarted
    /\ heartbeatLane = "PENDING"
    /\ bufferedRows' = 0
    \* commitTableLocked calls publishCommit -> reserves pending heartbeat as IN_FLIGHT!
    \* CURRENT: afterInitialSync() discards returned List<CallbackReservation> -> permanently stranded!
    \* FIXED  : afterInitialSync() executes returned readyCallbacks -> COMPLETED!
    /\ heartbeatLane' = IF Mode = "CURRENT" THEN "IN_FLIGHT_STRANDED" ELSE "COMPLETED"
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, poisonedInBuffer, committedPoisonedData,
                   preflightScopeLeaked, streamReadActive, catalogOpen, catalogUseAfterClose,
                   dynamicWritersActive, guardMapPresent, writer1WaitingOnLock,
                   cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung>>

\* ===========================================================================
\* SCENARIO CL: Second ClassLoader in Same JVM Acquires Same Physical Table
\* PaimonService.java:102, 1893-1912 (per-CL static ACTIVE_PHYSICAL_TABLE_OWNERS)
\* ===========================================================================

ClassLoader2AcquiresSameTable ==
    /\ Enable("CL_SPLIT_BRAIN")
    /\ cl1OwnsTable = TRUE
    /\ cl2OwnsTable = FALSE
    \* CURRENT: ACTIVE_PHYSICAL_TABLE_OWNERS is a per-ClassLoader ConcurrentHashMap -> CL2 succeeds!
    \* FIXED  : Cross-CL lock via JVM-wide FileLock/System-level owner lock -> CL2 blocked while CL1 owns!
    /\ IF Mode = "CURRENT" THEN
           cl2OwnsTable' = TRUE
       ELSE
           UNCHANGED cl2OwnsTable
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, closeWorkerPc, stopOutcome,
                   schedulerState, stickyFailure, ctxFailed, bufferedRows, poisonedInBuffer,
                   committedPoisonedData, heartbeatLane, preflightScopeLeaked, streamReadActive,
                   catalogOpen, catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
                   writer1WaitingOnLock, cl1OwnsTable, activeIngress, ingressHung>>

\* ===========================================================================
\* CLOSE / STOP PROTOCOL: PaimonService.close() + performCloseWorker()
\* PaimonService.java:3350-3670
\* ===========================================================================

\* Step 1: PDK invokes onStop() -> PaimonService.startCloseOperation() (:3384-3398)
CloseStartOperation ==
    /\ closeWorkerPc = "NONE"
    /\ stopOutcome = "NONE"
    /\ IF stopFinished THEN
           \* C5: Already finished via pre-close retain()!
           \* CURRENT returns immediately without shutting down asyncCommitScheduler!
           /\ stopOutcome' = "FAILED_RETAINED"
           /\ schedulerState' = IF Mode = "FIXED" THEN "SHUTDOWN" ELSE schedulerState
           /\ UNCHANGED <<lifecycle, stopStarted, closeWorkerPc>>
       ELSE
           /\ stopStarted' = TRUE
           /\ closeWorkerPc' = "SPAWNED"
           \* FIXED transitions lifecycle -> STOPPING BEFORE exposing stopStarted = TRUE!
           /\ lifecycle' = IF Mode = "FIXED" /\ lifecycle = "RUNNING" THEN "STOPPING" ELSE lifecycle
           /\ UNCHANGED <<stopOutcome, schedulerState>>
    /\ UNCHANGED <<stopFrozen, stopFinished, stickyFailure, ctxFailed, bufferedRows,
                   poisonedInBuffer, committedPoisonedData, heartbeatLane, preflightScopeLeaked,
                   streamReadActive, catalogOpen, catalogUseAfterClose, dynamicWritersActive,
                   guardMapPresent, writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable,
                   activeIngress, ingressHung>>

\* Step 2: Close worker runs lifecycle.beginStopping(), awaitSchedulerTermination, awaitLifecycleQuiescence
CloseWorkerBeginAndQuiesce ==
    /\ closeWorkerPc = "SPAWNED"
    /\ lifecycle' = IF lifecycle = "RUNNING" THEN "STOPPING" ELSE lifecycle
    /\ schedulerState' = "SHUTDOWN"
    /\ IF activeIngress > 0 /\ ingressHung THEN
           IF Mode = "CURRENT" THEN
               \* H1: Caller hits stopTimeoutSeconds and returns FAILED_RETAINED,
               \* but worker remains parked forever in unbounded lifecycle.awaitQuiescence()!
               /\ closeWorkerPc' = "STUCK_QUIESCENCE"
               /\ stopFrozen' = TRUE
               /\ stopFinished' = TRUE
               /\ stopOutcome' = "FAILED_RETAINED"
               /\ stickyFailure' = "TIMEOUT"
           ELSE
               \* FIXED: lifecycle.awaitQuiescence(50ms) polls stopController.checkAction() -> exits cleanly!
               /\ closeWorkerPc' = "DONE"
               /\ stopFrozen' = TRUE
               /\ stopFinished' = TRUE
               /\ stopOutcome' = "FAILED_RETAINED"
               /\ stickyFailure' = "TIMEOUT"
       ELSE
           /\ activeIngress = 0
           /\ closeWorkerPc' = "DRAINING"
           /\ UNCHANGED <<stopFrozen, stopFinished, stopOutcome, stickyFailure>>
    /\ UNCHANGED <<stopStarted, ctxFailed, bufferedRows, poisonedInBuffer, committedPoisonedData,
                   heartbeatLane, preflightScopeLeaked, streamReadActive, catalogOpen,
                   catalogUseAfterClose, dynamicWritersActive, guardMapPresent,
                   writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable, activeIngress, ingressHung>>

\* Step 3: performDrainAndCleanup() (:3435-3465)
CloseWorkerDrain ==
    /\ closeWorkerPc = "DRAINING"
    /\ closeWorkerPc' = "CLEANUP"
    /\ IF Mode = "CURRENT" THEN
           \* C1: Unconditionally flushes table when bufferedRows > 0 even if stickyFailure != NONE!
           \* If poisonedInBuffer = TRUE and ctxFailed = FALSE, commits poisoned half-batch!
           IF bufferedRows > 0 /\ ~ctxFailed THEN
               /\ committedPoisonedData' = poisonedInBuffer
               /\ bufferedRows' = 0
           ELSE
               UNCHANGED <<committedPoisonedData, bufferedRows>>
       ELSE
           \* FIXED: ONLY drains/flushes buffered tables when closeFailure == null && stickyFailure == NONE!
           IF stickyFailure = "NONE" /\ bufferedRows > 0 /\ ~ctxFailed THEN
               /\ committedPoisonedData' = poisonedInBuffer
               /\ bufferedRows' = 0
           ELSE
               UNCHANGED <<committedPoisonedData, bufferedRows>>
    /\ UNCHANGED <<lifecycle, stopStarted, stopFrozen, stopFinished, stopOutcome, schedulerState,
                   stickyFailure, ctxFailed, poisonedInBuffer, heartbeatLane, preflightScopeLeaked,
                   streamReadActive, catalogOpen, catalogUseAfterClose, dynamicWritersActive,
                   guardMapPresent, writer1WaitingOnLock, cl1OwnsTable, cl2OwnsTable,
                   activeIngress, ingressHung>>

\* Step 4: cleanupGracefully() + publishCloseCompletion() (:3482-3602)
CloseWorkerCleanupAndFinish ==
    /\ closeWorkerPc = "CLEANUP"
    /\ closeWorkerPc' = "DONE"
    /\ stopFinished' = TRUE
    /\ IF preflightScopeLeaked THEN
           \* C6: Orphaned preflight Scope forces retainClose!
           /\ stopFrozen' = TRUE
           /\ stopOutcome' = "FAILED_RETAINED"
           /\ UNCHANGED <<lifecycle, catalogOpen, catalogUseAfterClose, cl1OwnsTable>>
       ELSE
           \* Close catalog -> C4 triggers if streamReadActive is still TRUE!
           /\ catalogOpen' = FALSE
           /\ catalogUseAfterClose' = streamReadActive
           /\ cl1OwnsTable' = FALSE
           /\ lifecycle' = "CLOSED"
           /\ stopOutcome' = IF stickyFailure = "SCHEDULER_STOP_RACE" THEN "FAILED_SCHEDULER_RACE"
                             ELSE IF stickyFailure # "NONE" THEN "FAILED_OTHER"
                             ELSE "CLEAN"
           /\ UNCHANGED stopFrozen
    /\ UNCHANGED <<stopStarted, schedulerState, stickyFailure, ctxFailed, bufferedRows,
                   poisonedInBuffer, committedPoisonedData, heartbeatLane, preflightScopeLeaked,
                   streamReadActive, dynamicWritersActive, guardMapPresent, writer1WaitingOnLock,
                   cl2OwnsTable, activeIngress, ingressHung>>

Next ==
    \/ WriteMidBatchConvertFails
    \/ SchedulerTickDuringStopWindow
    \/ StreamReadStart
    \/ StreamReadFinish
    \/ PreCloseRetainOccurs
    \/ PreflightPreTryFailure
    \/ IngressHangs
    \/ DynamicWriter1EntersGuard
    \/ DdlRemovesDynamicGuard
    \/ DynamicWriter2EntersGuard
    \/ HeartbeatArrives
    \/ AfterInitialSyncCommits
    \/ ClassLoader2AcquiresSameTable
    \/ CloseStartOperation
    \/ CloseWorkerBeginAndQuiesce
    \/ CloseWorkerDrain
    \/ CloseWorkerCleanupAndFinish

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* FORMAL SAFETY INVARIANTS (ALL 9 DEFECT CLASSES)
\* ===========================================================================

InvNoPoisonedHalfBatchCommit == ~committedPoisonedData                          \* C1
InvCleanStopNoSchedulerRace == stopOutcome # "FAILED_SCHEDULER_RACE"            \* C2
InvNoCatalogUseAfterClose == ~catalogUseAfterClose                              \* C4
InvPreCloseRetainShutsDownScheduler ==
    (stopOutcome \in {"CLEAN", "FAILED_RETAINED", "FAILED_OTHER"}) => (schedulerState = "SHUTDOWN") \* C5
InvNoOrphanPreflightScope == ~preflightScopeLeaked                              \* C6
InvNoStuckCloseWorker == closeWorkerPc # "STUCK_QUIESCENCE"                     \* H1
InvDynamicGuardExclusive == dynamicWritersActive <= 1                           \* H2
InvNoStrandedHeartbeat == heartbeatLane # "IN_FLIGHT_STRANDED"                  \* H3
InvSinglePhysicalOwnerAcrossCL == ~(cl1OwnsTable /\ cl2OwnsTable)               \* Per-CL Owner Split-Brain

AllSafetyInvariants ==
    /\ TypeOK
    /\ InvNoPoisonedHalfBatchCommit
    /\ InvCleanStopNoSchedulerRace
    /\ InvNoCatalogUseAfterClose
    /\ InvPreCloseRetainShutsDownScheduler
    /\ InvNoOrphanPreflightScope
    /\ InvNoStuckCloseWorker
    /\ InvDynamicGuardExclusive
    /\ InvNoStrandedHeartbeat
    /\ InvSinglePhysicalOwnerAcrossCL

===================================================================================
