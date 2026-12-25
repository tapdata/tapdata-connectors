------------------------- MODULE PaimonEndToEndComposition -------------------------
(*
 * End-to-End Cross-Layer Formal TLA+ Composition Model:
 *   Tapdata PDK Engine (Kernel)  <-->  paimon-plus-connector  <-->  Apache Paimon 1.3.2
 *
 * Proves three devastating multi-layer failure cascades that NO single-layer test catches,
 * AND formally verifies both Safety and Temporal Liveness (EventualSafeTermination under WF_vars)
 * for the connector-scoped FIXED architecture (with ZERO Tapdata kernel modifications!).
 *
 * Cross-Layer Cascades Modeled:
 *   Cascade 1 (Engine Interrupt + closeForStop(false) F5 + 60s forceStoppingTask + Restart Split-Brain):
 *     Tapdata interrupts onStop() -> recordCloseFailureAndFence() flips businessBarrier=FALSE ->
 *     closeForStop(false) cannot cancel compaction (F5) -> connector hangs up to 180s ->
 *     Tapdata TapdataTaskScheduler.forceStoppingTask() flips MongoDB status to STOPPED after 60s
 *     without killing old connector threads -> Task restarts in new CL -> per-CL ACTIVE_PHYSICAL_TABLE_OWNERS
 *     bypassed -> TWO concurrent writers mutate the exact same physical Paimon table!
 *
 *   Cascade 2 (Paimon 1.3.2 Unbounded Spill + Disk Full + CloseAndDelete FD Leak + MergeTreeWriter.close()):
 *     Paimon 1.3.2 BinaryExternalSortBuffer.write() ignores write-buffer-spill.max-disk-size ->
 *     single hot bucket fills local disk -> ChannelWriterOutputView.closeAndDelete() retries writeCompressed()
 *     before writer.close(), masks IOException with IllegalStateException("Cannot delete open channel"),
 *     leaks open spill FD -> MergeTreeWriter.close() never calls writeBuffer.clear() -> disk stays pinned!
 *
 *   Cascade 3 (Late admitFinalCommit Rejection + Paimon 1.3.2 FileStoreCommitImpl.abort() Trap):
 *     When late admitFinalCommit rejects final compaction messages containing upgraded files
 *     (compactAfter \cap compactBefore # {}), calling FileStoreCommitImpl.abort(messages) DELETES
 *     LIVE COMMITTED DATA FILES FROM EARLIER SNAPSHOTS!
 *     FIXED architecture proves safe selective cleanup excluding compactBefore.
 *
 * Temporal Liveness Property (verified under WF_vars(Next) in FIXED mode):
 *   EventualSafeTermination ==
 *     [](engineStopIssued => <>(systemState \in {"STOPPED_CLEAN", "STOPPED_FENCED_SAFE"}))
 *)

EXTENDS Naturals

CONSTANTS
    Mode,              \* "CURRENT" or "FIXED"
    Cascade            \* "CASCADE1_SPLIT_BRAIN" | "CASCADE2_SPILL_DISK_EXHAUST" |
                       \* "CASCADE3_ABORT_CORRUPTION" | "ALL"

VARIABLES
    systemState,       \* RUNNING | STOPPING | STOPPED_CLEAN | STOPPED_FENCED_SAFE | CORRUPTED
    engineStopIssued,  \* TRUE once Tapdata PDK triggers doClose() -> onStop()
    engineInterrupted, \* TRUE if Tapdata interrupted onStop() caller
    engineForceFlipped,\* TRUE once Tapdata 60s forceStoppingTask() marks task STOPPED in MongoDB
    oldCompactionRun,  \* TRUE while old writer's compaction thread is still executing
    oldCanCancelComp,  \* TRUE iff connector is able to cancel compaction on current stop path
    oldWriterActive,   \* TRUE while old connector instance owns physical table T
    newWriterActive,   \* TRUE once restarted task (new CL/JVM) starts writing to physical table T
    spillDiskUnits,    \* 0..3 (local disk usage; 3 = DISK FULL; configured max-disk-size = 2)
    spillFdLeaked,     \* TRUE iff ChannelWriterOutputView.closeAndDelete() leaked open spill FD
    upgradedLiveFile,  \* "LIVE" | "DELETED_CORRUPTED" (a file in compactBefore \cap compactAfter!)
    finalCommitLate,   \* TRUE when final compaction finished after admitFinalCommit budget
    zombieThreads      \* 0..1 (detached AsyncPositionOutputStream / stuck close worker)

vars == <<
    systemState, engineStopIssued, engineInterrupted, engineForceFlipped,
    oldCompactionRun, oldCanCancelComp, oldWriterActive, newWriterActive,
    spillDiskUnits, spillFdLeaked, upgradedLiveFile, finalCommitLate, zombieThreads
>>

Enable(c) == Cascade = "ALL" \/ Cascade = c

TypeOK ==
    /\ systemState \in {"RUNNING", "STOPPING", "STOPPED_CLEAN", "STOPPED_FENCED_SAFE", "CORRUPTED"}
    /\ engineStopIssued \in BOOLEAN
    /\ engineInterrupted \in BOOLEAN
    /\ engineForceFlipped \in BOOLEAN
    /\ oldCompactionRun \in BOOLEAN
    /\ oldCanCancelComp \in BOOLEAN
    /\ oldWriterActive \in BOOLEAN
    /\ newWriterActive \in BOOLEAN
    /\ spillDiskUnits \in 0..3
    /\ spillFdLeaked \in BOOLEAN
    /\ upgradedLiveFile \in {"LIVE", "DELETED_CORRUPTED"}
    /\ finalCommitLate \in BOOLEAN
    /\ zombieThreads \in 0..1

Init ==
    /\ systemState = "RUNNING"
    /\ engineStopIssued = FALSE
    /\ engineInterrupted = FALSE
    /\ engineForceFlipped = FALSE
    /\ oldCompactionRun = TRUE
    /\ oldCanCancelComp = TRUE
    /\ oldWriterActive = TRUE
    /\ newWriterActive = FALSE
    /\ spillDiskUnits = 1
    /\ spillFdLeaked = FALSE
    /\ upgradedLiveFile = "LIVE"
    /\ finalCommitLate = FALSE
    /\ zombieThreads = 0

\* ===========================================================================
\* CASCADE 2: Single-Bucket Unbounded Spill (Paimon 1.3.2 ignores max-disk-size!)
\* ===========================================================================

HotBucketSpills ==
    /\ Enable("CASCADE2_SPILL_DISK_EXHAUST")
    /\ systemState = "RUNNING"
    /\ oldWriterActive
    /\ spillDiskUnits < 3
    /\ IF Mode = "CURRENT" THEN
           \* Paimon 1.3.2 BinaryExternalSortBuffer.write() ignores write-buffer-spill.max-disk-size (2)!
           \* Disk reaches 3 (FULL) -> ChannelWriterOutputView.closeAndDelete() leaks FD & masks IOE!
           /\ spillDiskUnits' = spillDiskUnits + 1
           /\ spillFdLeaked' = IF spillDiskUnits + 1 = 3 THEN TRUE ELSE spillFdLeaked
       ELSE
           \* FIXED: Connector enforces bounded flush threshold / spill budget before disk full (<= 2)
           /\ spillDiskUnits < 2
           /\ spillDiskUnits' = spillDiskUnits + 1
           /\ UNCHANGED spillFdLeaked
    /\ UNCHANGED <<systemState, engineStopIssued, engineInterrupted, engineForceFlipped,
                   oldCompactionRun, oldCanCancelComp, oldWriterActive, newWriterActive,
                   upgradedLiveFile, finalCommitLate, zombieThreads>>

\* ===========================================================================
\* CASCADE 1: Tapdata Engine Stop + Interrupt + F5 + 60s Force Flip + Split-Brain
\* ===========================================================================

EngineIssuesStop ==
    /\ systemState = "RUNNING"
    /\ ~engineStopIssued
    /\ engineStopIssued' = TRUE
    /\ systemState' = "STOPPING"
    /\ UNCHANGED <<engineInterrupted, engineForceFlipped, oldCompactionRun, oldCanCancelComp,
                   oldWriterActive, newWriterActive, spillDiskUnits, spillFdLeaked,
                   upgradedLiveFile, finalCommitLate, zombieThreads>>

EngineInterruptsOnStop ==
    /\ Enable("CASCADE1_SPLIT_BRAIN")
    /\ systemState = "STOPPING"
    /\ ~engineInterrupted
    /\ engineInterrupted' = TRUE
    \* CURRENT: recordCloseFailureAndFence() forces closeForStop(false) -> F5 loses ability to cancel compaction!
    \* FIXED  : Unified cancel token preserves ability to cancel compaction even after interrupt!
    /\ oldCanCancelComp' = IF Mode = "CURRENT" THEN FALSE ELSE TRUE
    /\ UNCHANGED <<systemState, engineStopIssued, engineForceFlipped, oldCompactionRun,
                   oldWriterActive, newWriterActive, spillDiskUnits, spillFdLeaked,
                   upgradedLiveFile, finalCommitLate, zombieThreads>>

ConnectorCancelsAndTerminatesCompaction ==
    /\ systemState = "STOPPING"
    /\ oldCompactionRun = TRUE
    /\ oldCanCancelComp = TRUE
    /\ oldCompactionRun' = FALSE
    \* CURRENT (async-file-write=true): cancelling compaction can strand detached AsyncPositionOutputStream thread!
    \* FIXED   (async-file-write=false): zero detached async writer threads!
    /\ zombieThreads' = IF Mode = "CURRENT" /\ Enable("CASCADE1_SPLIT_BRAIN") THEN 1 ELSE 0
    /\ UNCHANGED <<systemState, engineStopIssued, engineInterrupted, engineForceFlipped,
                   oldCanCancelComp, oldWriterActive, newWriterActive, spillDiskUnits,
                   spillFdLeaked, upgradedLiveFile, finalCommitLate>>

\* TapdataTaskScheduler.forceStoppingTask() (60s < 180s connector stopTimeoutSeconds!)
Engine60sForceStoppingFlipsMongo ==
    /\ Enable("CASCADE1_SPLIT_BRAIN")
    /\ systemState = "STOPPING"
    /\ oldCompactionRun = TRUE
    /\ ~oldCanCancelComp     \* Connector stuck waiting because F5 cannot cancel compaction!
    /\ ~engineForceFlipped
    /\ engineForceFlipped' = TRUE
    /\ UNCHANGED <<systemState, engineStopIssued, engineInterrupted, oldCompactionRun,
                   oldCanCancelComp, oldWriterActive, newWriterActive, spillDiskUnits,
                   spillFdLeaked, upgradedLiveFile, finalCommitLate, zombieThreads>>

\* Task restarts in new ClassLoader while old writer still holds physical table T
EngineRestartsTaskInNewCL ==
    /\ Enable("CASCADE1_SPLIT_BRAIN")
    /\ engineForceFlipped = TRUE
    /\ ~newWriterActive
    /\ IF Mode = "CURRENT" THEN
           \* Per-CL static ACTIVE_PHYSICAL_TABLE_OWNERS is blind to old CL -> SPLIT-BRAIN!
           /\ newWriterActive' = TRUE
           /\ systemState' = "CORRUPTED"
       ELSE
           \* Cross-CL OS-backed physical owner fence blocks new writer until old exits!
           UNCHANGED <<newWriterActive, systemState>>
    /\ UNCHANGED <<engineStopIssued, engineInterrupted, engineForceFlipped, oldCompactionRun,
                   oldCanCancelComp, oldWriterActive, spillDiskUnits, spillFdLeaked,
                   upgradedLiveFile, finalCommitLate, zombieThreads>>

\* ===========================================================================
\* CASCADE 3: Late admitFinalCommit Rejection + FileStoreCommitImpl.abort() Trap
\* ===========================================================================

FinalCommitRejectedLate ==
    /\ Enable("CASCADE3_ABORT_CORRUPTION")
    /\ systemState = "STOPPING"
    /\ oldCompactionRun = FALSE
    /\ ~finalCommitLate
    /\ finalCommitLate' = TRUE
    \* CURRENT hazard if abort() invoked directly on FileStoreCommitImpl.abort(messages):
    \*   deletes compactAfter without excluding compactBefore -> deletes upgraded live file!
    \* FIXED: selective orphan cleanup strictly computes (compactAfter \ compactBefore)!
    /\ upgradedLiveFile' = IF Mode = "CURRENT" THEN "DELETED_CORRUPTED" ELSE "LIVE"
    /\ systemState' = IF Mode = "CURRENT" THEN "CORRUPTED" ELSE systemState
    /\ UNCHANGED <<engineStopIssued, engineInterrupted, engineForceFlipped, oldCompactionRun,
                   oldCanCancelComp, oldWriterActive, newWriterActive, spillDiskUnits,
                   spillFdLeaked, zombieThreads>>

\* ===========================================================================
\* CLEAN / FENCED SAFE TERMINATION
\* ===========================================================================

ConnectorFinishStop ==
    /\ systemState = "STOPPING"
    /\ oldCompactionRun = FALSE
    /\ oldWriterActive' = FALSE
    /\ spillDiskUnits' = IF spillFdLeaked THEN spillDiskUnits ELSE 0
    /\ systemState' = IF engineInterrupted \/ spillFdLeaked THEN "STOPPED_FENCED_SAFE" ELSE "STOPPED_CLEAN"
    /\ UNCHANGED <<engineStopIssued, engineInterrupted, engineForceFlipped, oldCompactionRun,
                   oldCanCancelComp, newWriterActive, spillFdLeaked, upgradedLiveFile,
                   finalCommitLate, zombieThreads>>

Next ==
    \/ HotBucketSpills
    \/ EngineIssuesStop
    \/ EngineInterruptsOnStop
    \/ ConnectorCancelsAndTerminatesCompaction
    \/ Engine60sForceStoppingFlipsMongo
    \/ EngineRestartsTaskInNewCL
    \/ FinalCommitRejectedLate
    \/ ConnectorFinishStop

\* Weak fairness on progress actions for Liveness verification in FIXED mode
FairSpec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(EngineIssuesStop)
    /\ WF_vars(ConnectorCancelsAndTerminatesCompaction)
    /\ WF_vars(ConnectorFinishStop)

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* FORMAL SAFETY INVARIANTS & TEMPORAL LIVENESS PROPERTIES
\* ===========================================================================

\* Safety 1 (Cascade 1): No split-brain concurrent writers on same physical Paimon table!
InvNoSplitBrainWriters ==
    ~(oldWriterActive /\ newWriterActive)

\* Safety 2 (Cascade 1): Zero zombie detached threads after stop completes!
InvNoZombieThreadsOnStop ==
    (systemState \in {"STOPPED_CLEAN", "STOPPED_FENCED_SAFE"}) => (zombieThreads = 0)

\* Safety 3 (Cascade 2): Spill disk usage respects configured bound & zero FD leaks!
InvBoundedSpillNoFdLeak ==
    spillDiskUnits <= 2 /\ ~spillFdLeaked

\* Safety 4 (Cascade 3): Committed upgraded data files in compactBefore are NEVER deleted!
InvNoUpgradedFileCorruption ==
    upgradedLiveFile = "LIVE"

AllSafetyInvariants ==
    /\ TypeOK
    /\ InvNoSplitBrainWriters
    /\ InvNoZombieThreadsOnStop
    /\ InvBoundedSpillNoFdLeak
    /\ InvNoUpgradedFileCorruption

\* Temporal Liveness Property (verified in FIXED mode under FairSpec):
\* Every STOP issued by Tapdata PDK Engine MUST eventually terminate cleanly or safely fenced
\* with zero zombie threads, zero split-brain, and zero leaked spill disk!
EventualSafeTermination ==
    [](engineStopIssued => <>(systemState \in {"STOPPED_CLEAN", "STOPPED_FENCED_SAFE"}
                              /\ zombieThreads = 0
                              /\ ~newWriterActive
                              /\ spillDiskUnits = 0))

=======================================================================================
