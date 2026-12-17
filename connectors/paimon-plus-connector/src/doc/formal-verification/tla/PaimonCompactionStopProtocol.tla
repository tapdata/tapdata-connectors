------------------------- MODULE PaimonCompactionStopProtocol -------------------------
(*
 * Formal TLA+ Specification of Compaction Execution, Controlled STOP Cancellation,
 * PaimonTableWriteContext.closeForStop, PaimonCompactionExecutor, PaimonNativeCommitterClose,
 * and Apache Paimon 1.3.2 AsyncPositionOutputStream / MergeTreeWriter / TableCommitImpl Coupling.
 *
 * Baseline Sources Verified:
 *   - Connector HEAD: ba86ff004 (connectors/paimon-plus-connector)
 *     * PaimonCompactionExecutor.java   (cancelForStop:50-64, submit:89-141, onlyExpectedInterruption:188-200,
 *                                        GuardedFuture:207-258)
 *     * PaimonTableWriteContext.java    (closeForStop:354-494)
 *     * PaimonStopController.java       (beginFinal:135-150, pollCancellation:152-164, admitFinalCommit:166-175)
 *     * PaimonNativeCommitterClose.java (close:29-53)
 *   - Apache Paimon 1.3.2 (release-1.3.2):
 *     * AsyncPositionOutputStream.java  (doWork:83-106, close:199-229)  [async-file-write = true BY DEFAULT!]
 *     * SingleFileWriter.java           (abort:152-162)
 *     * CompactFutureManager.java       (cancelCompaction:34-40, innerGetCompactionResult:47-63)
 *     * AbstractFileStoreWrite.java     (prepareCommit:238-256, close:303-317)
 *     * MergeTreeWriter.java            (compactNotCompleted:270-273, close:343-381)
 *     * TableCommitImpl.java            (close:398-401)
 *
 * Modes:
 *   Mode = "CURRENT" : Exact current implementation on HEAD ba86ff004 + Paimon 1.3.2.
 *                      TLC mechanically produces minimal counterexamples for:
 *                        - F2   : GuardedFuture.cancelForStop() volatile double-read NPE on state.runner.
 *                        - F3   : onlyExpectedInterruption() rejects wrapped RuntimeException(InterruptedException)
 *                                 turning normal STOP cancellation into hard controlFailure.
 *                        - F4   : cancelOwner vs in-flight native compaction IO failure race poisons controlFailure.
 *                        - F5   : closeForStop(false) has attempt == null -> can NEVER cancel background compaction
 *                                 until 180s stopTimeoutSeconds expires -> FAILED_RETAINED.
 *                        - F15  : PaimonNativeCommitterClose loops unboundedly when stopController is not started.
 *                        - P132 : Paimon 1.3.2 default async-file-write=true -> interrupt on compaction thread causes
 *                                 AsyncPositionOutputStream.close() putEvent(EndEvent) to fail on interrupted thread
 *                                 (swallowed by closeQuietly) -> detached AsyncOutputStream thread spins FOREVER
 *                                 while PaimonCompactionExecutor.isTerminated() falsely reports TRUE!
 *   Mode = "FIXED"   : Connector-scoped fixes (zero Tapdata kernel modifications):
 *                        - Capture local Thread r = state.runner before null check (fixes F2)
 *                        - Accept interruption anywhere in cause chain + atomic cancel/outcome guard (fixes F3, F4)
 *                        - Unified StopCancelToken allowing closeForStop(false) to cancel compaction (fixes F5)
 *                        - Force async-file-write=false (or overwrite AsyncPositionOutputStream) (fixes P132 zombie)
 *                        - Bounded deadline in PaimonNativeCommitterClose even when stopController not started (fixes F15)
 *)

EXTENDS Naturals

CONSTANTS
    Mode,                   \* "CURRENT" or "FIXED"
    EnableNonFinalClose,    \* BOOLEAN: allow closeForStop(false) (DDL drain / error / Table 2..N)
    EnableAsyncMaintain,    \* BOOLEAN: allow ASYNC snapshot.expire.execution-mode on committer
    EnableNativeIoFailRace  \* BOOLEAN: allow compaction task to throw native IO error concurrently with cancel

VARIABLES
    finalizeMode,           \* BOOLEAN: TRUE = closeForStop(true), FALSE = closeForStop(false)
    stopStarted,            \* BOOLEAN: stopController.isStarted()
    ctxPc,                  \* PaimonTableWriteContext.closeForStop phase
    attemptState,           \* "NONE" | "PREPARING" | "COMMIT_ADMITTED" | "CANCEL_REQUESTED" | "TERMINATED"
    taskPc,                 \* Compaction worker task state
    runnerField,            \* "NULL" | "WORKER" (volatile Thread runner, cleared outside controlLock!)
    cancelReadStep,         \* "IDLE" | "READ_NON_NULL" (models 2-read TOCTOU at PaimonCompactionExecutor:220)
    cancelNpeHit,           \* TRUE iff F2 NPE occurred
    cancelOwnerSet,         \* TRUE iff state.cancelOwner != null
    cancelIssued,           \* TRUE iff super.cancel(true) / interrupt delivered to worker
    controlFailure,         \* "NONE" | "FALSE_WRAPPED_INTERRUPT" | "FALSE_NATIVE_RACE" | "TRUE_FAULT"
    asyncOutThread,         \* "IDLE" | "WRITING" | "CLOSED_CLEAN" | "ZOMBIE_SPINNING"
    committerState,         \* "OPEN" | "CLOSING" | "HUNG_UNBOUNDED" | "CLOSED"
    spillClosed,            \* TRUE iff ioManager.close() + spill release executed
    budget,                 \* "OK" | "FINAL_EXPIRED" | "TOTAL_EXPIRED"
    nonFinalBlockedToTotal  \* TRUE iff F5 forced closeForStop(false) to hit TOTAL_EXPIRED

vars == <<
    finalizeMode, stopStarted, ctxPc, attemptState, taskPc, runnerField,
    cancelReadStep, cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
    asyncOutThread, committerState, spillClosed, budget, nonFinalBlockedToTotal
>>

CtxPcs == {
    "IDLE", "FINAL_PREPARE", "WAIT_COMPACTION", "SYNC_ALL",
    "CLOSE_WRITER", "CLOSE_COMMITTER", "CLOSE_SPILL",
    "DONE_CLEAN", "DONE_DISCARDED", "DONE_FAILED", "DONE_RETAINED"
}

AttemptStates == {"NONE", "PREPARING", "COMMIT_ADMITTED", "CANCEL_REQUESTED", "TERMINATED"}
TaskPcs == {
    "RUNNING", "CATCHING_NATIVE_IO", "INTERRUPTED_WRAPPED", "INTERRUPTED_RAW",
    "DONE_NORMAL", "DONE_CANCELLED", "EXITED"
}
ControlFailures == {"NONE", "FALSE_WRAPPED_INTERRUPT", "FALSE_NATIVE_RACE", "TRUE_FAULT"}
AsyncOutStates == {"IDLE", "WRITING", "CLOSED_CLEAN", "ZOMBIE_SPINNING"}
CommitterStates == {"OPEN", "CLOSING", "HUNG_UNBOUNDED", "CLOSED"}
Budgets == {"OK", "FINAL_EXPIRED", "TOTAL_EXPIRED"}

TypeOK ==
    /\ finalizeMode \in BOOLEAN
    /\ stopStarted \in BOOLEAN
    /\ ctxPc \in CtxPcs
    /\ attemptState \in AttemptStates
    /\ taskPc \in TaskPcs
    /\ runnerField \in {"NULL", "WORKER"}
    /\ cancelReadStep \in {"IDLE", "READ_NON_NULL"}
    /\ cancelNpeHit \in BOOLEAN
    /\ cancelOwnerSet \in BOOLEAN
    /\ cancelIssued \in BOOLEAN
    /\ controlFailure \in ControlFailures
    /\ asyncOutThread \in AsyncOutStates
    /\ committerState \in CommitterStates
    /\ spillClosed \in BOOLEAN
    /\ budget \in Budgets
    /\ nonFinalBlockedToTotal \in BOOLEAN

\* Initial state: a background compaction task is actively running on paimon-compaction-<table>.
\* In CURRENT mode (Paimon 1.3.2 default async-file-write=true), AsyncPositionOutputStream worker is WRITING.
\* In FIXED mode (async-file-write=false or safe overwrite), AsyncPositionOutputStream worker is IDLE.
Init ==
    /\ finalizeMode \in (IF EnableNonFinalClose THEN {TRUE, FALSE} ELSE {TRUE})
    /\ stopStarted = finalizeMode   \* closeForStop(true) starts controller; DDL closeForStop(false) does NOT!
    /\ ctxPc = "IDLE"
    /\ attemptState = "NONE"
    /\ taskPc = "RUNNING"
    /\ runnerField = "WORKER"
    /\ cancelReadStep = "IDLE"
    /\ cancelNpeHit = FALSE
    /\ cancelOwnerSet = FALSE
    /\ cancelIssued = FALSE
    /\ controlFailure = "NONE"
    /\ asyncOutThread = IF Mode = "CURRENT" THEN "WRITING" ELSE "IDLE"
    /\ committerState = "OPEN"
    /\ spillClosed = FALSE
    /\ budget = "OK"
    /\ nonFinalBlockedToTotal = FALSE

\* ===========================================================================
\* PHASE 1: Enter closeForStop(finalizeMode)
\* ===========================================================================

EnterCloseForStop ==
    /\ ctxPc = "IDLE"
    /\ IF finalizeMode THEN
           /\ ctxPc' = "FINAL_PREPARE"
           /\ attemptState' = "PREPARING"
       ELSE
           \* PaimonTableWriteContext.java:375 -> skips beginFinal when finalizeCompaction == false
           /\ ctxPc' = "WAIT_COMPACTION"
           /\ attemptState' = "NONE"
    /\ UNCHANGED <<finalizeMode, stopStarted, taskPc, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* Transition from FINAL_PREPARE into WAIT_COMPACTION once prepareFinalCommit returns or is cancelled
LeaveFinalPrepare ==
    /\ ctxPc = "FINAL_PREPARE"
    /\ ctxPc' = "WAIT_COMPACTION"
    /\ UNCHANGED <<finalizeMode, stopStarted, attemptState, taskPc, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* ===========================================================================
\* PHASE 2: Budget Expiration & Controlled Cancellation (F2, F3, F4, F5)
\* ===========================================================================

FinalBudgetExpires ==
    /\ ctxPc \in {"FINAL_PREPARE", "WAIT_COMPACTION"}
    /\ budget = "OK"
    /\ budget' = "FINAL_EXPIRED"
    /\ IF attemptState = "PREPARING" THEN
           attemptState' = "CANCEL_REQUESTED"
       ELSE
           \* F5 in CURRENT: when attemptState = "NONE" (finalizeMode = FALSE), pollCancellation() returns null!
           \* FIXED: unified cancel token requests cancellation even for non-final close!
           IF Mode = "FIXED" /\ attemptState = "NONE" THEN
               attemptState' = "CANCEL_REQUESTED"
           ELSE
               UNCHANGED attemptState
    /\ UNCHANGED <<finalizeMode, stopStarted, ctxPc, taskPc, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, spillClosed, nonFinalBlockedToTotal>>

\* PaimonCompactionExecutor.java:220 Step 1: check (state.runner != null)
CancelStep1CheckRunner ==
    /\ attemptState = "CANCEL_REQUESTED"
    /\ cancelIssued = FALSE
    /\ cancelNpeHit = FALSE
    /\ cancelReadStep = "IDLE"
    /\ taskPc # "EXITED"
    /\ IF Mode = "CURRENT" THEN
           \* CURRENT performs 2 unsynchronized volatile reads of state.runner!
           IF runnerField = "WORKER" THEN
               /\ cancelReadStep' = "READ_NON_NULL"
               /\ UNCHANGED <<cancelOwnerSet, cancelIssued>>
           ELSE
               \* runner already null -> skips isInterrupted() check, proceeds directly to cancel
               /\ cancelOwnerSet' = TRUE
               /\ cancelIssued' = TRUE
               /\ UNCHANGED cancelReadStep
       ELSE
           \* FIXED captures local reference `Thread r = state.runner;` atomically in one read!
           /\ cancelOwnerSet' = TRUE
           /\ cancelIssued' = TRUE
           /\ UNCHANGED cancelReadStep
    /\ UNCHANGED <<finalizeMode, stopStarted, ctxPc, attemptState, taskPc, runnerField,
                   cancelNpeHit, controlFailure, asyncOutThread, committerState,
                   spillClosed, budget, nonFinalBlockedToTotal>>

\* PaimonCompactionExecutor.java:220 Step 2 (CURRENT only): re-read state.runner.isInterrupted()
\* If worker cleared state.runner = null between Step 1 and Step 2 -> NullPointerException (F2)!
CancelStep2ReadInterrupted ==
    /\ Mode = "CURRENT"
    /\ cancelReadStep = "READ_NON_NULL"
    /\ cancelReadStep' = "IDLE"
    /\ IF runnerField = "NULL" THEN
           /\ cancelNpeHit' = TRUE
           /\ ctxPc' = "DONE_RETAINED"
           /\ UNCHANGED <<cancelOwnerSet, cancelIssued>>
       ELSE
           /\ cancelOwnerSet' = TRUE
           /\ cancelIssued' = TRUE
           /\ UNCHANGED <<cancelNpeHit, ctxPc>>
    /\ UNCHANGED <<finalizeMode, stopStarted, attemptState, taskPc, runnerField,
                   controlFailure, asyncOutThread, committerState, spillClosed,
                   budget, nonFinalBlockedToTotal>>

\* ===========================================================================
\* COMPACTION WORKER & PAIMON 1.3.2 ASYNCPOSITIONOUTPUTSTREAM ACTIONS
\* ===========================================================================

\* Worker finishes normal compaction (before interrupt takes effect)
WorkerFinishNormally ==
    /\ taskPc = "RUNNING"
    /\ taskPc' = "DONE_NORMAL"
    /\ asyncOutThread' = IF asyncOutThread = "WRITING" THEN "CLOSED_CLEAN" ELSE asyncOutThread
    /\ UNCHANGED <<finalizeMode, stopStarted, ctxPc, attemptState, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* Worker throws benign native IO error BEFORE cancelOwner was set, entering catch block (:118)
WorkerEnterNativeIoCatch ==
    /\ EnableNativeIoFailRace
    /\ taskPc = "RUNNING"
    /\ cancelOwnerSet = FALSE
    /\ taskPc' = "CATCHING_NATIVE_IO"
    /\ asyncOutThread' = IF asyncOutThread = "WRITING" THEN "CLOSED_CLEAN" ELSE asyncOutThread
    /\ UNCHANGED <<finalizeMode, stopStarted, ctxPc, attemptState, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* PaimonCompactionExecutor.java:119-128: worker inspects state.cancelOwner inside catch!
\* F4 (CURRENT): If STOP concurrently set cancelOwnerSet = TRUE while worker entered catch on native IO,
\*               onlyExpectedInterruption(nativeIO) is FALSE -> falsely poisons controlFailure!
\* FIXED       : Only classifies interruption/control failures via cause chain & worker-observed interrupt,
\*               treating pre-interrupt native IO errors as discardable NativeCompactionFailure.
WorkerClassifyNativeIoCatch ==
    /\ taskPc = "CATCHING_NATIVE_IO"
    /\ taskPc' = "DONE_CANCELLED"
    /\ IF Mode = "CURRENT" /\ cancelOwnerSet = TRUE THEN
           controlFailure' = "FALSE_NATIVE_RACE"
       ELSE
           UNCHANGED controlFailure
    /\ UNCHANGED <<finalizeMode, stopStarted, ctxPc, attemptState, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, asyncOutThread,
                   committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* Worker receives interrupt from cancelForStop() while writing via Paimon 1.3.2 SingleFileWriter
WorkerHitInterrupt ==
    /\ taskPc = "RUNNING"
    /\ cancelIssued = TRUE
    /\ IF Mode = "CURRENT" THEN
           \* Paimon 1.3.2 AsyncPositionOutputStream:
           \*   1. putEvent(DataEvent) throws InterruptedException -> wrapped in RuntimeException(IE)!
           \*   2. SingleFileWriter.abort() calls closeQuietly(out) on STILL-INTERRUPTED thread ->
           \*      sendEndEvent() fails -> AsyncOutputStream thread spins FOREVER (ZOMBIE_SPINNING)!
           \*   3. PaimonCompactionExecutor.onlyExpectedInterruption() rejects RuntimeException -> F3!
           /\ taskPc' = "INTERRUPTED_WRAPPED"
           /\ asyncOutThread' = "ZOMBIE_SPINNING"
           /\ controlFailure' = "FALSE_WRAPPED_INTERRUPT"
       ELSE
           \* FIXED: async-file-write=false (no detached AsyncOutputStream thread) + cause-chain check accepts wrapped IE
           /\ taskPc' = "INTERRUPTED_RAW"
           /\ UNCHANGED <<asyncOutThread, controlFailure>>
    /\ UNCHANGED <<finalizeMode, stopStarted, ctxPc, attemptState, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, committerState,
                   spillClosed, budget, nonFinalBlockedToTotal>>

\* GuardedFuture.run() finally block (:214): sets state.runner = null OUTSIDE controlLock!
WorkerClearRunner ==
    /\ taskPc \in {"DONE_NORMAL", "DONE_CANCELLED", "INTERRUPTED_WRAPPED", "INTERRUPTED_RAW"}
    /\ runnerField = "WORKER"
    /\ runnerField' = "NULL"
    /\ UNCHANGED <<finalizeMode, stopStarted, ctxPc, attemptState, taskPc, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* Worker completes finally block and exits executor (delegate.isTerminated() becomes TRUE!)
WorkerExitExecutor ==
    /\ taskPc \in {"DONE_NORMAL", "DONE_CANCELLED", "INTERRUPTED_WRAPPED", "INTERRUPTED_RAW"}
    /\ runnerField = "NULL"
    /\ taskPc' = "EXITED"
    /\ UNCHANGED <<finalizeMode, stopStarted, ctxPc, attemptState, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* ===========================================================================
\* PHASE 3: WAIT_COMPACTION -> SYNC_ALL -> CLOSE_WRITER -> CLOSE_COMMITTER -> CLOSE_SPILL
\* ===========================================================================

\* F5: When closeForStop(false) has attemptState == NONE in CURRENT mode,
\* compaction cannot be cancelled; if it does not self-finish, total 180s budget expires -> FAILED_RETAINED!
WaitCompactionHitsTotalTimeout ==
    /\ ctxPc = "WAIT_COMPACTION"
    /\ taskPc = "RUNNING"
    /\ budget = "FINAL_EXPIRED"
    /\ attemptState = "NONE"   \* Only reachable in CURRENT mode with finalizeMode = FALSE!
    /\ budget' = "TOTAL_EXPIRED"
    /\ nonFinalBlockedToTotal' = TRUE
    /\ ctxPc' = "DONE_RETAINED"
    /\ UNCHANGED <<finalizeMode, stopStarted, attemptState, taskPc, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, spillClosed>>

\* Executor reports isTerminated() == TRUE (taskPc = "EXITED") -> proceed to SYNC_ALL
CompactionTerminatedProceed ==
    /\ ctxPc = "WAIT_COMPACTION"
    /\ taskPc = "EXITED"
    /\ ctxPc' = "SYNC_ALL"
    /\ attemptState' = IF attemptState \in {"PREPARING", "CANCEL_REQUESTED"} THEN "TERMINATED" ELSE attemptState
    /\ UNCHANGED <<finalizeMode, stopStarted, taskPc, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* syncAll + auditControlFailure -> CLOSE_WRITER
SyncAllAndCloseWriter ==
    /\ ctxPc = "SYNC_ALL"
    /\ ctxPc' = "CLOSE_COMMITTER"
    /\ UNCHANGED <<finalizeMode, stopStarted, attemptState, taskPc, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, spillClosed, budget, nonFinalBlockedToTotal>>

\* PaimonNativeCommitterClose.java:38-42:
\* F15 (CURRENT): When EnableAsyncMaintain = TRUE and stopStarted = FALSE (DDL/rollback),
\*                scope.check() is a no-op -> while (!executor.isTerminated()) loops unboundedly!
\* FIXED        : Enforces bounded close timeout even when stopController is not started.
CloseCommitter ==
    /\ ctxPc = "CLOSE_COMMITTER"
    /\ IF EnableAsyncMaintain /\ ~stopStarted /\ Mode = "CURRENT" THEN
           /\ committerState' = "HUNG_UNBOUNDED"
           /\ UNCHANGED ctxPc
       ELSE
           /\ committerState' = "CLOSED"
           /\ ctxPc' = "CLOSE_SPILL"
    /\ UNCHANGED <<finalizeMode, stopStarted, attemptState, taskPc, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, spillClosed, budget, nonFinalBlockedToTotal>>

\* CLOSE_SPILL -> Terminal state
CloseSpillAndFinish ==
    /\ ctxPc = "CLOSE_SPILL"
    /\ spillClosed' = TRUE
    /\ ctxPc' = IF controlFailure # "NONE" THEN "DONE_FAILED"
                ELSE IF cancelIssued THEN "DONE_DISCARDED"
                ELSE "DONE_CLEAN"
    /\ UNCHANGED <<finalizeMode, stopStarted, attemptState, taskPc, runnerField, cancelReadStep,
                   cancelNpeHit, cancelOwnerSet, cancelIssued, controlFailure,
                   asyncOutThread, committerState, budget, nonFinalBlockedToTotal>>

Next ==
    \/ EnterCloseForStop
    \/ LeaveFinalPrepare
    \/ FinalBudgetExpires
    \/ CancelStep1CheckRunner
    \/ CancelStep2ReadInterrupted
    \/ WorkerFinishNormally
    \/ WorkerEnterNativeIoCatch
    \/ WorkerClassifyNativeIoCatch
    \/ WorkerHitInterrupt
    \/ WorkerClearRunner
    \/ WorkerExitExecutor
    \/ WaitCompactionHitsTotalTimeout
    \/ CompactionTerminatedProceed
    \/ SyncAllAndCloseWriter
    \/ CloseCommitter
    \/ CloseSpillAndFinish

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* FORMAL SAFETY INVARIANTS
\* ===========================================================================

\* INV-F2: cancelForStop() MUST NEVER dereference a nulled volatile runner (NPE)!
InvNoCancelNPE ==
    ~cancelNpeHit

\* INV-F3: Wrapped interruption from controlled STOP cancellation MUST NOT poison controlFailure!
InvNoFalseWrappedInterruptFailure ==
    controlFailure # "FALSE_WRAPPED_INTERRUPT"

\* INV-F4: Benign native IO failure racing with cancelOwner assignment MUST NOT poison controlFailure!
InvNoFalseNativeRaceFailure ==
    controlFailure # "FALSE_NATIVE_RACE"

InvNoFalseControlFailure ==
    InvNoFalseWrappedInterruptFailure /\ InvNoFalseNativeRaceFailure

\* INV-F5: Non-final closeForStop(false) MUST be able to cancel in-flight compaction!
InvNonFinalCanCancel ==
    ~nonFinalBlockedToTotal

\* INV-P132: When closeForStop closes spill / declares clean stop, zero detached Paimon
\* AsyncPositionOutputStream worker threads may remain spinning as zombies!
InvNoZombieAsyncOutputStream ==
    (ctxPc \in {"CLOSE_SPILL", "DONE_CLEAN", "DONE_DISCARDED", "DONE_FAILED"})
        => (asyncOutThread # "ZOMBIE_SPINNING")

\* INV-F15: PaimonNativeCommitterClose MUST NEVER hang unboundedly when stopController is unstarted!
InvNoUnboundedCommitterWait ==
    committerState # "HUNG_UNBOUNDED"

\* INV-SPILL-SAFE: Spill IOManager is NEVER closed while compaction worker is still executing!
InvSpillNeverClosedWhileCompactionRuns ==
    spillClosed => (taskPc = "EXITED")

AllSafetyInvariants ==
    /\ TypeOK
    /\ InvNoCancelNPE
    /\ InvNoFalseControlFailure
    /\ InvNonFinalCanCancel
    /\ InvNoZombieAsyncOutputStream
    /\ InvNoUnboundedCommitterWait
    /\ InvSpillNeverClosedWhileCompactionRuns

=======================================================================================
