# TLC 2.19 Exhaustive Model Checking Results & Shortest Counterexample Traces

- **Verifier**: Official Leslie Lamport TLA+ Model Checker `TLC Version 2.19` (`tla2tools.jar v1.7.4`, deterministic `-workers 1` BFS for exact shortest counterexample traces)
- **Target Baseline**: `connectors/paimon-plus-connector` @ `ba86ff004` + Apache Paimon `release-1.3.2` (`5c59e6cb01`) + Tapdata PDK Engine contract
- **Reproduction**: `TLA2TOOLS_JAR=/path/to/tla2tools.jar ./verify-all.sh`
- **Total Configurations Checked**: **28** (**24** `CURRENT` bug counterexample proofs + **4** `FIXED` exhaustive 0-violation proofs)

## 1. Summary Matrix

| Configuration | TLA+ Module | Mode | TLC Result | States Generated | Distinct States | Depth / Trace Len |
|---|---|---|---|---:|---:|---:|
| `PaimonCompactionStopProtocol_Current_F15_CommitterHang.cfg` | `PaimonCompactionStopProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoUnboundedCommitterWait` (len=8) | 94 | 60 | 8 |
| `PaimonCompactionStopProtocol_Current_F2_NPE.cfg` | `PaimonCompactionStopProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoCancelNPE` (len=7) | 63 | 37 | 7 |
| `PaimonCompactionStopProtocol_Current_F3_WrappedIE.cfg` | `PaimonCompactionStopProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoFalseWrappedInterruptFailure` (len=6) | 41 | 26 | 6 |
| `PaimonCompactionStopProtocol_Current_F4_NativeRace.cfg` | `PaimonCompactionStopProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoFalseNativeRaceFailure` (len=7) | 109 | 60 | 7 |
| `PaimonCompactionStopProtocol_Current_F5_NonFinalCancel.cfg` | `PaimonCompactionStopProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNonFinalCanCancel` (len=4) | 17 | 15 | 4 |
| `PaimonCompactionStopProtocol_Current_P132_AsyncOutZombie.cfg` | `PaimonCompactionStopProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoZombieAsyncOutputStream` (len=12) | 99 | 62 | 12 |
| `PaimonCompactionStopProtocol_Fixed.cfg` | `PaimonCompactionStopProtocol.tla` | FIXED (PROOF) | 0 violations (All Safety + Liveness) | 185 | 107 | 12 |
| `PaimonConnectorLifecycle_Current_C1.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvNoPoisonedHalfBatchCommit` (len=5) | 8 | 8 | 5 |
| `PaimonConnectorLifecycle_Current_C2.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvCleanStopNoSchedulerRace` (len=6) | 9 | 9 | 6 |
| `PaimonConnectorLifecycle_Current_C4.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvNoCatalogUseAfterClose` (len=6) | 14 | 10 | 6 |
| `PaimonConnectorLifecycle_Current_C5.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvPreCloseRetainShutsDownScheduler` (len=3) | 4 | 4 | 3 |
| `PaimonConnectorLifecycle_Current_C6.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvNoOrphanPreflightScope` (len=2) | 2 | 2 | 2 |
| `PaimonConnectorLifecycle_Current_CL.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvSinglePhysicalOwnerAcrossCL` (len=2) | 2 | 2 | 2 |
| `PaimonConnectorLifecycle_Current_H1.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvNoStuckCloseWorker` (len=4) | 6 | 6 | 4 |
| `PaimonConnectorLifecycle_Current_H2.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvDynamicGuardExclusive` (len=4) | 7 | 7 | 4 |
| `PaimonConnectorLifecycle_Current_H3.cfg` | `PaimonConnectorLifecycle.tla` | CURRENT (BUG PROVED) | Violates `InvNoStrandedHeartbeat` (len=3) | 4 | 4 | 3 |
| `PaimonConnectorLifecycle_Fixed.cfg` | `PaimonConnectorLifecycle.tla` | FIXED (PROOF) | 0 violations (All Safety + Liveness) | 907 | 250 | 11 |
| `PaimonEndToEndComposition_Current_Cascade1_SplitBrain.cfg` | `PaimonEndToEndComposition.tla` | CURRENT (BUG PROVED) | Violates `InvNoSplitBrainWriters` (len=5) | 8 | 8 | 5 |
| `PaimonEndToEndComposition_Current_Cascade1_Zombie.cfg` | `PaimonEndToEndComposition.tla` | CURRENT (BUG PROVED) | Violates `InvNoZombieThreadsOnStop` (len=4) | 7 | 7 | 4 |
| `PaimonEndToEndComposition_Current_Cascade2.cfg` | `PaimonEndToEndComposition.tla` | CURRENT (BUG PROVED) | Violates `InvBoundedSpillNoFdLeak` (len=3) | 4 | 4 | 3 |
| `PaimonEndToEndComposition_Current_Cascade3.cfg` | `PaimonEndToEndComposition.tla` | CURRENT (BUG PROVED) | Violates `InvNoUpgradedFileCorruption` (len=4) | 4 | 4 | 4 |
| `PaimonEndToEndComposition_Fixed.cfg` | `PaimonEndToEndComposition.tla` | FIXED (PROOF) | 0 violations (All Safety + Liveness) | 26 | 18 | 6 |
| `PaimonSpillLeaseProtocol_Current_F1_Race.cfg` | `PaimonSpillLeaseProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoLocklessActiveSpill` (len=11) | 88 | 64 | 11 |
| `PaimonSpillLeaseProtocol_Current_F1b_PermanentLeak.cfg` | `PaimonSpillLeaseProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoPermanentUnreclaimableLeak` (len=13) | 108 | 81 | 13 |
| `PaimonSpillLeaseProtocol_Current_F6_Symlink.cfg` | `PaimonSpillLeaseProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoSymlinkReclaimBlindSpot` (len=10) | 17 | 16 | 10 |
| `PaimonSpillLeaseProtocol_Current_F8_INV02.cfg` | `PaimonSpillLeaseProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvStrongRefWhileUnretired` (len=8) | 36 | 30 | 8 |
| `PaimonSpillLeaseProtocol_Current_P132_Resurrection.cfg` | `PaimonSpillLeaseProtocol.tla` | CURRENT (BUG PROVED) | Violates `InvNoPostCloseIoDirResurrection` (len=10) | 81 | 56 | 10 |
| `PaimonSpillLeaseProtocol_Fixed.cfg` | `PaimonSpillLeaseProtocol.tla` | FIXED (PROOF) | 0 violations (All Safety + Liveness) | 109 | 64 | 16 |

## 2. Mechanically Discovered Shortest Counterexample Traces (`Mode = "CURRENT"`)

Every trace below is the **mathematically shortest BFS counterexample** produced by TLC 2.19 from `Init` to a state violating the target safety invariant.

### Trace 01: `PaimonCompactionStopProtocol_Current_F15_CommitterHang.cfg` — Violates `InvNoUnboundedCommitterWait` (8 states)

- **Action Sequence**: `1:Initial -> 2:EnterCloseForStop -> 3:WorkerFinishNormally -> 4:WorkerClearRunner -> 5:WorkerExitExecutor -> 6:CompactionTerminatedProceed -> 7:SyncAllAndCloseWriter -> 8:CloseCommitter`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "IDLE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 2: <EnterCloseForStop line 136, col 5 to line 146, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 3: <WorkerFinishNormally line 227, col 5 to line 232, col 80 of module PaimonCompactionStopProtocol>
/\ taskPc = "DONE_NORMAL"
/\ runnerField = "WORKER"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 4: <WorkerClearRunner line 284, col 5 to line 289, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "DONE_NORMAL"
/\ runnerField = "NULL"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 5: <WorkerExitExecutor line 293, col 5 to line 298, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "EXITED"
/\ runnerField = "NULL"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 6: <CompactionTerminatedProceed line 320, col 5 to line 326, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "EXITED"
/\ runnerField = "NULL"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "SYNC_ALL"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 7: <SyncAllAndCloseWriter line 330, col 5 to line 334, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "EXITED"
/\ runnerField = "NULL"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "CLOSE_COMMITTER"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 8: <CloseCommitter line 341, col 5 to line 350, col 80 of module PaimonCompactionStopProtocol>
/\ taskPc = "EXITED"
/\ runnerField = "NULL"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "HUNG_UNBOUNDED"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "CLOSE_COMMITTER"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

94 states generated, 60 distinct states found, 11 states left on queue.
The depth of the complete state graph search is 8.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 3 and the 95th percentile is 2).
```
</details>

### Trace 02: `PaimonCompactionStopProtocol_Current_F2_NPE.cfg` — Violates `InvNoCancelNPE` (7 states)

- **Action Sequence**: `1:Initial -> 2:EnterCloseForStop -> 3:FinalBudgetExpires -> 4:CancelStep1CheckRunner -> 5:WorkerFinishNormally -> 6:WorkerClearRunner -> 7:CancelStep2ReadInterrupted`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "IDLE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 2: <EnterCloseForStop line 136, col 5 to line 146, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "PREPARING"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 3: <FinalBudgetExpires line 161, col 5 to line 175, col 88 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 4: <CancelStep1CheckRunner line 179, col 5 to line 201, col 64 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "READ_NON_NULL"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 5: <WorkerFinishNormally line 227, col 5 to line 232, col 80 of module PaimonCompactionStopProtocol>
/\ taskPc = "DONE_NORMAL"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "READ_NON_NULL"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 6: <WorkerClearRunner line 284, col 5 to line 289, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "DONE_NORMAL"
/\ runnerField = "NULL"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "READ_NON_NULL"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 7: <CancelStep2ReadInterrupted line 206, col 5 to line 219, col 51 of module PaimonCompactionStopProtocol>
/\ taskPc = "DONE_NORMAL"
/\ runnerField = "NULL"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = TRUE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "DONE_RETAINED"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

63 states generated, 37 distinct states found, 9 states left on queue.
The depth of the complete state graph search is 7.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 3 and the 95th percentile is 2).
```
</details>

### Trace 03: `PaimonCompactionStopProtocol_Current_F3_WrappedIE.cfg` — Violates `InvNoFalseWrappedInterruptFailure` (6 states)

- **Action Sequence**: `1:Initial -> 2:EnterCloseForStop -> 3:FinalBudgetExpires -> 4:CancelStep1CheckRunner -> 5:CancelStep2ReadInterrupted -> 6:WorkerHitInterrupt`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "IDLE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 2: <EnterCloseForStop line 136, col 5 to line 146, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "PREPARING"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 3: <FinalBudgetExpires line 161, col 5 to line 175, col 88 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 4: <CancelStep1CheckRunner line 179, col 5 to line 201, col 64 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "READ_NON_NULL"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 5: <CancelStep2ReadInterrupted line 206, col 5 to line 219, col 51 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 6: <WorkerHitInterrupt line 263, col 5 to line 280, col 64 of module PaimonCompactionStopProtocol>
/\ taskPc = "INTERRUPTED_WRAPPED"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "FALSE_WRAPPED_INTERRUPT"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "ZOMBIE_SPINNING"
/\ nonFinalBlockedToTotal = FALSE

41 states generated, 26 distinct states found, 8 states left on queue.
The depth of the complete state graph search is 6.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 3 and the 95th percentile is 3).
```
</details>

### Trace 04: `PaimonCompactionStopProtocol_Current_F4_NativeRace.cfg` — Violates `InvNoFalseNativeRaceFailure` (7 states)

- **Action Sequence**: `1:Initial -> 2:EnterCloseForStop -> 3:FinalBudgetExpires -> 4:CancelStep1CheckRunner -> 5:WorkerEnterNativeIoCatch -> 6:CancelStep2ReadInterrupted -> 7:WorkerClassifyNativeIoCatch`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "IDLE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 2: <EnterCloseForStop line 136, col 5 to line 146, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "PREPARING"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 3: <FinalBudgetExpires line 161, col 5 to line 175, col 88 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 4: <CancelStep1CheckRunner line 179, col 5 to line 201, col 64 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "READ_NON_NULL"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 5: <WorkerEnterNativeIoCatch line 236, col 5 to line 243, col 80 of module PaimonCompactionStopProtocol>
/\ taskPc = "CATCHING_NATIVE_IO"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "READ_NON_NULL"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 6: <CancelStep2ReadInterrupted line 206, col 5 to line 219, col 51 of module PaimonCompactionStopProtocol>
/\ taskPc = "CATCHING_NATIVE_IO"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

State 7: <WorkerClassifyNativeIoCatch line 251, col 5 to line 259, col 80 of module PaimonCompactionStopProtocol>
/\ taskPc = "DONE_CANCELLED"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "FALSE_NATIVE_RACE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "CLOSED_CLEAN"
/\ nonFinalBlockedToTotal = FALSE

109 states generated, 60 distinct states found, 16 states left on queue.
The depth of the complete state graph search is 7.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 4 and the 95th percentile is 3).
```
</details>

### Trace 05: `PaimonCompactionStopProtocol_Current_F5_NonFinalCancel.cfg` — Violates `InvNonFinalCanCancel` (4 states)

- **Action Sequence**: `1:Initial -> 2:EnterCloseForStop -> 3:FinalBudgetExpires -> 4:WaitCompactionHitsTotalTimeout`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "IDLE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 2: <EnterCloseForStop line 136, col 5 to line 146, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 3: <FinalBudgetExpires line 161, col 5 to line 175, col 88 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 4: <WaitCompactionHitsTotalTimeout line 307, col 5 to line 316, col 64 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = FALSE
/\ attemptState = "NONE"
/\ budget = "TOTAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = FALSE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "DONE_RETAINED"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = TRUE

17 states generated, 15 distinct states found, 7 states left on queue.
The depth of the complete state graph search is 4.
The average outdegree of the complete state graph is 2 (minimum is 1, the maximum 3 and the 95th percentile is 3).
```
</details>

### Trace 06: `PaimonCompactionStopProtocol_Current_P132_AsyncOutZombie.cfg` — Violates `InvNoZombieAsyncOutputStream` (12 states)

- **Action Sequence**: `1:Initial -> 2:EnterCloseForStop -> 3:LeaveFinalPrepare -> 4:FinalBudgetExpires -> 5:CancelStep1CheckRunner -> 6:CancelStep2ReadInterrupted -> 7:WorkerHitInterrupt -> 8:WorkerClearRunner -> 9:WorkerExitExecutor -> 10:CompactionTerminatedProceed -> 11:SyncAllAndCloseWriter -> 12:CloseCommitter`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "NONE"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "IDLE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 2: <EnterCloseForStop line 136, col 5 to line 146, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "PREPARING"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "FINAL_PREPARE"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 3: <LeaveFinalPrepare line 150, col 5 to line 154, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "PREPARING"
/\ budget = "OK"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 4: <FinalBudgetExpires line 161, col 5 to line 175, col 88 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 5: <CancelStep1CheckRunner line 179, col 5 to line 201, col 64 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = FALSE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = FALSE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "READ_NON_NULL"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 6: <CancelStep2ReadInterrupted line 206, col 5 to line 219, col 51 of module PaimonCompactionStopProtocol>
/\ taskPc = "RUNNING"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "NONE"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "WRITING"
/\ nonFinalBlockedToTotal = FALSE

State 7: <WorkerHitInterrupt line 263, col 5 to line 280, col 64 of module PaimonCompactionStopProtocol>
/\ taskPc = "INTERRUPTED_WRAPPED"
/\ runnerField = "WORKER"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "FALSE_WRAPPED_INTERRUPT"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "ZOMBIE_SPINNING"
/\ nonFinalBlockedToTotal = FALSE

State 8: <WorkerClearRunner line 284, col 5 to line 289, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "INTERRUPTED_WRAPPED"
/\ runnerField = "NULL"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "FALSE_WRAPPED_INTERRUPT"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "ZOMBIE_SPINNING"
/\ nonFinalBlockedToTotal = FALSE

State 9: <WorkerExitExecutor line 293, col 5 to line 298, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "EXITED"
/\ runnerField = "NULL"
/\ finalizeMode = TRUE
/\ attemptState = "CANCEL_REQUESTED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "FALSE_WRAPPED_INTERRUPT"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "WAIT_COMPACTION"
/\ asyncOutThread = "ZOMBIE_SPINNING"
/\ nonFinalBlockedToTotal = FALSE

State 10: <CompactionTerminatedProceed line 320, col 5 to line 326, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "EXITED"
/\ runnerField = "NULL"
/\ finalizeMode = TRUE
/\ attemptState = "TERMINATED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "FALSE_WRAPPED_INTERRUPT"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "SYNC_ALL"
/\ asyncOutThread = "ZOMBIE_SPINNING"
/\ nonFinalBlockedToTotal = FALSE

State 11: <SyncAllAndCloseWriter line 330, col 5 to line 334, col 96 of module PaimonCompactionStopProtocol>
/\ taskPc = "EXITED"
/\ runnerField = "NULL"
/\ finalizeMode = TRUE
/\ attemptState = "TERMINATED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "OPEN"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "FALSE_WRAPPED_INTERRUPT"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "CLOSE_COMMITTER"
/\ asyncOutThread = "ZOMBIE_SPINNING"
/\ nonFinalBlockedToTotal = FALSE

State 12: <CloseCommitter line 341, col 5 to line 350, col 80 of module PaimonCompactionStopProtocol>
/\ taskPc = "EXITED"
/\ runnerField = "NULL"
/\ finalizeMode = TRUE
/\ attemptState = "TERMINATED"
/\ budget = "FINAL_EXPIRED"
/\ cancelIssued = TRUE
/\ stopStarted = TRUE
/\ spillClosed = FALSE
/\ committerState = "CLOSED"
/\ cancelOwnerSet = TRUE
/\ cancelNpeHit = FALSE
/\ controlFailure = "FALSE_WRAPPED_INTERRUPT"
/\ cancelReadStep = "IDLE"
/\ ctxPc = "CLOSE_SPILL"
/\ asyncOutThread = "ZOMBIE_SPINNING"
/\ nonFinalBlockedToTotal = FALSE

99 states generated, 62 distinct states found, 3 states left on queue.
The depth of the complete state graph search is 12.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 3 and the 95th percentile is 2).
```
</details>

### Trace 07: `PaimonConnectorLifecycle_Current_C1.cfg` — Violates `InvNoPoisonedHalfBatchCommit` (5 states)

- **Action Sequence**: `1:Initial -> 2:WriteMidBatchConvertFails -> 3:CloseStartOperation -> 4:CloseWorkerBeginAndQuiesce -> 5:CloseWorkerDrain`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <WriteMidBatchConvertFails line 149, col 5 to line 166, col 75 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "MID_BATCH_CONVERT"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "FAILED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = TRUE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 3: <CloseStartOperation line 394, col 5 to line 412, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "MID_BATCH_CONVERT"
/\ closeWorkerPc = "SPAWNED"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "FAILED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = TRUE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 4: <CloseWorkerBeginAndQuiesce line 416, col 5 to line 442, col 97 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "MID_BATCH_CONVERT"
/\ closeWorkerPc = "DRAINING"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "FAILED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = TRUE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 5: <CloseWorkerDrain line 446, col 5 to line 467, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 0
/\ stickyFailure = "MID_BATCH_CONVERT"
/\ closeWorkerPc = "CLEANUP"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "FAILED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = TRUE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = TRUE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

8 states generated, 8 distinct states found, 1 states left on queue.
The depth of the complete state graph search is 5.
The average outdegree of the complete state graph is 1 (minimum is 1, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 08: `PaimonConnectorLifecycle_Current_C2.cfg` — Violates `InvCleanStopNoSchedulerRace` (6 states)

- **Action Sequence**: `1:Initial -> 2:CloseStartOperation -> 3:SchedulerTickDuringStopWindow -> 4:CloseWorkerBeginAndQuiesce -> 5:CloseWorkerDrain -> 6:CloseWorkerCleanupAndFinish`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <CloseStartOperation line 394, col 5 to line 412, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "SPAWNED"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 3: <SchedulerTickDuringStopWindow line 174, col 5 to line 193, col 97 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "SCHEDULER_STOP_RACE"
/\ closeWorkerPc = "SPAWNED"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "FAILED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 4: <CloseWorkerBeginAndQuiesce line 416, col 5 to line 442, col 97 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "SCHEDULER_STOP_RACE"
/\ closeWorkerPc = "DRAINING"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "FAILED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 5: <CloseWorkerDrain line 446, col 5 to line 467, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 0
/\ stickyFailure = "SCHEDULER_STOP_RACE"
/\ closeWorkerPc = "CLEANUP"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "FAILED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 6: <CloseWorkerCleanupAndFinish line 471, col 5 to line 492, col 61 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 0
/\ stickyFailure = "SCHEDULER_STOP_RACE"
/\ closeWorkerPc = "DONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = FALSE
/\ streamReadActive = FALSE
/\ stopFinished = TRUE
/\ lifecycle = "CLOSED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "FAILED_SCHEDULER_RACE"
/\ catalogOpen = FALSE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

9 states generated, 9 distinct states found, 1 states left on queue.
The depth of the complete state graph search is 6.
The average outdegree of the complete state graph is 1 (minimum is 1, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 09: `PaimonConnectorLifecycle_Current_C4.cfg` — Violates `InvNoCatalogUseAfterClose` (6 states)

- **Action Sequence**: `1:Initial -> 2:StreamReadStart -> 3:CloseStartOperation -> 4:CloseWorkerBeginAndQuiesce -> 5:CloseWorkerDrain -> 6:CloseWorkerCleanupAndFinish`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <StreamReadStart line 201, col 5 to line 214, col 82 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = TRUE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 3: <CloseStartOperation line 394, col 5 to line 412, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "SPAWNED"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = TRUE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 4: <CloseWorkerBeginAndQuiesce line 416, col 5 to line 442, col 97 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "DRAINING"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = TRUE
/\ stopFinished = FALSE
/\ lifecycle = "STOPPING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 5: <CloseWorkerDrain line 446, col 5 to line 467, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 0
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "CLEANUP"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = TRUE
/\ stopFinished = FALSE
/\ lifecycle = "STOPPING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 6: <CloseWorkerCleanupAndFinish line 471, col 5 to line 492, col 61 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 0
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "DONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = FALSE
/\ streamReadActive = TRUE
/\ stopFinished = TRUE
/\ lifecycle = "CLOSED"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "CLEAN"
/\ catalogOpen = FALSE
/\ catalogUseAfterClose = TRUE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

14 states generated, 10 distinct states found, 1 states left on queue.
The depth of the complete state graph search is 6.
The average outdegree of the complete state graph is 1 (minimum is 1, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 10: `PaimonConnectorLifecycle_Current_C5.cfg` — Violates `InvPreCloseRetainShutsDownScheduler` (3 states)

- **Action Sequence**: `1:Initial -> 2:PreCloseRetainOccurs -> 3:CloseStartOperation`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <PreCloseRetainOccurs line 232, col 5 to line 245, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "PRE_RETAIN"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = TRUE
/\ lifecycle = "RUNNING"
/\ stopFrozen = TRUE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 3: <CloseStartOperation line 394, col 5 to line 412, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "PRE_RETAIN"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = TRUE
/\ lifecycle = "RUNNING"
/\ stopFrozen = TRUE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "FAILED_RETAINED"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

4 states generated, 4 distinct states found, 1 states left on queue.
The depth of the complete state graph search is 3.
The average outdegree of the complete state graph is 2 (minimum is 2, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 11: `PaimonConnectorLifecycle_Current_C6.cfg` — Violates `InvNoOrphanPreflightScope` (2 states)

- **Action Sequence**: `1:Initial -> 2:PreflightPreTryFailure`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <PreflightPreTryFailure line 253, col 5 to line 264, col 97 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = TRUE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

2 states generated, 2 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 2.
```
</details>

### Trace 12: `PaimonConnectorLifecycle_Current_CL.cfg` — Violates `InvSinglePhysicalOwnerAcrossCL` (2 states)

- **Action Sequence**: `1:Initial -> 2:ClassLoader2AcquiresSameTable`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <ClassLoader2AcquiresSameTable line 372, col 5 to line 385, col 83 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = TRUE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

2 states generated, 2 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 2.
```
</details>

### Trace 13: `PaimonConnectorLifecycle_Current_H1.cfg` — Violates `InvNoStuckCloseWorker` (4 states)

- **Action Sequence**: `1:Initial -> 2:IngressHangs -> 3:CloseStartOperation -> 4:CloseWorkerBeginAndQuiesce`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <IngressHangs line 272, col 5 to line 283, col 69 of module PaimonConnectorLifecycle>
/\ activeIngress = 1
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = TRUE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 3: <CloseStartOperation line 394, col 5 to line 412, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 1
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "SPAWNED"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = TRUE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 4: <CloseWorkerBeginAndQuiesce line 416, col 5 to line 442, col 97 of module PaimonConnectorLifecycle>
/\ activeIngress = 1
/\ bufferedRows = 1
/\ stickyFailure = "TIMEOUT"
/\ closeWorkerPc = "STUCK_QUIESCENCE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = TRUE
/\ lifecycle = "STOPPING"
/\ stopFrozen = TRUE
/\ poisonedInBuffer = FALSE
/\ stopStarted = TRUE
/\ stopOutcome = "FAILED_RETAINED"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "SHUTDOWN"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = TRUE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

6 states generated, 6 distinct states found, 1 states left on queue.
The depth of the complete state graph search is 4.
The average outdegree of the complete state graph is 1 (minimum is 1, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 14: `PaimonConnectorLifecycle_Current_H2.cfg` — Violates `InvDynamicGuardExclusive` (4 states)

- **Action Sequence**: `1:Initial -> 2:DynamicWriter1EntersGuard -> 3:DdlRemovesDynamicGuard -> 4:DynamicWriter2EntersGuard`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <DynamicWriter1EntersGuard line 291, col 5 to line 303, col 47 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = TRUE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = TRUE
/\ dynamicWritersActive = 1

State 3: <DdlRemovesDynamicGuard line 306, col 5 to line 316, col 75 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = TRUE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 1

State 4: <DynamicWriter2EntersGuard line 319, col 5 to line 331, col 75 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = TRUE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = TRUE
/\ dynamicWritersActive = 2

7 states generated, 7 distinct states found, 2 states left on queue.
The depth of the complete state graph search is 4.
The average outdegree of the complete state graph is 2 (minimum is 1, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 15: `PaimonConnectorLifecycle_Current_H3.cfg` — Violates `InvNoStrandedHeartbeat` (3 states)

- **Action Sequence**: `1:Initial -> 2:HeartbeatArrives -> 3:AfterInitialSyncCommits`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "EMPTY"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 2: <HeartbeatArrives line 339, col 5 to line 348, col 97 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 1
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "PENDING"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

State 3: <AfterInitialSyncCommits line 351, col 5 to line 364, col 75 of module PaimonConnectorLifecycle>
/\ activeIngress = 0
/\ bufferedRows = 0
/\ stickyFailure = "NONE"
/\ closeWorkerPc = "NONE"
/\ writer1WaitingOnLock = FALSE
/\ preflightScopeLeaked = FALSE
/\ heartbeatLane = "IN_FLIGHT_STRANDED"
/\ cl1OwnsTable = TRUE
/\ streamReadActive = FALSE
/\ stopFinished = FALSE
/\ lifecycle = "RUNNING"
/\ stopFrozen = FALSE
/\ poisonedInBuffer = FALSE
/\ stopStarted = FALSE
/\ stopOutcome = "NONE"
/\ catalogOpen = TRUE
/\ catalogUseAfterClose = FALSE
/\ schedulerState = "POOL_RUNNING"
/\ ctxFailed = FALSE
/\ committedPoisonedData = FALSE
/\ cl2OwnsTable = FALSE
/\ ingressHung = FALSE
/\ guardMapPresent = FALSE
/\ dynamicWritersActive = 0

4 states generated, 4 distinct states found, 1 states left on queue.
The depth of the complete state graph search is 3.
The average outdegree of the complete state graph is 2 (minimum is 2, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 16: `PaimonEndToEndComposition_Current_Cascade1_SplitBrain.cfg` — Violates `InvNoSplitBrainWriters` (5 states)

- **Action Sequence**: `1:Initial -> 2:EngineIssuesStop -> 3:EngineInterruptsOnStop -> 4:Engine60sForceStoppingFlipsMongo -> 5:EngineRestartsTaskInNewCL`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "RUNNING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = FALSE
/\ spillDiskUnits = 1

State 2: <EngineIssuesStop line 123, col 5 to line 129, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "STOPPING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

State 3: <EngineInterruptsOnStop line 132, col 5 to line 141, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = TRUE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "STOPPING"
/\ oldCanCancelComp = FALSE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

State 4: <Engine60sForceStoppingFlipsMongo line 157, col 5 to line 165, col 84 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = TRUE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = TRUE
/\ spillFdLeaked = FALSE
/\ systemState = "STOPPING"
/\ oldCanCancelComp = FALSE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

State 5: <EngineRestartsTaskInNewCL line 169, col 5 to line 181, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = TRUE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = TRUE
/\ engineForceFlipped = TRUE
/\ spillFdLeaked = FALSE
/\ systemState = "CORRUPTED"
/\ oldCanCancelComp = FALSE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

8 states generated, 8 distinct states found, 2 states left on queue.
The depth of the complete state graph search is 5.
The average outdegree of the complete state graph is 2 (minimum is 1, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 17: `PaimonEndToEndComposition_Current_Cascade1_Zombie.cfg` — Violates `InvNoZombieThreadsOnStop` (4 states)

- **Action Sequence**: `1:Initial -> 2:EngineIssuesStop -> 3:ConnectorCancelsAndTerminatesCompaction -> 4:ConnectorFinishStop`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "RUNNING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = FALSE
/\ spillDiskUnits = 1

State 2: <EngineIssuesStop line 123, col 5 to line 129, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "STOPPING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

State 3: <ConnectorCancelsAndTerminatesCompaction line 144, col 5 to line 153, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 1
/\ oldCompactionRun = FALSE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "STOPPING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

State 4: <ConnectorFinishStop line 207, col 5 to line 214, col 51 of module PaimonEndToEndComposition>
/\ oldWriterActive = FALSE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 1
/\ oldCompactionRun = FALSE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "STOPPED_CLEAN"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 0

7 states generated, 7 distinct states found, 2 states left on queue.
The depth of the complete state graph search is 4.
The average outdegree of the complete state graph is 1 (minimum is 1, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 18: `PaimonEndToEndComposition_Current_Cascade2.cfg` — Violates `InvBoundedSpillNoFdLeak` (3 states)

- **Action Sequence**: `1:Initial -> 2:HotBucketSpills -> 3:HotBucketSpills`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "RUNNING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = FALSE
/\ spillDiskUnits = 1

State 2: <HotBucketSpills line 100, col 5 to line 116, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "RUNNING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = FALSE
/\ spillDiskUnits = 2

State 3: <HotBucketSpills line 100, col 5 to line 116, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = TRUE
/\ systemState = "RUNNING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = FALSE
/\ spillDiskUnits = 3

4 states generated, 4 distinct states found, 1 states left on queue.
The depth of the complete state graph search is 3.
The average outdegree of the complete state graph is 2 (minimum is 2, the maximum 2 and the 95th percentile is 2).
```
</details>

### Trace 19: `PaimonEndToEndComposition_Current_Cascade3.cfg` — Violates `InvNoUpgradedFileCorruption` (4 states)

- **Action Sequence**: `1:Initial -> 2:EngineIssuesStop -> 3:ConnectorCancelsAndTerminatesCompaction -> 4:FinalCommitRejectedLate`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "RUNNING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = FALSE
/\ spillDiskUnits = 1

State 2: <EngineIssuesStop line 123, col 5 to line 129, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = TRUE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "STOPPING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

State 3: <ConnectorCancelsAndTerminatesCompaction line 144, col 5 to line 153, col 69 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = FALSE
/\ zombieThreads = 0
/\ oldCompactionRun = FALSE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "STOPPING"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "LIVE"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

State 4: <FinalCommitRejectedLate line 188, col 5 to line 200, col 49 of module PaimonEndToEndComposition>
/\ oldWriterActive = TRUE
/\ engineInterrupted = FALSE
/\ finalCommitLate = TRUE
/\ zombieThreads = 0
/\ oldCompactionRun = FALSE
/\ newWriterActive = FALSE
/\ engineForceFlipped = FALSE
/\ spillFdLeaked = FALSE
/\ systemState = "CORRUPTED"
/\ oldCanCancelComp = TRUE
/\ upgradedLiveFile = "DELETED_CORRUPTED"
/\ engineStopIssued = TRUE
/\ spillDiskUnits = 1

4 states generated, 4 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 4.
The average outdegree of the complete state graph is 1 (minimum is 1, the maximum 1 and the 95th percentile is 1).
```
</details>

### Trace 20: `PaimonSpillLeaseProtocol_Current_F1_Race.cfg` — Violates `InvNoLocklessActiveSpill` (11 states)

- **Action Sequence**: `1:Initial -> 2:OwnerCreateLeaseDir -> 3:OwnerCreateLockFile -> 4:ReclaimerReadAttrs -> 5:ReclaimerOpenLockFile -> 6:ReclaimerTryLock -> 7:ReclaimerDeleteIo -> 8:ReclaimerUnlinkLock -> 9:ReclaimerCloseChannel -> 10:OwnerTryLock -> 11:OwnerCreateIoDir`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IDLE"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = FALSE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 2: <OwnerCreateLeaseDir line 128, col 5 to line 138, col 63 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "DIR_CREATED"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 3: <OwnerCreateLockFile line 142, col 5 to line 149, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 4: <ReclaimerReadAttrs line 353, col 5 to line 370, col 79 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "ATTRS_READ"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 5: <ReclaimerOpenLockFile line 374, col 5 to line 380, col 80 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 1
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "OPENED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 6: <ReclaimerTryLock line 384, col 5 to line 392, col 78 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 1
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "LOCKED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = TRUE

State 7: <ReclaimerDeleteIo line 396, col 5 to line 404, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 1
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IO_DELETED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = TRUE

State 8: <ReclaimerUnlinkLock line 408, col 5 to line 414, col 79 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 1
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "UNLINKED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = TRUE

State 9: <ReclaimerCloseChannel line 418, col 5 to line 424, col 62 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "CHANNEL_CLOSED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 10: <OwnerTryLock line 155, col 5 to line 180, col 74 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "CHANNEL_CLOSED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 11: <OwnerCreateIoDir line 185, col 5 to line 196, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IO_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "CHANNEL_CLOSED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

88 states generated, 64 distinct states found, 10 states left on queue.
The depth of the complete state graph search is 11.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 4 and the 95th percentile is 3).
```
</details>

### Trace 21: `PaimonSpillLeaseProtocol_Current_F1b_PermanentLeak.cfg` — Violates `InvNoPermanentUnreclaimableLeak` (13 states)

- **Action Sequence**: `1:Initial -> 2:OwnerCreateLeaseDir -> 3:OwnerCreateLockFile -> 4:ReclaimerReadAttrs -> 5:ReclaimerOpenLockFile -> 6:ReclaimerTryLock -> 7:ReclaimerDeleteIo -> 8:ReclaimerUnlinkLock -> 9:ReclaimerCloseChannel -> 10:OwnerTryLock -> 11:OwnerCreateIoDir -> 12:ReclaimerRmdirLease -> 13:ReclaimerReadAttrs`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IDLE"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = FALSE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 2: <OwnerCreateLeaseDir line 128, col 5 to line 138, col 63 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "DIR_CREATED"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 3: <OwnerCreateLockFile line 142, col 5 to line 149, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 4: <ReclaimerReadAttrs line 353, col 5 to line 370, col 79 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "ATTRS_READ"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 5: <ReclaimerOpenLockFile line 374, col 5 to line 380, col 80 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 1
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "OPENED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 6: <ReclaimerTryLock line 384, col 5 to line 392, col 78 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 1
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "LOCKED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = TRUE

State 7: <ReclaimerDeleteIo line 396, col 5 to line 404, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 1
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IO_DELETED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = TRUE

State 8: <ReclaimerUnlinkLock line 408, col 5 to line 414, col 79 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 1
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "UNLINKED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = TRUE

State 9: <ReclaimerCloseChannel line 418, col 5 to line 424, col 62 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "CHANNEL_CLOSED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 10: <OwnerTryLock line 155, col 5 to line 180, col 74 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "CHANNEL_CLOSED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 11: <OwnerCreateIoDir line 185, col 5 to line 196, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IO_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "CHANNEL_CLOSED"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 12: <ReclaimerRmdirLease line 428, col 5 to line 434, col 79 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IO_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 13: <ReclaimerReadAttrs line 353, col 5 to line 370, col 79 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IO_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "DONE_KEPT_NO_LOCK"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

108 states generated, 81 distinct states found, 7 states left on queue.
The depth of the complete state graph search is 13.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 4 and the 95th percentile is 3).
```
</details>

### Trace 22: `PaimonSpillLeaseProtocol_Current_F6_Symlink.cfg` — Violates `InvNoSymlinkReclaimBlindSpot` (10 states)

- **Action Sequence**: `1:Initial -> 2:OwnerCreateLeaseDir -> 3:OwnerCreateLockFile -> 4:OwnerTryLock -> 5:OwnerCreateIoDir -> 6:OwnerStartIoManagerBuild -> 7:OwnerActivateIoManager -> 8:OwnerSpillData -> 9:OwnerCrash -> 10:ReclaimerSkipSymlinkRoot`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IDLE"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = FALSE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 2: <OwnerCreateLeaseDir line 128, col 5 to line 138, col 63 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "DIR_CREATED"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 3: <OwnerCreateLockFile line 142, col 5 to line 149, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 4: <OwnerTryLock line 155, col 5 to line 180, col 74 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 5: <OwnerCreateIoDir line 185, col 5 to line 196, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "IO_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 6: <OwnerStartIoManagerBuild line 201, col 5 to line 205, col 92 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "IOMGR_BUILDING"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 7: <OwnerActivateIoManager line 209, col 5 to line 215, col 51 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "CREATED_UNINIT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "ACTIVE"
/\ ownerStrongRef = "OWNERS_MAP"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 8: <OwnerSpillData line 244, col 5 to line 252, col 51 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "INIT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = TRUE
/\ ownerPc = "ACTIVE"
/\ ownerStrongRef = "OWNERS_MAP"
/\ ownerInode = 1
/\ diskPaimonIoDir = "LIVE"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 9: <OwnerCrash line 326, col 5 to line 333, col 95 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "INIT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = TRUE
/\ ownerPc = "CRASHED"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "LIVE"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 10: <ReclaimerSkipSymlinkRoot line 341, col 5 to line 349, col 96 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "INIT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = TRUE
/\ ownerPc = "CRASHED"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "LIVE"
/\ diskIoDir = TRUE
/\ reclaimerPc = "DONE_SKIPPED_SYMLINK"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

17 states generated, 16 distinct states found, 2 states left on queue.
The depth of the complete state graph search is 10.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 3 and the 95th percentile is 3).
```
</details>

### Trace 23: `PaimonSpillLeaseProtocol_Current_F8_INV02.cfg` — Violates `InvStrongRefWhileUnretired` (8 states)

- **Action Sequence**: `1:Initial -> 2:OwnerCreateLeaseDir -> 3:OwnerCreateLockFile -> 4:OwnerTryLock -> 5:OwnerCreateIoDir -> 6:OwnerStartIoManagerBuild -> 7:OwnerIoManagerBuildFails -> 8:OwnerRollbackRetireFails`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IDLE"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = FALSE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 2: <OwnerCreateLeaseDir line 128, col 5 to line 138, col 63 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "DIR_CREATED"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 3: <OwnerCreateLockFile line 142, col 5 to line 149, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 4: <OwnerTryLock line 155, col 5 to line 180, col 74 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 5: <OwnerCreateIoDir line 185, col 5 to line 196, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "IO_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 6: <OwnerStartIoManagerBuild line 201, col 5 to line 205, col 92 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "IOMGR_BUILDING"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 7: <OwnerIoManagerBuildFails line 219, col 5 to line 224, col 92 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "ROLLBACK_RETIRING"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 8: <OwnerRollbackRetireFails line 231, col 5 to line 240, col 63 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "FAILED_ROLLED_BACK"
/\ ownerStrongRef = "GC_ELIGIBLE"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

36 states generated, 30 distinct states found, 10 states left on queue.
The depth of the complete state graph search is 8.
The average outdegree of the complete state graph is 2 (minimum is 0, the maximum 4 and the 95th percentile is 4).
```
</details>

### Trace 24: `PaimonSpillLeaseProtocol_Current_P132_Resurrection.cfg` — Violates `InvNoPostCloseIoDirResurrection` (10 states)

- **Action Sequence**: `1:Initial -> 2:OwnerCreateLeaseDir -> 3:OwnerCreateLockFile -> 4:OwnerTryLock -> 5:OwnerCreateIoDir -> 6:OwnerStartIoManagerBuild -> 7:OwnerActivateIoManager -> 8:ZombieAcquiresIoMgrRef -> 9:OwnerCloseIoManager -> 10:ZombieCallsCreateChannelAfterClose`

<details>
<summary>Full Verbatim TLC 2.19 Counterexample State Trace</summary>

```tla
State 1: <Initial predicate>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "IDLE"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = FALSE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 2: <OwnerCreateLeaseDir line 128, col 5 to line 138, col 63 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 0
/\ diskHasSpillData = FALSE
/\ ownerPc = "DIR_CREATED"
/\ ownerStrongRef = "NONE"
/\ ownerInode = 0
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 3: <OwnerCreateLockFile line 142, col 5 to line 149, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = FALSE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKFILE_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 4: <OwnerTryLock line 155, col 5 to line 180, col 74 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "LOCKED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = FALSE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 5: <OwnerCreateIoDir line 185, col 5 to line 196, col 45 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "IO_CREATED"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 6: <OwnerStartIoManagerBuild line 201, col 5 to line 205, col 92 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "ABSENT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "IOMGR_BUILDING"
/\ ownerStrongRef = "LOCAL_VAR"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 7: <OwnerActivateIoManager line 209, col 5 to line 215, col 51 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "CREATED_UNINIT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "ACTIVE"
/\ ownerStrongRef = "OWNERS_MAP"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

State 8: <ZombieAcquiresIoMgrRef line 256, col 5 to line 262, col 95 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "CREATED_UNINIT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "ACTIVE"
/\ ownerStrongRef = "OWNERS_MAP"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = TRUE
/\ reclaimerHasLock = FALSE

State 9: <OwnerCloseIoManager line 266, col 5 to line 285, col 33 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "CLOSED_UNINIT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = FALSE
/\ ownerPc = "CLOSING_IOMGR"
/\ ownerStrongRef = "OWNERS_MAP"
/\ ownerInode = 1
/\ diskPaimonIoDir = "ABSENT"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = TRUE
/\ reclaimerHasLock = FALSE

State 10: <ZombieCallsCreateChannelAfterClose line 289, col 5 to line 299, col 49 of module PaimonSpillLeaseProtocol>
/\ reclaimerInode = 0
/\ ioMgrState = "CLOSED_UNINIT"
/\ ownerHasLock = TRUE
/\ diskLockInode = 1
/\ diskHasSpillData = TRUE
/\ ownerPc = "CLOSING_IOMGR"
/\ ownerStrongRef = "OWNERS_MAP"
/\ ownerInode = 1
/\ diskPaimonIoDir = "RESURRECTED_ORPHAN"
/\ diskIoDir = TRUE
/\ reclaimerPc = "IDLE"
/\ diskLeaseVisible = TRUE
/\ ownerStaging = FALSE
/\ zombieActive = FALSE
/\ reclaimerHasLock = FALSE

81 states generated, 56 distinct states found, 17 states left on queue.
The depth of the complete state graph search is 10.
The average outdegree of the complete state graph is 1 (minimum is 0, the maximum 5 and the 95th percentile is 4).
```
</details>

