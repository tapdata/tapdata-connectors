------------------------- MODULE PaimonSpillLeaseProtocol -------------------------
(*
 * Formal TLA+ Specification of Tapdata Paimon-Plus Connector Spill Directory,
 * Lease Ownership Isolation, Cross-JVM Reclamation, INV-02 Strong Reference
 * Safety, and Apache Paimon 1.3.2 IOManagerImpl / GlobalIndexAssigner Coupling.
 *
 * Baseline Sources Verified:
 *   - Connector HEAD: ba86ff004 (connectors/paimon-plus-connector)
 *     * PaimonSpillLease.java          (provisionRoot:131-186, retire:288-345, normalizeRoots:189-206)
 *     * PaimonSpillReclaimer.java      (reclaimRoot:114-146, reclaimLeaseExclusively:172-273)
 *     * PaimonSpillDirCleaner.java     (resolveAndCreateIOManager:109-148, releaseAfterClose:299-340)
 *     * PaimonTableWriteContextFactory (create:197-278)
 *     * PaimonService.java             (collectTmpDirRoots:337-348)
 *   - Apache Paimon 1.3.2 (release-1.3.2):
 *     * IOManagerImpl.java             (fileChannelManager:60-72, close:74-78)
 *     * FileChannelManagerImpl.java    (close:125-154)
 *     * GlobalIndexAssigner.java       (open:136-142, close:275-285)
 *
 * Modes:
 *   Mode = "CURRENT" : Exact current implementation on HEAD ba86ff004 + Paimon 1.3.2.
 *                      TLC mechanically produces minimal counterexamples for:
 *                        - F1  : Cross-JVM provision-vs-reclaim race -> lockless active spill dir
 *                                and permanent unreclaimable leak after crash.
 *                        - F6  : Symlinked tmp root skipped by startup reclaimer while writes follow it.
 *                        - F8  : INV-02 violation (unretired FileLock becomes GC-eligible on rollback).
 *                        - P132: IOManagerImpl post-close lazy directory resurrection by zombie thread.
 *   Mode = "FIXED"   : Connector-scoped fixes (zero Tapdata kernel modifications):
 *                        - Staging directory (.staging-<uuid>) + lock + post-lock inode verify + atomic rename
 *                        - scope.retain() when rollback retire() fails (preserves INV-02)
 *                        - collectTmpDirRoots() resolves symlinks via toRealPath() matching normalizeRoots()
 *                        - GuardedIOManager wrapper with synchronized closed fence rejecting post-close createChannel()
 *)

EXTENDS Naturals

CONSTANTS
    Mode,                \* "CURRENT" or "FIXED"
    EnableSymlinkRoot,   \* BOOLEAN: e.g. macOS /tmp -> /private/tmp or symlinked Linux scratch mount
    EnableRollbackFault, \* BOOLEAN: inject failure during IOManager.create() + rollback retire()
    EnableZombieThread   \* BOOLEAN: compaction/writer thread invokes createChannel() after IOManager.close()

VARIABLES
    \* Owner JVM (JVM-A) state
    ownerPc,             \* Lifecycle PC of owner lease/IOManager
    ownerInode,          \* Open FileChannel inode held by owner (0 = none, 1 = inode #1)
    ownerHasLock,        \* TRUE iff POSIX fcntl lock is held by owner on ownerInode
    ownerStrongRef,      \* INV-02 GC reachability of unretired FileLock
    ownerStaging,        \* TRUE iff lease is still under hidden .staging-* name (FIXED mode)

    \* On-disk POSIX filesystem state (shared between JVM-A and JVM-B)
    diskLeaseVisible,    \* TRUE iff directory name matches LEASE_NAME (<tag>-<uuid>)
    diskLockInode,       \* Inode at <lease>/owner.lock (0 = unlinked/absent, 1 = inode #1)
    diskIoDir,           \* TRUE iff <lease>/io exists
    diskHasSpillData,    \* TRUE iff spill .channel files exist inside <lease>/io
    diskPaimonIoDir,     \* Paimon 1.3.2 <lease>/io/paimon-io-<uuid> directory state

    \* Cross-JVM Reclaimer (JVM-B, jvmId-B # jvmId-A) state
    reclaimerPc,         \* Reclaimer execution phase
    reclaimerInode,      \* Open FileChannel inode held by reclaimer (0 = none, 1 = inode #1)
    reclaimerHasLock,    \* TRUE iff POSIX fcntl lock is held by reclaimer on reclaimerInode

    \* Paimon 1.3.2 IOManagerImpl state
    ioMgrState,          \* "ABSENT" | "CREATED_UNINIT" | "INIT" | "CLOSED_UNINIT" | "CLOSED_CLEAN" | "CLOSED_FENCED"
    zombieActive         \* TRUE iff a detached/zombie thread retains ioManager reference

vars == <<
    ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
    diskLeaseVisible, diskLockInode, diskIoDir, diskHasSpillData, diskPaimonIoDir,
    reclaimerPc, reclaimerInode, reclaimerHasLock,
    ioMgrState, zombieActive
>>

OwnerPcs == {
    "IDLE", "DIR_CREATED", "LOCKFILE_CREATED", "LOCKED", "IO_CREATED",
    "IOMGR_BUILDING", "ACTIVE", "CLOSING_IOMGR", "RETIRING",
    "RETIRED", "ROLLBACK_RETIRING", "FAILED_ROLLED_BACK", "FAILED_RETAINED", "CRASHED"
}

StrongRefStates == {"NONE", "LOCAL_VAR", "SCOPE_PINNED", "OWNERS_MAP", "GC_ELIGIBLE"}
PaimonIoDirStates == {"ABSENT", "LIVE", "DELETED", "RESURRECTED_ORPHAN"}
ReclaimerPcs == {
    "IDLE", "ATTRS_READ", "OPENED", "LOCKED", "IO_DELETED",
    "UNLINKED", "CHANNEL_CLOSED", "DONE_RECLAIMED", "DONE_SKIPPED_SYMLINK", "DONE_KEPT_NO_LOCK"
}
IoMgrStates == {"ABSENT", "CREATED_UNINIT", "INIT", "CLOSED_UNINIT", "CLOSED_CLEAN", "CLOSED_FENCED"}

TypeOK ==
    /\ ownerPc \in OwnerPcs
    /\ ownerInode \in {0, 1}
    /\ ownerHasLock \in BOOLEAN
    /\ ownerStrongRef \in StrongRefStates
    /\ ownerStaging \in BOOLEAN
    /\ diskLeaseVisible \in BOOLEAN
    /\ diskLockInode \in {0, 1}
    /\ diskIoDir \in BOOLEAN
    /\ diskHasSpillData \in BOOLEAN
    /\ diskPaimonIoDir \in PaimonIoDirStates
    /\ reclaimerPc \in ReclaimerPcs
    /\ reclaimerInode \in {0, 1}
    /\ reclaimerHasLock \in BOOLEAN
    /\ ioMgrState \in IoMgrStates
    /\ zombieActive \in BOOLEAN

Init ==
    /\ ownerPc = "IDLE"
    /\ ownerInode = 0
    /\ ownerHasLock = FALSE
    /\ ownerStrongRef = "NONE"
    /\ ownerStaging = FALSE
    /\ diskLeaseVisible = FALSE
    /\ diskLockInode = 0
    /\ diskIoDir = FALSE
    /\ diskHasSpillData = FALSE
    /\ diskPaimonIoDir = "ABSENT"
    /\ reclaimerPc = "IDLE"
    /\ reclaimerInode = 0
    /\ reclaimerHasLock = FALSE
    /\ ioMgrState = "ABSENT"
    /\ zombieActive = FALSE

\* ===========================================================================
\* OWNER (JVM-A) ACTIONS: PaimonSpillLease.provisionRoot -> Active -> Retire
\* ===========================================================================

\* PaimonSpillLease.java:144 -> Files.createDirectory(lease)
\* CURRENT creates visible <tag>-<uuid> immediately; FIXED creates hidden .staging-<uuid>.
OwnerCreateLeaseDir ==
    /\ ownerPc = "IDLE"
    /\ ownerPc' = "DIR_CREATED"
    /\ IF Mode = "CURRENT" THEN
           /\ diskLeaseVisible' = TRUE
           /\ ownerStaging' = FALSE
       ELSE
           /\ diskLeaseVisible' = FALSE
           /\ ownerStaging' = TRUE
    /\ UNCHANGED <<ownerInode, ownerHasLock, ownerStrongRef, diskLockInode, diskIoDir,
                   diskHasSpillData, diskPaimonIoDir, reclaimerPc, reclaimerInode,
                   reclaimerHasLock, ioMgrState, zombieActive>>

\* PaimonSpillLease.java:146-147 -> FileChannel.open(owner.lock, CREATE_NEW, WRITE)
OwnerCreateLockFile ==
    /\ ownerPc = "DIR_CREATED"
    /\ ownerPc' = "LOCKFILE_CREATED"
    /\ ownerInode' = 1
    /\ diskLockInode' = 1
    /\ ownerStrongRef' = "LOCAL_VAR"
    /\ UNCHANGED <<ownerHasLock, ownerStaging, diskLeaseVisible, diskIoDir, diskHasSpillData,
                   diskPaimonIoDir, reclaimerPc, reclaimerInode, reclaimerHasLock,
                   ioMgrState, zombieActive>>

\* PaimonSpillLease.java:158 -> channel.tryLock()
\* POSIX fcntl semantics: succeeds whenever no other process holds a lock on ownerInode,
\* EVEN IF diskLockInode = 0 (directory entry already unlinked by cross-JVM reclaimer!).
OwnerTryLock ==
    /\ ownerPc = "LOCKFILE_CREATED"
    /\ ownerInode = 1
    /\ ~(reclaimerHasLock /\ reclaimerInode = ownerInode)
    /\ IF Mode = "CURRENT" THEN
           \* CURRENT omits post-lock path/fileKey re-verification!
           /\ ownerHasLock' = TRUE
           /\ ownerPc' = "LOCKED"
           /\ UNCHANGED <<ownerInode, ownerStrongRef, ownerStaging, diskLeaseVisible,
                          diskLockInode, diskIoDir, diskHasSpillData, diskPaimonIoDir,
                          reclaimerPc, reclaimerInode, reclaimerHasLock, ioMgrState, zombieActive>>
       ELSE
           \* FIXED verifies diskLockInode = ownerInode AFTER acquiring lock; if unlinked, aborts & retries
           IF diskLockInode = ownerInode THEN
               /\ ownerHasLock' = TRUE
               /\ ownerPc' = "LOCKED"
               /\ UNCHANGED <<ownerInode, ownerStrongRef, ownerStaging, diskLeaseVisible,
                              diskLockInode, diskIoDir, diskHasSpillData, diskPaimonIoDir,
                              reclaimerPc, reclaimerInode, reclaimerHasLock, ioMgrState, zombieActive>>
           ELSE
               /\ ownerHasLock' = FALSE
               /\ ownerInode' = 0
               /\ ownerStrongRef' = "NONE"
               /\ ownerPc' = "FAILED_ROLLED_BACK"
               /\ UNCHANGED <<ownerStaging, diskLeaseVisible, diskLockInode, diskIoDir,
                              diskHasSpillData, diskPaimonIoDir, reclaimerPc, reclaimerInode,
                              reclaimerHasLock, ioMgrState, zombieActive>>

\* PaimonSpillLease.java:168 -> Files.createDirectory(provisioned.io)
\* FIXED creates io/ inside hidden staging dir, then atomically renames to visible LEASE_NAME.
OwnerCreateIoDir ==
    /\ ownerPc = "LOCKED"
    /\ ownerHasLock = TRUE
    /\ diskIoDir' = TRUE
    /\ ownerPc' = "IO_CREATED"
    /\ IF Mode = "FIXED" THEN
           /\ diskLeaseVisible' = TRUE
           /\ ownerStaging' = FALSE
       ELSE
           /\ UNCHANGED <<diskLeaseVisible, ownerStaging>>
    /\ UNCHANGED <<ownerInode, ownerHasLock, ownerStrongRef, diskLockInode, diskHasSpillData,
                   diskPaimonIoDir, reclaimerPc, reclaimerInode, reclaimerHasLock,
                   ioMgrState, zombieActive>>

\* PaimonSpillDirCleaner.java:130 -> IOManager.create(lease.ioRoots())
\* Starts IOManager construction (lazyChannelManager is initially null in Paimon 1.3.2!).
OwnerStartIoManagerBuild ==
    /\ ownerPc = "IO_CREATED"
    /\ ownerPc' = "IOMGR_BUILDING"
    /\ UNCHANGED <<ownerInode, ownerHasLock, ownerStrongRef, ownerStaging, diskLeaseVisible,
                   diskLockInode, diskIoDir, diskHasSpillData, diskPaimonIoDir,
                   reclaimerPc, reclaimerInode, reclaimerHasLock, ioMgrState, zombieActive>>

\* Happy path: IOManager created, registered in PaimonSpillDirCleaner.OWNERS (strong ref!)
OwnerActivateIoManager ==
    /\ ownerPc = "IOMGR_BUILDING"
    /\ ownerPc' = "ACTIVE"
    /\ ownerStrongRef' = "OWNERS_MAP"
    /\ ioMgrState' = "CREATED_UNINIT"
    /\ UNCHANGED <<ownerInode, ownerHasLock, ownerStaging, diskLeaseVisible, diskLockInode,
                   diskIoDir, diskHasSpillData, diskPaimonIoDir, reclaimerPc, reclaimerInode,
                   reclaimerHasLock, zombieActive>>

\* Fault path (F8): IOManager.create() throws -> PaimonSpillDirCleaner.java:132-145 rollback!
OwnerIoManagerBuildFails ==
    /\ EnableRollbackFault
    /\ ownerPc = "IOMGR_BUILDING"
    /\ ownerPc' = "ROLLBACK_RETIRING"
    /\ UNCHANGED <<ownerInode, ownerHasLock, ownerStrongRef, ownerStaging, diskLeaseVisible,
                   diskLockInode, diskIoDir, diskHasSpillData, diskPaimonIoDir,
                   reclaimerPc, reclaimerInode, reclaimerHasLock, ioMgrState, zombieActive>>

\* Rollback retire() fails (e.g., I/O error deleting io or releasing lock).
\* CURRENT (F8): PaimonSpillDirCleaner.java:138-140 only calls addSuppressed; Factory:277 calls scope.completed()
\*               leaving unretired FileLock GC-eligible (violates INV-02)!
\* FIXED       : Calls scope.retain(failure) keeping FileLock strongly pinned until JVM exit!
OwnerRollbackRetireFails ==
    /\ ownerPc = "ROLLBACK_RETIRING"
    /\ IF Mode = "CURRENT" THEN
           /\ ownerPc' = "FAILED_ROLLED_BACK"
           /\ ownerStrongRef' = "GC_ELIGIBLE"
       ELSE
           /\ ownerPc' = "FAILED_RETAINED"
           /\ ownerStrongRef' = "SCOPE_PINNED"
    /\ UNCHANGED <<ownerInode, ownerHasLock, ownerStaging, diskLeaseVisible, diskLockInode,
                   diskIoDir, diskHasSpillData, diskPaimonIoDir, reclaimerPc, reclaimerInode,
                   reclaimerHasLock, ioMgrState, zombieActive>>

\* Active writer spills data via IOManagerImpl.createChannel() -> lazily initializes FileChannelManagerImpl
OwnerSpillData ==
    /\ ownerPc = "ACTIVE"
    /\ diskIoDir = TRUE
    /\ ioMgrState \in {"CREATED_UNINIT", "INIT"}
    /\ ioMgrState' = "INIT"
    /\ diskPaimonIoDir' = "LIVE"
    /\ diskHasSpillData' = TRUE
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, diskIoDir, reclaimerPc, reclaimerInode,
                   reclaimerHasLock, zombieActive>>

\* Detached/zombie thread obtains ioManager reference while ACTIVE (e.g. cancelled compaction thread)
ZombieAcquiresIoMgrRef ==
    /\ EnableZombieThread
    /\ ownerPc = "ACTIVE"
    /\ zombieActive = FALSE
    /\ zombieActive' = TRUE
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, diskIoDir, diskHasSpillData,
                   diskPaimonIoDir, reclaimerPc, reclaimerInode, reclaimerHasLock, ioMgrState>>

\* Owner closes IOManager (PaimonTableWriteContext.java:468 -> IOManagerImpl.java:74-78)
OwnerCloseIoManager ==
    /\ ownerPc = "ACTIVE"
    /\ ownerPc' = "CLOSING_IOMGR"
    /\ IF Mode = "CURRENT" THEN
           \* Paimon 1.3.2 IOManagerImpl.close(): if lazyChannelManager == null -> NO-OP, no closed flag!
           IF ioMgrState = "CREATED_UNINIT" THEN
               /\ ioMgrState' = "CLOSED_UNINIT"
               /\ UNCHANGED <<diskPaimonIoDir, diskHasSpillData>>
           ELSE
               /\ ioMgrState' = "CLOSED_CLEAN"
               /\ diskPaimonIoDir' = "DELETED"
               /\ diskHasSpillData' = FALSE
       ELSE
           \* FIXED GuardedIOManager sets synchronized closed flag AND blocks close until zombie drained
           /\ ~zombieActive
           /\ ioMgrState' = "CLOSED_FENCED"
           /\ diskPaimonIoDir' = IF diskPaimonIoDir = "LIVE" THEN "DELETED" ELSE diskPaimonIoDir
           /\ diskHasSpillData' = FALSE
    /\ UNCHANGED <<ownerInode, ownerHasLock, ownerStrongRef, ownerStaging, diskLeaseVisible,
                   diskLockInode, diskIoDir, reclaimerPc, reclaimerInode, reclaimerHasLock,
                   zombieActive>>

\* Paimon 1.3.2 Hazard: Zombie thread calls ioManager.createChannel() AFTER IOManagerImpl.close()!
ZombieCallsCreateChannelAfterClose ==
    /\ EnableZombieThread
    /\ zombieActive = TRUE
    /\ ioMgrState = "CLOSED_UNINIT"
    /\ Mode = "CURRENT"
    /\ diskIoDir = TRUE
    /\ diskPaimonIoDir' = "RESURRECTED_ORPHAN"
    /\ diskHasSpillData' = TRUE
    /\ zombieActive' = FALSE
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, diskIoDir, reclaimerPc, reclaimerInode,
                   reclaimerHasLock, ioMgrState>>

\* Normal zombie exit (allows clean FIXED stop progression)
ZombieExits ==
    /\ zombieActive = TRUE
    /\ zombieActive' = FALSE
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, diskIoDir, diskHasSpillData,
                   diskPaimonIoDir, reclaimerPc, reclaimerInode, reclaimerHasLock, ioMgrState>>

\* Owner retires lease cleanly (PaimonSpillLease.Root.retire:288-345)
OwnerRetireLease ==
    /\ ownerPc = "CLOSING_IOMGR"
    /\ diskPaimonIoDir # "RESURRECTED_ORPHAN"
    /\ ownerPc' = "RETIRED"
    /\ ownerHasLock' = FALSE
    /\ ownerInode' = 0
    /\ ownerStrongRef' = "NONE"
    /\ diskIoDir' = FALSE
    /\ diskHasSpillData' = FALSE
    /\ diskLockInode' = 0
    /\ diskLeaseVisible' = FALSE
    /\ UNCHANGED <<ownerStaging, diskPaimonIoDir, reclaimerPc, reclaimerInode,
                   reclaimerHasLock, ioMgrState, zombieActive>>

\* Owner JVM crashes abruptly (SIGKILL / OOM): OS automatically releases POSIX fcntl lock!
OwnerCrash ==
    /\ ownerPc \in {"ACTIVE", "IO_CREATED"}
    /\ ownerPc' = "CRASHED"
    /\ ownerHasLock' = FALSE
    /\ ownerInode' = 0
    /\ ownerStrongRef' = "NONE"
    /\ zombieActive' = FALSE
    /\ UNCHANGED <<ownerStaging, diskLeaseVisible, diskLockInode, diskIoDir, diskHasSpillData,
                   diskPaimonIoDir, reclaimerPc, reclaimerInode, reclaimerHasLock, ioMgrState>>

\* ===========================================================================
\* CROSS-JVM RECLAIMER (JVM-B) ACTIONS: PaimonSpillReclaimer.java:114-273
\* ===========================================================================

\* F6: PaimonService.collectTmpDirRoots:342 skips root if Files.isSymbolicLink(root) in CURRENT mode!
ReclaimerSkipSymlinkRoot ==
    /\ EnableSymlinkRoot
    /\ Mode = "CURRENT"
    /\ reclaimerPc = "IDLE"
    /\ ownerPc = "CRASHED"
    /\ diskHasSpillData = TRUE
    /\ reclaimerPc' = "DONE_SKIPPED_SYMLINK"
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, diskIoDir, diskHasSpillData,
                   diskPaimonIoDir, reclaimerInode, reclaimerHasLock, ioMgrState, zombieActive>>

\* PaimonSpillReclaimer.java:176 -> readAttributes(lockFile, NOFOLLOW_LINKS)
ReclaimerReadAttrs ==
    /\ reclaimerPc = "IDLE"
    /\ diskLeaseVisible = TRUE
    /\ ~(EnableSymlinkRoot /\ Mode = "CURRENT")
    /\ IF diskLockInode = 1 THEN
           /\ reclaimerPc' = "ATTRS_READ"
           /\ UNCHANGED <<diskLeaseVisible>>
       ELSE
           \* NoSuchFileException on owner.lock -> removeEmptyDirectory(lease)
           \* If io/ exists, rmdir fails with KEPT -> permanently unreclaimable!
           IF diskIoDir = FALSE THEN
               /\ diskLeaseVisible' = FALSE
               /\ reclaimerPc' = "DONE_RECLAIMED"
           ELSE
               /\ reclaimerPc' = "DONE_KEPT_NO_LOCK"
               /\ UNCHANGED <<diskLeaseVisible>>
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLockInode, diskIoDir, diskHasSpillData, diskPaimonIoDir,
                   reclaimerInode, reclaimerHasLock, ioMgrState, zombieActive>>

\* PaimonSpillReclaimer.java:191 -> FileChannel.open(lockFile, READ, WRITE, NOFOLLOW_LINKS)
ReclaimerOpenLockFile ==
    /\ reclaimerPc = "ATTRS_READ"
    /\ diskLockInode = 1
    /\ reclaimerInode' = 1
    /\ reclaimerPc' = "OPENED"
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, diskIoDir, diskHasSpillData,
                   diskPaimonIoDir, reclaimerHasLock, ioMgrState, zombieActive>>

\* PaimonSpillReclaimer.java:237 -> channel.tryLock() + C7 fileKey re-check (:248-259)
ReclaimerTryLock ==
    /\ reclaimerPc = "OPENED"
    /\ reclaimerInode = 1
    /\ ~(ownerHasLock /\ ownerInode = reclaimerInode)
    /\ diskLockInode = reclaimerInode
    /\ reclaimerHasLock' = TRUE
    /\ reclaimerPc' = "LOCKED"
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, diskIoDir, diskHasSpillData,
                   diskPaimonIoDir, reclaimerInode, ioMgrState, zombieActive>>

\* PaimonSpillReclaimer.java:260 -> deleteTreeIfPresent(io)
ReclaimerDeleteIo ==
    /\ reclaimerPc = "LOCKED"
    /\ reclaimerHasLock = TRUE
    /\ diskIoDir' = FALSE
    /\ diskHasSpillData' = FALSE
    /\ diskPaimonIoDir' = IF diskPaimonIoDir = "LIVE" THEN "DELETED" ELSE diskPaimonIoDir
    /\ reclaimerPc' = "IO_DELETED"
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, reclaimerInode, reclaimerHasLock,
                   ioMgrState, zombieActive>>

\* PaimonSpillReclaimer.java:268 -> Files.deleteIfExists(lockFile) (under lock)
ReclaimerUnlinkLock ==
    /\ reclaimerPc = "IO_DELETED"
    /\ reclaimerHasLock = TRUE
    /\ diskLockInode' = 0
    /\ reclaimerPc' = "UNLINKED"
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskIoDir, diskHasSpillData, diskPaimonIoDir,
                   reclaimerInode, reclaimerHasLock, ioMgrState, zombieActive>>

\* PaimonSpillReclaimer.java:204 -> channel.close() (try-with-resources exits, releasing POSIX lock!)
ReclaimerCloseChannel ==
    /\ reclaimerPc = "UNLINKED"
    /\ reclaimerHasLock' = FALSE
    /\ reclaimerInode' = 0
    /\ reclaimerPc' = "CHANNEL_CLOSED"
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLeaseVisible, diskLockInode, diskIoDir, diskHasSpillData,
                   diskPaimonIoDir, ioMgrState, zombieActive>>

\* PaimonSpillReclaimer.java:212 -> removeEmptyDirectory(lease) (separate OS rmdir syscall AFTER unlock!)
ReclaimerRmdirLease ==
    /\ reclaimerPc = "CHANNEL_CLOSED"
    \* rmdir succeeds iff io/ was not created concurrently by Owner after ReclaimerCloseChannel!
    /\ diskLeaseVisible' = IF diskIoDir THEN TRUE ELSE FALSE
    /\ reclaimerPc' = "IDLE"
    /\ UNCHANGED <<ownerPc, ownerInode, ownerHasLock, ownerStrongRef, ownerStaging,
                   diskLockInode, diskIoDir, diskHasSpillData, diskPaimonIoDir,
                   reclaimerInode, reclaimerHasLock, ioMgrState, zombieActive>>

Next ==
    \/ OwnerCreateLeaseDir
    \/ OwnerCreateLockFile
    \/ OwnerTryLock
    \/ OwnerCreateIoDir
    \/ OwnerStartIoManagerBuild
    \/ OwnerActivateIoManager
    \/ OwnerIoManagerBuildFails
    \/ OwnerRollbackRetireFails
    \/ OwnerSpillData
    \/ ZombieAcquiresIoMgrRef
    \/ OwnerCloseIoManager
    \/ ZombieCallsCreateChannelAfterClose
    \/ ZombieExits
    \/ OwnerRetireLease
    \/ OwnerCrash
    \/ ReclaimerSkipSymlinkRoot
    \/ ReclaimerReadAttrs
    \/ ReclaimerOpenLockFile
    \/ ReclaimerTryLock
    \/ ReclaimerDeleteIo
    \/ ReclaimerUnlinkLock
    \/ ReclaimerCloseChannel
    \/ ReclaimerRmdirLease

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* FORMAL SAFETY INVARIANTS
\* ===========================================================================

\* INV-F1: An active/live spill directory with io/ MUST have owner.lock linked on disk!
InvNoLocklessActiveSpill ==
    (ownerPc \in {"IO_CREATED", "IOMGR_BUILDING", "ACTIVE"} /\ diskIoDir) => (diskLockInode = 1)

\* INV-F1b: Reclaimer MUST NEVER encounter a crashed spill dir whose owner.lock is missing while io/ remains!
InvNoPermanentUnreclaimableLeak ==
    reclaimerPc # "DONE_KEPT_NO_LOCK"

\* INV-F6: Startup reclaimer MUST NOT skip symlinked roots containing crashed spill data!
InvNoSymlinkReclaimBlindSpot ==
    reclaimerPc # "DONE_SKIPPED_SYMLINK"

\* INV-F8 (INV-02): An unretired FileLock MUST remain strongly referenced (never GC_ELIGIBLE)!
InvStrongRefWhileUnretired ==
    ownerHasLock => (ownerStrongRef # "GC_ELIGIBLE")

\* INV-P132: After IOManager.close(), no zombie thread may resurrect an untracked paimon-io-* directory!
InvNoPostCloseIoDirResurrection ==
    diskPaimonIoDir # "RESURRECTED_ORPHAN"

\* INV-LIVE: Reclaimer NEVER deletes io/ while owner is ACTIVE with live spill data!
InvNoLiveSpillDeletion ==
    ~(ownerPc = "ACTIVE" /\ reclaimerPc = "IO_DELETED")

AllSafetyInvariants ==
    /\ TypeOK
    /\ InvNoLocklessActiveSpill
    /\ InvNoPermanentUnreclaimableLeak
    /\ InvNoSymlinkReclaimBlindSpot
    /\ InvStrongRefWhileUnretired
    /\ InvNoPostCloseIoDirResurrection
    /\ InvNoLiveSpillDeletion

===================================================================================
