# Apache Paimon 1.3.2 内核深度挖掘：Spill、Compaction 停止与生命周期管控

> **内核基线验证**：本地 `/Users/conradjam/codes/javaProjects/paimon`（`HEAD = 5c59e6cb01`，`release-1.3`）经 `git diff release-1.3.2..HEAD -- paimon-api paimon-common paimon-core` 核验：**零 Java 源码差异**（仅 3 处 `pom.xml` 版本号变更）。以下所有源码路径、方法与行号与 `org.apache.paimon:paimon-*:1.3.2` 完全一致。

---

## 一、Spill、IOManager 与外部缓冲内核陷阱

### 1.1 `IOManagerImpl` & `FileChannelManagerImpl` 隐式状态机与 4 大并发隐患
- **精确源码**：`paimon-core/.../disk/IOManagerImpl.java:60-78`、`FileChannelManagerImpl.java:62-154`、`AbstractFileIOChannel.java:58,93-95`、`paimon-common/.../utils/FileIOUtils.java:239-262,351-364`
- **关键内核事实**：
  1. **纯同步 NIO，无 JVM ShutdownHook**：Paimon 1.3.2 无异步 `IOThread`，全部 Spill 走同步 `FileChannel`；`FileChannelManagerImpl.java:62-64` 虽残留 Flink 注释，但**全仓没有任何 ShutdownHook 注册**——进程异常退出或跳过 `close()` 即永久泄漏 `paimon-io-<UUID>`。
  2. **无 `closed` 标志 + 延迟初始化关闭竞态（已由 TLC `P132_Resurrection` 10 步反例证明）**：
     - `fileChannelManager()` 采用 `synchronized(this)` 懒初始化 `lazyChannelManager`；
     - `close()`（`:74-78`）**未加锁、未置 `closed` 标志、未清空 `lazyChannelManager`**。
     - 若从未溢写过（`lazyChannelManager == null`），`close()` 为空操作；随后任意迟到/僵尸线程调用 `createChannel()` 将**在 `close()` 之后凭空复活一个新的 `paimon-io-<UUID>` 目录且永不被删除**！
  3. **并发 `close()` vs `createChannel()` 抛出 `DirectoryNotEmptyException` 终止清理**：`FileChannelManagerImpl` 不追踪打开的 Channel；若后台线程在 `cleanDirectoryInternal()` 与 `Files.deleteIfExists()` 之间新建文件，`deleteIfExists` 抛 `DirectoryNotEmptyException` 并被包装为 `UncheckedIOException`（`:146-152`），直接中断 `IOManagerImpl.close()`。
  4. **macOS 删除中断陷阱与整型溢出**：`FileIOUtils.guardIfMac()`（`:351-364`）在全局 `DELETE_LOCK` 下对每个递归删除文件执行 `Thread.sleep(1)`，中断标志置位时立刻抛 `IOException("operation interrupted")` 导致半删除；`FileIOChannel.Enumerator`（`:150,165`）使用 `AtomicInteger % paths.length`，累计超过 `2^31` 次溢写后取模变负抛 `ArrayIndexOutOfBoundsException`；`BufferFileWriterImpl.writeBlock()`（`:37`）每写一个 64KB 块就分配一次 `ByteBuffer.allocateDirect(4)` 造成堆外 GC 压力。

### 1.2 `write-buffer-spill.max-disk-size` 在 `write()` 路径完全失效（已由 TLC `Cascade2` 3 步反例证明）
- **精确源码**：
  - `MergeTreeWriter.java:164-174`、`SortBufferWriteBuffer.java:115-126`、`BinaryExternalSortBuffer.java:166-174,194-214`
  - `ExternalBuffer.java:95-129,178`、`MemoryPoolFactory.java:73-93`
- **致命机制**：
  - `BinaryExternalSortBuffer.write()`（`:194-214`）与 `ExternalBuffer.put()`（`:115-129`）在内存满时直接 `spill()` 到磁盘，**完全不检查 `maxDiskSize`** 且恒返回 `true`（仅当单行超过整个内存排序区时才返回 `false`）。
  - `maxDiskSize` **仅**在 `flushMemory()`（`:166-174`）中被检查，而 `flushMemory()` **仅**在*其他* `MemoryOwner` 通过 `MemoryPoolFactory.preemptMemory()` 抢占内存时才被调用！
  - **直接后果**：当单个热桶（或单写入者）开启 `write-buffer-spillable=true` 且绑定 `IOManager` 时，`MergeTreeWriter.write()` 的 `if (!success) flushWriteBuffer(false, false)` 分支**永不可达**——它会无上限写爆本地磁盘，完全无视 `PaimonService.java:808` 写入的 `write-buffer-spill.max-disk-size`！
  - 叠加 `PaimonService.java:830` 写入的 `num-sorted-run.stop-trigger=2147483647`：既关闭了写背压，又把默认 `sort-spill-threshold` 推高至 `Integer.MAX_VALUE`（读合并/Compaction 不再溢写，极易 OOM）。

### 1.3 `ChannelWriterOutputView.closeAndDelete()` 错误掩盖与 FD/文件双重泄漏
- **精确源码**：`ChannelWriterOutputView.java:65-81`、`BinaryExternalSortBuffer.java:268-274`、`AbstractBinaryExternalMerger.java:167-169,187-192`、`MergeSorter.java:119-190`、`SortMergeReaderWithMinHeap.java:102-114`
- **致命机制**：
  - `closeAndDelete()` 先调 `close()`，而 `close()` 在 `writer.close()` **之前**先调 `writeCompressed()` 刷尾块。
  - 当磁盘写满或线程被中断（`ClosedByInterruptException`）进入清理路径时，`close()` 重试 `writeCompressed()` 再次抛 `IOException`（跳过 `writer.close()`）→ `finally` 调 `writer.deleteChannel()` → `AbstractFileIOChannel.deleteChannel()`（`:93-95`）抛 `IllegalStateException("Cannot delete a channel that is open.")`！
  - **三重伤害**：① 覆盖原始 `IOException`；② NIO `FileChannel` FD 泄漏；③ 磁盘溢写文件无法删除。
  - 同类泄漏还存在于 `MergeSorter.spill()`（`finally` 只调 `out.close()` 而非 `closeAndDelete()`）、`MergeSorter.spillMergeSort()` / `mergeSortNoSpill()`（中途失败遗留未打开的 `SpilledReaderSupplier` 磁盘文件）、`SortMergeReaderWithMinHeap.close()`（首个异常中断关闭循环）。
  - **且 `MergeTreeWriter.close()`（`:343-381`）从不调用 `writeBuffer.clear()`**：直接泄漏内存池 `MemorySegment` 与已溢写的 `.channel` 文件直到整个 `IOManager.close()`。

### 1.4 `LookupLevels`、`RocksDB` 与 `GlobalIndexAssigner` 临时目录与并发隐患
- **精确源码**：`LookupLevels.java:89,186-197`、`HashLookupStoreWriter.java:109-112,176-281,304-305`、`KeyValueBuffer.java:97-108,203-237`、`RocksDBStateFactory.java:53-143`、`RocksDBBulkLoader.java:72-73`、`GlobalIndexAssigner.java:136-142,211-233,275-285`
- **核心隐患**：
  1. **越界目录**：`GlobalIndexAssigner` 直接在 `ioManager.tempDirs()` 根目录创建 `rocksdb-<UUID>`（在 `paimon-io-<UUID>` **之外**！），`IOManagerImpl.close()` **不会删除它**。（本连接器通过 `ConfinedTempDirsIOManager` 传 `paimon-io-*` 作为临时目录对其做了有效收口，但在 bootstrap 重复键异常时 `GlobalIndexAssigner.close()` **不清理 `bootstrapKeys`/`sortedIterator`/`bootstrapRecords`**，仍导致打开 FD 泄漏并在 `ioManager.close()` 时从脚下删目录 —— 缺陷 **F9**。）
  2. **先删后关导致文件复活**：`LookupLevels.createLookupFile()`（`:186-191`）在 `catch (IOException)` 中先删 `localFile`，随后 `finally` 调用 `HashLookupStoreWriter.close()`（`:244-280`）重新 `new FileOutputStream(outputFile)` **把刚删的临时文件重新创建在磁盘上并永久泄漏**！
  3. **共享缓存同步淘汰线程安全冲突**：`KeyValueFileStoreWrite` 全桶共享单实例 `lookupFileCache`（`.executor(Runnable::run)` 同步淘汰）与 `CacheManager`，而 `LookupLevels.ownCachedFiles`（`HashSet`）、`BlockCache.blocks`（`HashMap`）、`FileBasedRandomInputView.segments`（`HashMap`）均**无同步保护**，Compaction 线程淘汰桶 B 缓存时与主线程 `Levels.update()`/`LookupLevels.close()` 发生并发修改竞争。
  4. **RocksDB 原生 C++ 句柄泄漏**：`RocksDBStateFactory.close()` 未释放 `DBOptions`、`ColumnFamilyOptions`、`Options`、`ColumnFamilyHandle`；`RocksDBBulkLoader` 每个 SST 新建 `EnvOptions` 且从不关闭。
  5. **内存池饿死 NPE**：空闲 `InMemoryBuffer` 构造即占 1 页但 `memoryOccupancy() == 0`，`MemoryPoolFactory.preemptMemory()` 只选 `> 0` 导致不可抢占并 NPE；`RowBuffer.getBuffer()` 在 `ioManager == null && spillable == true` 时直接构造 `new ExternalBuffer(null, ...)` 触发 NPE。

---

## 二、Compaction 停止、取消与 Close 内核陷阱

### 2.1 全仓零 `Thread.isInterrupted()` 检查 + `cancelCompaction()` 假退出契约
- **精确源码**：`CompactFutureManager.java:34-63`、`MergeTreeWriter.java:270-278,343-381`、`AbstractFileStoreWrite.java:238-317`
- **内核现实**：
  1. `paimon-core` / `paimon-common` / `paimon-api` 全仓**没有任何显式 `Thread.isInterrupted()` / `Thread.interrupted()` 检查**。
  2. `MergeTreeWriter.close()` 调用 `compactManager.cancelCompaction()`（`taskFuture.cancel(true)`）后调用 `sync()`：`FutureTask.get()` 立刻抛 `CancellationException`（被 `CompactFutureManager` 吞掉），**完全不等待 Compaction 工作线程实际退出**！随后紧接执行 `compactManager.close()`（关闭 `LookupLevels`）、`AbstractFileStoreWrite.close()`（`lazyCompactExecutor.shutdownNow()` 无 `awaitTermination`）、`lookupFileCache.invalidateAll()` 与 `ioManager.close()`——工作线程仍在并发读写文件与本地缓存！
  3. **异常级联跳过全部清理**：若某桶 Compaction 在 `close()` 之前已经失败，原生 `MergeTreeWriter.close()` 在第 346 行 `sync()` 直接抛出 `ExecutionException`，**跳过 `compactManager.close()`、跳过全部未提交孤儿文件删除、中断 `AbstractFileStoreWrite.close()` 外层循环、跳过后续所有桶关闭与 `lazyCompactExecutor.shutdownNow()`（线程池永久泄漏）与 `lookupFileCache.invalidateAll()`**！（本连接器通过 `PaimonNativeWriteAccess.syncAll()` 在 `close` 前先消费并借 `CompactFutureManager.java:57` `finally { taskFuture = null; }` 清除失败 Future 对正常路径做了巧妙规避，但若 `syncAll` 前异常中止或未走 `closeForStop` 仍会命中此陷阱。）
  4. **二次 Compaction 提交陷阱（F14）**：`AbstractFileStoreWrite.prepareCommit`（`:238-256`）的 `writerCleanChecker` 调用 `MergeTreeWriter.compactNotCompleted()`（`:270-273`），而后者**内部直接调用 `compactManager.triggerCompaction(false)`**！这意味着 `prepareFinalCommit(true)` 返回空结果后仍可能偷偷提交新一轮 Compaction 任务。

### 2.2 核弹级跨层漏洞：`AsyncPositionOutputStream`（默认开启！）中断死循环 + 线程/FD/S3 分片永久泄漏
- **精确源码**：`CoreOptions.java:1789-1792`（`async-file-write = true` 默认开启）、`AsyncPositionOutputStream.java:37-262`、`SingleFileWriter.java:75-81,125-200`
- **完整死亡链（已由 TLC `P132_AsyncOutZombie` 12 步反例证明）**：
  1. 连接器未配置 `async-file-write=false`，因此 Paimon 1.3.2 所有 Parquet/ORC/Avro 写入默认走 `AsyncPositionOutputStream`，向全局无界静态线程池 `AsyncPositionOutputStream.EXECUTOR_SERVICE` 提交 `AsyncOutputStream-tN` 后台线程，其核心循环为 `while (true) { event = eventQueue.poll(10, SECONDS); ... }`（`:83-106`），**唯一退出条件是收到 `EndEvent` 或 `future.cancel(true)`**。
  2. 当连接器 `PaimonCompactionExecutor.cancelForStop()` 中断 `paimon-compaction-<table>` 线程时：
     - `AsyncPositionOutputStream.putEvent(DataEvent)`（`:224`）在 `eventQueue.put()` 触发 `InterruptedException`，重新置位当前线程中断标志并抛出 `RuntimeException(InterruptedException)`；
     - `SingleFileWriter.writeImpl()`（`:135-138`）捕获后调用 `abort()`（`:152-162`）→ `IOUtils.closeQuietly(out)` → `AsyncPositionOutputStream.close()`（`:199-216`）；
     - **致命瞬间**：在**中断标志仍然为 `true`** 的同一线程上，`close()` 调用 `flushBuffer()` / `sendEndEvent()` → `eventQueue.put(EndEvent)` 立即再次抛 `InterruptedException` → `RuntimeException`！
     - `IOUtils.closeQuietly(out)` **把该异常彻底吞掉**！`EndEvent` 从未入队，`this.future.cancel(true)` 从未调用！
  3. **四重灾难同时爆发**：
     - ① `AsyncOutputStream-tN` 后台线程在 `while (true)` 中**永久空转直至 JVM 退出**（钉死线程与类加载器）；
     - ② 底层 S3A/HDFS/Local `PositionOutputStream.close()` 永不执行，**永久泄漏 OS 文件句柄与 S3 Multipart Upload**；
     - ③ `SingleFileWriter.abort()` 紧接着执行 `fileIO.deleteQuietly(path)`，与尚未退出的 `AsyncOutputStream-tN` 竞态，在 S3 上可能先删后传导致**孤儿文件复活**；
     - ④ 连接器的 `PaimonCompactionExecutor.isTerminated()` 只观测 `paimon-compaction-<table>` 退出就断言“Compaction 物理终止”并关闭 Spill/释放表所有权，**对仍然存活的 `AsyncOutputStream-tN` 处于 100% 盲区**！同时 `RuntimeException(InterruptedException)` 还会撞穿连接器 `onlyExpectedInterruption()`（**F3**）直接让 STOP 失败！

### 2.3 未提交文件与多段 Compaction 孤儿泄漏矩阵
- `MergeTreeCompactTask.doCompact()`（`:82-113`）与 `FileRewriteCompactTask.doCompact()`（`:55-61`）：多 section 循环无 `try/catch` 清理前序已完成 section 的输出文件 → 中途失败/中断必留 S3/HDFS 孤儿文件。
- `AppendOnlyWriter.close()`（`:250-267`）与 `PostponeBucketWriter.close()`（`:239-241`）：**从不删除已 flush 但未提交的 `newFiles` / `files`**。
- `BaseAppendFileStoreWrite.compactRewrite()`（`:186-200`）、`MergeTreeWriter.flushWriteBuffer()`（`:223-235`）、`BufferedSinkWriter.flush()`（`SinkWriter.java:172-196`）：异常时调用 `close()` 而非 `abort()`，导致半写/已滚动文件滞留为孤儿；`KeyValueDataFileWriter` / `RowDataFileWriter` 未覆盖 `abort()` 清理独立 `.index` 文件。

---

## 三、`FileStoreCommitImpl` 与 `TableCommitImpl` 内核陷阱

1. **P0 数据损坏陷阱 — `FileStoreCommitImpl.abort()`（`FileStoreCommitImpl.java:654-669`，已由 TLC `Cascade3` 4 步反例证明）**：
   - `abort()` 直接遍历删除 `compactIncrement().compactAfter()` 中的**全部文件**，**未剔除同时出现在 `compactBefore()` 中的升级（upgrade）文件**（与 `MergeTreeWriter.close():359-364` 逻辑相反）！
   - 一旦连接器在迟到 `admitFinalCommit` 拒绝或其他回滚场景直接调用 `tableCommitter.abort(messages)`，将**直接删除历史已提交快照仍在引用的存活数据文件，永久破坏整张表**！此外 `abort()` 还漏删 `extraFiles()` 与 `newIndexFiles()`。
2. **原子提交重试 Manifest 泄漏（`FileStoreCommitImpl.java:1107-1115,1184-1198`）**：`tryCommitOnce()` 每次重试都会重写 `deltaManifestList` / `changelogManifestList` / `indexManifest`，但失败路径（`:1196`）仅调用 `cleanUpNoReuseTmpManifests`，遗漏 `cleanUpReuseTmpManifests`，导致每次提交冲突重试都在对象存储永久泄漏一套 manifest 文件。
3. **`TableCommitImpl` ASYNC 维护关闭失控（`TableCommitImpl.java:118-129,348-401` + `PaimonNativeCommitterClose.java:10-53`）**：
   - 与历史 V1.2 Spec 矛盾，当前 `PaimonExpireMode` 已重新放开 `ASYNC` 过期模式；
   - `TableCommitImpl.close()` 调用 `maintainExecutor.shutdownNow()` 无 `awaitTermination()`，且异步维护子任务可向全局 `FileOperationThreadPool` 提交文件删除任务——`PaimonNativeCommitterClose` 无法证明全局池子任务已退出，且在 `stopController` 未启动时陷入无界等待（**F15**）。

---

## 四、`pom.xml` Shade 过滤漏洞与 `src/main/overwrite/` 覆写审计

1. **F7 — `pom.xml:246-251` 对 `ThreadUtils` 的 Shade 排除规则完全失效**：
   - 当前写法：`<exclude>org/apache/paimon/utils/ThreadUtils</exclude>`（缺少 `.class` 及 `$*.class`）。
   - 经检查 `~/.m2/repository/org/apache/paimon/paimon-api/1.3.2/paimon-api-1.3.2.jar`，实际包含 `ThreadUtils.class`、`ThreadUtils$1.class`、`ThreadUtils$2.class` 三个类文件；当前 `<exclude>` **匹配数为 0**！
   - 经 `javap` 验证打包产物 `target/paimon-plus-connector-*.jar`，覆写类目前仅靠 `maven-shade-plugin:3.1.1` 先写覆盖后写的脆弱顺序侥幸生效，任何插件升级或上游新增匿名内部类（`$3.class`）都会造成新旧字节码混装崩溃。必须改为 `<exclude>org/apache/paimon/utils/ThreadUtils*.class</exclude>`。
2. **`src/main/overwrite/org/apache/paimon/utils/ThreadUtils.java:63-72` 残余 ThreadGroup/TCCL 泄漏**：
   - 覆写类将上游捕获创建期 `ThreadGroup` 改为 `new Thread(null, r, name)`（`:69`），但 Java `Thread(null, ...)` 仍会把新线程挂到**调用方任务线程当前的 `ConnectorOnTaskThreadGroup`** 下（并继承其 TCCL），而不是根 `ThreadGroup`！导致 Paimon 静态池（`AsyncPositionOutputStream`、`ThreadPoolUtils`、`VectoredReadUtils`、`RESTTokenFileIO`）中的线程依然会阻塞任务 `ThreadGroup.destroy()` 并钉死任务 ClassLoader。
3. **`src/main/overwrite/org/apache/paimon/utils/HintFileUtils.java`（TAP-13254）**：
   - 整体实现规范（含 1024 上限 LRU 去重与 1 分钟限流），仅多出每次 `findLatest()` 1 次 `fileIO.exists()` RPC；建议将 `pom.xml:243` 同步收口为 `HintFileUtils*.class`。
