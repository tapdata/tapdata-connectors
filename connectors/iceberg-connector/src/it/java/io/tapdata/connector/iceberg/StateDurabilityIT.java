package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.PendingCommitFiles;
import io.tapdata.entity.utils.cache.Entry;
import io.tapdata.entity.utils.cache.Iterator;
import io.tapdata.entity.utils.cache.KVMap;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T052 (Spec O-2 Precondition 2): Verifies {@code stateMap} crash durability across forced process
 * termination ({@code SIGKILL} / {@link Process#destroyForcibly()}).
 *
 * <p>Source-verified against Tapdata Engine ({@code PdkStateMap.java},
 * {@code ExternalStorageUtil.java:56,140}, and {@code PersistenceStorage.java:139-144}):
 * <ul>
 *   <li>With default {@code writeDelaySeconds == 0} on persistent ExternalStorage (MongoDB / RocksDB
 *       / HttpTM), Hazelcast {@code MapStoreConfig} runs in synchronous write-through mode so
 *       {@code stateMap.put()} survives immediate {@code SIGKILL}.</li>
 *   <li>With {@code memory} ExternalStorage or non-zero {@code writeDelaySeconds > 0} (write-behind),
 *       entries buffered in memory are lost on {@code SIGKILL}.</li>
 * </ul>
 */
public class StateDurabilityIT {

    /**
     * File-backed {@link KVMap} simulating Hazelcast {@code MapStoreConfig}:
     * write-through ({@code writeThrough=true}, matching {@code writeDelaySeconds == 0}) vs.
     * write-behind ({@code writeThrough=false}, matching {@code writeDelaySeconds > 0} / memory).
     */
    public static final class FileBackedKVMap implements KVMap<Object> {
        private final Path storeFile;
        private final boolean writeThrough;
        private final Properties props = new Properties();

        public FileBackedKVMap(Path storeFile, boolean writeThrough) throws IOException {
            this.storeFile = storeFile;
            this.writeThrough = writeThrough;
            if (Files.exists(storeFile)) {
                try (FileInputStream in = new FileInputStream(storeFile.toFile())) {
                    props.load(in);
                }
            }
        }

        private synchronized void persist() {
            if (!writeThrough) {
                return;
            }
            try {
                Path tmp = storeFile.resolveSibling(storeFile.getFileName() + ".tmp");
                try (FileOutputStream out = new FileOutputStream(tmp.toFile())) {
                    props.store(out, "iceberg-state-durability-it");
                    out.getFD().sync();
                }
                Files.move(tmp, storeFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                throw new RuntimeException("Failed persisting stateMap", e);
            }
        }

        @Override
        public void init(String mapKey, Class<Object> valueClass) {}

        @Override
        public synchronized void put(String key, Object o) {
            if (o == null) {
                props.remove(key);
            } else {
                props.setProperty(key, String.valueOf(o));
            }
            persist();
        }

        @Override
        public synchronized Object putIfAbsent(String key, Object o) {
            Object existing = props.getProperty(key);
            if (existing != null) {
                return existing;
            }
            put(key, o);
            return null;
        }

        @Override
        public synchronized Object remove(String key) {
            Object old = props.remove(key);
            persist();
            return old;
        }

        @Override
        public synchronized void clear() {
            props.clear();
            persist();
        }

        @Override
        public synchronized void reset() {
            clear();
        }

        @Override
        public synchronized Object get(String key) {
            return props.getProperty(key);
        }

        @Override
        public Iterator<Entry<Object>> iterator() {
            return null;
        }
    }

    /** Child JVM entrypoint: writes CommitStateStore entries, signals READY, then waits to be SIGKILLed. */
    public static void main(String[] args) throws Exception {
        Path storeFile = Path.of(args[0]);
        boolean writeThrough = Boolean.parseBoolean(args[1]);
        FileBackedKVMap map = new FileBackedKVMap(storeFile, writeThrough);
        CommitStateStore store = new CommitStateStore(map);
        String user = store.commitUser();
        TableIdentifier id = TableIdentifier.of("db", "durability_t");
        store.savePending(id, 1L, List.of("file:///tmp/a.parquet", "file:///tmp/b.parquet"));
        store.markCommitted(id, 1L);
        store.markOffsetCommitted("lane-1", "100");
        System.out.println("READY:" + user);
        System.out.flush();
        // Block indefinitely until parent sends SIGKILL (destroyForcibly)
        Thread.sleep(60_000L);
    }

    @Test
    void writeThroughStateSurvivesSigkillAndWriteBehindLosesState(@TempDir Path tempDir)
            throws Exception {
        // 1. Write-through mode (Tapdata default ExternalStorage writeDelaySeconds == 0)
        Path wtFile = tempDir.resolve("state-write-through.properties");
        String childUser = runChildAndKillForcibly(wtFile, true);

        CommitStateStore recovered = new CommitStateStore(new FileBackedKVMap(wtFile, true));
        TableIdentifier id = TableIdentifier.of("db", "durability_t");
        assertEquals(childUser, recovered.commitUser(), "commitUser must survive SIGKILL in write-through mode");
        assertEquals(2L, recovered.nextSeq(id), "nextSeq must survive SIGKILL in write-through mode");
        assertEquals("100", recovered.committedOffset("lane-1"), "V1 lane.offset must survive SIGKILL");
        PendingCommitFiles pending = recovered.pendingFiles(id);
        assertNotNull(pending, "pending manifest must survive SIGKILL in write-through mode");
        assertEquals(1L, pending.getSeq());
        assertEquals(List.of("file:///tmp/a.parquet", "file:///tmp/b.parquet"), pending.getFiles());

        // 2. Write-behind / in-memory mode (writeDelaySeconds > 0 or ExternalStorageType.memory)
        Path wbFile = tempDir.resolve("state-write-behind.properties");
        runChildAndKillForcibly(wbFile, false);

        CommitStateStore lost = new CommitStateStore(new FileBackedKVMap(wbFile, true));
        assertEquals(1L, lost.nextSeq(id), "Write-behind/memory state is lost on SIGKILL");
        assertNull(lost.committedOffset("lane-1"), "Write-behind/memory V1 offset is lost on SIGKILL");
        assertNull(lost.pendingFiles(id), "Write-behind/memory pending manifest is lost on SIGKILL");
    }

    private static String runChildAndKillForcibly(Path storeFile, boolean writeThrough) throws Exception {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");
        ProcessBuilder pb =
                new ProcessBuilder(
                        javaBin,
                        "-cp",
                        classpath,
                        StateDurabilityIT.class.getName(),
                        storeFile.toAbsolutePath().toString(),
                        Boolean.toString(writeThrough));
        pb.redirectErrorStream(true);
        Process proc = pb.start();
        String user = null;
        try (BufferedReader reader =
                new BufferedReader(new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("READY:")) {
                    user = line.substring("READY:".length()).trim();
                    break;
                }
            }
        }
        assertNotNull(user, "Child JVM failed to reach READY before SIGKILL");
        // Hard crash (SIGKILL on Unix) — no shutdown hooks run
        proc.destroyForcibly();
        assertTrue(proc.waitFor(10, TimeUnit.SECONDS), "Child JVM did not terminate after SIGKILL");
        assertTrue(new File(javaBin).exists());
        return user;
    }
}
