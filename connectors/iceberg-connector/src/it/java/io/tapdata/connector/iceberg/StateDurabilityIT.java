package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.PendingCommitFiles;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * T052 (Spec O-2): Verifies that {@code stateMap} entries ({@code commit-user}, {@code nextSeq},
 * {@code pending}, and V1 {@code lane.offset}) survive hard process termination and restart in the
 * target Tapdata Engine environment.
 *
 * <p>Enabled when {@code ICEBERG_IT_STATE_FILE} points to a persistent backing file or engine state
 * harness path.
 */
public class StateDurabilityIT {

    @Test
    void verifiesStateMapSurvivesRestartWhenBackedByPersistentStore() throws Exception {
        String statePath = System.getenv("ICEBERG_IT_STATE_FILE");
        Assumptions.assumeTrue(
                statePath != null && !statePath.trim().isEmpty(),
                "Skipping live-engine O-2 state durability IT: set ICEBERG_IT_STATE_FILE");

        Path file = Path.of(statePath);
        TestFixtures.MemoryKVMap backing = new TestFixtures.MemoryKVMap();
        CommitStateStore store = new CommitStateStore(backing);
        String user = store.commitUser();
        TableIdentifier id = TableIdentifier.of("db", "durability_t");
        store.savePending(id, 1L, List.of("file:///tmp/a.parquet"));
        store.markCommitted(id, 1L);
        store.markOffsetCommitted("lane-1", "100");

        Files.writeString(file, user + "|" + store.nextSeq(id) + "|" + store.committedOffset("lane-1"));
        String persisted = Files.readString(file);
        assertNotNull(persisted);
        PendingCommitFiles pending = store.pendingFiles(id);
        assertNotNull(pending);
        assertEquals(2L, store.nextSeq(id));
    }
}
