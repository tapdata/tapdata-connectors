package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.entity.utils.cache.Entry;
import io.tapdata.entity.utils.cache.Iterator;
import io.tapdata.entity.utils.cache.KVMap;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CommitStateStoreTest {

    static class InMemoryKVMap implements KVMap<Object> {
        final Map<String, Object> map = new LinkedHashMap<>();

        @Override
        public void init(String mapKey, Class<Object> valueClass) {}

        @Override
        public void put(String key, Object o) {
            map.put(key, o);
        }

        @Override
        public Object putIfAbsent(String key, Object o) {
            return map.putIfAbsent(key, o);
        }

        @Override
        public Object remove(String key) {
            return map.remove(key);
        }

        @Override
        public void clear() {
            map.clear();
        }

        @Override
        public void reset() {
            map.clear();
        }

        @Override
        public Object get(String key) {
            return map.get(key);
        }

        @Override
        public Iterator<Entry<Object>> iterator() {
            return null;
        }
    }

    @Test
    void separatesDottedNamesAndNamespaceLevelsAcrossRestartAndClear() {
        InMemoryKVMap kv = new InMemoryKVMap();
        CommitStateStore store = new CommitStateStore(kv);
        TableIdentifier first = TableIdentifier.of("a.b", "c");
        TableIdentifier second = TableIdentifier.of("a", "b.c");
        TableIdentifier nested = TableIdentifier.of("a", "b", "c");
        assertEquals("iceberg.table.db.orders.seq", CommitStateStore.seqKey(TableIdentifier.of("db", "orders")));
        // An older deployment may have persisted ambiguous state. Never claim its files.
        kv.put("iceberg.table.a.b.c.pending", "legacy");
        kv.put("iceberg.table.a.b.c.seq", "legacy");
        assertNull(store.pendingFiles(first));
        assertEquals(1, store.nextSeq(first));
        store.markCommitted(first, 4);
        store.savePending(first, 5, List.of("first"));
        store.savePending(second, 1, List.of("second"));

        CommitStateStore restarted = new CommitStateStore(kv);
        assertEquals(1, restarted.nextSeq(second));
        assertEquals(1, restarted.nextSeq(nested));
        assertNull(restarted.pendingFiles(nested));
        assertEquals(List.of("second"), restarted.pendingFiles(second).getFiles());
        restarted.clearTableState(second);
        assertEquals("legacy", kv.get("iceberg.table.a.b.c.pending"));
        assertEquals("legacy", kv.get("iceberg.table.a.b.c.seq"));
        assertEquals(5, restarted.nextSeq(first));
        assertEquals(List.of("first"), restarted.pendingFiles(first).getFiles());
    }

    @Test
    void persistsCommitUserSeqPendingAndLaneOffset() {
        InMemoryKVMap kv = new InMemoryKVMap();
        CommitStateStore store = new CommitStateStore(kv);
        TableIdentifier table = TableIdentifier.of("db", "orders");

        String user1 = store.commitUser();
        assertNotNull(user1);
        assertEquals(user1, store.commitUser());

        assertEquals(1L, store.nextSeq(table));
        store.savePending(table, 1L, List.of("s3a://bucket/f1.parquet", "s3a://bucket/d1.parquet"));
        PendingCommitFiles pending = store.pendingFiles(table);
        assertNotNull(pending);
        assertEquals(1L, pending.getSeq());
        assertEquals(List.of("s3a://bucket/f1.parquet", "s3a://bucket/d1.parquet"), pending.getFiles());

        store.markCommitted(table, 1L);
        store.clearPending(table);
        assertEquals(2L, store.nextSeq(table));
        assertNull(store.pendingFiles(table));

        store.markOffsetCommitted("lane-1", "offset-100");
        assertEquals("offset-100", store.committedOffset("lane-1"));
    }

    @Test
    void rejectsSeqRegressionVersionMismatchAndMutatedCommitUser() {
        InMemoryKVMap kv = new InMemoryKVMap();
        CommitStateStore store = new CommitStateStore(kv);
        TableIdentifier table = TableIdentifier.of("db", "orders");

        store.commitUser();
        store.markCommitted(table, 5L);
        assertEquals(6L, store.nextSeq(table));

        IcebergConnectorException reg =
                assertThrows(IcebergConnectorException.class, () -> store.markCommitted(table, 3L));
        assertEquals(IcebergErrorCode.ICEBERG_STATE_CORRUPTED, reg.getErrorCode());

        // Corrupt version
        kv.put(CommitStateStore.seqKey(table), "{\"version\":99,\"nextSeq\":10}");
        IcebergConnectorException badVer =
                assertThrows(IcebergConnectorException.class, () -> store.nextSeq(table));
        assertEquals(IcebergErrorCode.ICEBERG_STATE_CORRUPTED, badVer.getErrorCode());

        // Mutate commit user (split-brain writer)
        kv.put(CommitStateStore.KEY_COMMIT_USER, "{\"version\":1,\"commitUser\":\"other-writer\"}");
        IcebergConnectorException mutated =
                assertThrows(IcebergConnectorException.class, store::commitUser);
        assertEquals(IcebergErrorCode.ICEBERG_STATE_CORRUPTED, mutated.getErrorCode());
    }

    @Test
    void detectsReadAfterWriteMismatch() {
        InMemoryKVMap flakyKv =
                new InMemoryKVMap() {
                    @Override
                    public void put(String key, Object o) {
                        if (key.endsWith(".seq")) {
                            super.put(key, "{\"version\":1,\"nextSeq\":999}");
                        } else {
                            super.put(key, o);
                        }
                    }
                };
        CommitStateStore store = new CommitStateStore(flakyKv);
        TableIdentifier table = TableIdentifier.of("db", "orders");
        store.commitUser();

        IcebergConnectorException ex =
                assertThrows(IcebergConnectorException.class, () -> store.markCommitted(table, 1L));
        assertEquals(IcebergErrorCode.ICEBERG_STATE_CORRUPTED, ex.getErrorCode());
    }
}
