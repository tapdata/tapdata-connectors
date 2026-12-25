package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;
import io.tapdata.connector.iceberg.table.TableHandle;
import io.tapdata.connector.iceberg.write.RecordAppendTaskWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommitTimeoutTest {

    @Test
    void mapsCommitTimeoutToOutcomeUnknownWithoutDeletingFiles(@TempDir Path tempDir)
            throws Exception {
        try (CatalogHandle handle = TestFixtures.newLocalHadoopCatalog(tempDir, "db")) {
            Schema schema =
                    new Schema(
                            List.of(
                                    Types.NestedField.required(1, "id", Types.LongType.get()),
                                    Types.NestedField.optional(2, "name", Types.StringType.get())),
                            Set.of(1));
            Table table =
                    TestFixtures.createTableWithVersion(
                            handle, "db", "to_t", schema, PartitionSpec.unpartitioned(), 2, Map.of());
            TableIdentifier id = TableIdentifier.of("db", "to_t");
            TableHandle th = new TableHandle(id, table);

            CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
            String user = store.commitUser();

            RecordAppendTaskWriter writer =
                    new RecordAppendTaskWriter(th, user, 1L, IcebergWriteOptions.defaults());
            GenericRecord rec = GenericRecord.create(schema);
            rec.setField("id", 1L);
            rec.setField("name", "slow");
            writer.write(rec);
            WriteResult wr = writer.complete();
            String writtenPath = wr.dataFiles()[0].location();

            TableCommitter slowCommitter =
                    new TableCommitter(new CommitPlanner(user), user) {
                        @Override
                        public CommitOutcome commit(TableHandle tableHandle, CommitUnit unit) {
                            try {
                                Thread.sleep(5000L);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                            return CommitOutcome.committed(1L);
                        }
                    };

            CommitCoordinator coordinator =
                    new CommitCoordinator(slowCommitter, store, 150L, null, SecretRedactor.empty());
            try {
                CommitUnit unit = new CommitUnit(th, 1L, wr, null, "off-1", CommitTrigger.SIZE, 1L);
                IcebergConnectorException ex =
                        assertThrows(
                                IcebergConnectorException.class,
                                () -> coordinator.commit(th, unit));
                assertEquals(IcebergErrorCode.ICEBERG_COMMIT_OUTCOME_UNKNOWN, ex.getErrorCode());
                assertEquals(1L, store.nextSeq(id), "nextSeq must not advance on timeout");
                assertNotNull(store.pendingFiles(id), "pending manifest must be preserved on timeout");
                assertTrue(
                        Files.exists(Path.of(java.net.URI.create(writtenPath))),
                        "Written data file must not be deleted on timeout");
            } finally {
                coordinator.shutdown();
            }
        }
    }
}
