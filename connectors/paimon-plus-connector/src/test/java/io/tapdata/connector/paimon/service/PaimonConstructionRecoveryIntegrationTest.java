package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContractResolver;
import io.tapdata.connector.paimon.write.PaimonTableWriteContext;
import io.tapdata.connector.paimon.write.PaimonTableWriteContextFactory;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterRuntimeFactory;
import org.apache.paimon.catalog.*;
import org.apache.paimon.crosspartition.GlobalIndexAssigner;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.RocksDBException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static io.tapdata.connector.paimon.service.PaimonRetainedRecoveryTest.*;

class PaimonConstructionRecoveryIntegrationTest {
    @TempDir Path temp;

    @Test void failedKeyIndexBootstrapAndRollbackMustRecoverRealWriterAndSpillInSameJvm() throws Exception {
        Options options = new Options();
        options.setString("warehouse", temp.resolve("warehouse").toString());
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("default", true);
            Identifier id = Identifier.create("default", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("pt", DataTypes.INT()).partitionKeys("pt").primaryKey("id")
                    .option("bucket", "-1").build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            PaimonService service = service(), contender = service();
            register(service, table);
            PaimonStopController controller = field(service, "stopController");
            PaimonStopResources resources = field(service, "stopResources");
            PaimonStopResources.Scope scope = resources.scope("writer default.t", controller);
            GlobalIndexAssigner assigner = mock(GlobalIndexAssigner.class);
            PaimonBucketWriterRuntimeFactory runtime = mock(PaimonBucketWriterRuntimeFactory.class);
            when(runtime.createGlobalIndexAssigner(table)).thenReturn(assigner);
            @SuppressWarnings("unchecked") RecordReader<InternalRow> reader = mock(RecordReader.class);
            when(runtime.createIndexBootstrapReader(table)).thenReturn(reader);
            RocksDBException full = new RocksDBException("While appending to file: No space left on device");
            doThrow(full).when(assigner).endBoostrap(false);
            AtomicBoolean permitClose = new AtomicBoolean();
            doAnswer(call -> { if (!permitClose.get()) { throw new IOException("index close failed"); } return null; }).when(assigner).close();
            Path spill = temp.resolve("spill");
            PaimonTableWriteContextFactory.IncompleteCleanupException failure = assertThrows(
                    PaimonTableWriteContextFactory.IncompleteCleanupException.class,
                    () -> PaimonTableWriteContextFactory.create("default.t", "t", table, "recovery-test",
                            spill.toString(), 0, PaimonTableWriteContext.CommitStateStore.NOOP,
                            runtime, PaimonWriteSemanticContractResolver.resolve("default.t", table), scope));
            assertSame(full, failure.getCause());
            assertSame(service, PaimonStopResources.retainedRoot(controller));
            service.recoverRetainedResources();
            assertFalse(resources.isEmpty());
            assertThrows(java.lang.reflect.InvocationTargetException.class, () -> register(contender, table));
            permitClose.set(true);
            service.recoverRetainedResources();
            assertTrue(resources.isEmpty());
            assertNull(PaimonStopResources.retainedRoot(controller));
            try (java.util.stream.Stream<Path> paths = Files.walk(spill)) {
                assertFalse(paths.anyMatch(p -> p.getFileName().toString().equals("owner.lock")), "spill lease must be retired");
            }
            register(contender, table);
            try (PaimonTableWriteContext fresh = PaimonTableWriteContextFactory.create(
                    "default.t", "t", table, "fresh-owner", spill.toString())) {
                assertNotNull(fresh);
            }
            contender.close();
            verify(reader, times(1)).close();
        }
    }
}
