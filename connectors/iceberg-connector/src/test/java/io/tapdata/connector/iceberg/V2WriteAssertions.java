package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.service.IcebergService;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;

import java.io.IOException;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Shared physical-file and read-back checks for local tables and RustFS. */
public final class V2WriteAssertions {
    private V2WriteAssertions() {}

    public static void assertInitialAndCdc(
            IcebergService service, TapTable tapTable, Table table, String format) throws Exception {
        String name = tapTable.getName();
        service.writeRecords(null, List.of(
                TestFixtures.initialInsert(name, Map.of("id", 1L, "name", "alpha")),
                TestFixtures.initialInsert(name, Map.of("id", 2L, "name", "beta")),
                TestFixtures.initialInsert(name, Map.of("id", 3L, "name", "gamma"))), tapTable);
        service.afterInitialSync(null, tapTable);
        assertSnapshot(table, format, Map.of(1L, "alpha", 2L, "beta", 3L, "gamma"));
        long initial = table.currentSnapshot().snapshotId();

        // First replace the prior snapshot's key, then supersede the same key inside this commit.
        service.writeRecords(null, List.of(
                TestFixtures.cdcInsert(name, Map.of("id", 1L, "name", "intermediate"), "lane", "1", 1L),
                TestFixtures.cdcInsert(name, Map.of("id", 1L, "name", "latest"), "lane", "2", 2L)), tapTable);
        assertSnapshot(table, format, Map.of(1L, "latest", 2L, "beta", 3L, "gamma"));
        assertEquals(initial, table.currentSnapshot().parentId());
        EnumSet<FileContent> deletes = EnumSet.noneOf(FileContent.class);
        for (DeleteFile file : table.currentSnapshot().addedDeleteFiles(table.io())) {
            assertEquals(FileFormat.fromString(format), file.format());
            assertTrue(file.location().endsWith("." + format), file.location());
            deletes.add(file.content());
        }
        assertEquals(EnumSet.of(FileContent.EQUALITY_DELETES, FileContent.POSITION_DELETES), deletes);
    }

    private static void assertSnapshot(Table table, String format, Map<Long, String> expected)
            throws IOException {
        table.refresh();
        int dataFiles = 0;
        for (DataFile file : table.currentSnapshot().addedDataFiles(table.io())) {
            assertEquals(FileFormat.fromString(format), file.format());
            assertTrue(file.location().endsWith("." + format), file.location());
            dataFiles++;
        }
        assertEquals(1, dataFiles);
        Map<Long, String> actual = new LinkedHashMap<>();
        for (Record row : TestFixtures.readAllRows(table)) {
            assertNull(actual.put((Long) row.getField("id"), (String) row.getField("name")), "duplicate key");
        }
        assertEquals(expected, actual);
    }
}
