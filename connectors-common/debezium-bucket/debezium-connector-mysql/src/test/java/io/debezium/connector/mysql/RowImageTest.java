package io.debezium.connector.mysql;

import java.util.BitSet;
import java.util.Collections;
import java.util.Map;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RowImageTest {
    private final TableMapEventData metadata = new TableMapEventData();

    private final Map<Long, TableMapEventData> tables = Collections.singletonMap(0L, metadata);

    RowImageTest() {
        metadata.setColumnTypes(new byte[3]);
    }

    @Test
    void checksBothUpdateImagesBeforeConversion() {
        UpdateRowsEventData update = new UpdateRowsEventData();
        update.setIncludedColumnsBeforeUpdate(BitSet.valueOf(new long[]{1}));
        update.setIncludedColumns(BitSet.valueOf(new long[]{2}));
        assertTrue(assertThrows(UnsupportedOperationException.class,
                () -> MySqlStreamingChangeEventSource.requireFullImage(update, tables, true)).getMessage().contains("UPDATE before"));
        update.setIncludedColumnsBeforeUpdate(BitSet.valueOf(new long[]{7}));
        assertTrue(assertThrows(UnsupportedOperationException.class,
                () -> MySqlStreamingChangeEventSource.requireFullImage(update, tables, true)).getMessage().contains("UPDATE after"));
        update.setIncludedColumns(BitSet.valueOf(new long[]{7}));
        MySqlStreamingChangeEventSource.requireFullImage(update, tables, true);
    }

    @Test
    void excludedTablesDoNotRequireRowImages() {
        MySqlStreamingChangeEventSource.requireFullImage(new DeleteRowsEventData(), Collections.emptyMap(), false);
        MySqlStreamingChangeEventSource.requireFullImage(new UpdateRowsEventData(), Collections.emptyMap(), false);
    }

    @Test
    void rejectsSparseDelete() {
        DeleteRowsEventData delete = new DeleteRowsEventData();
        delete.setIncludedColumns(BitSet.valueOf(new long[]{5}));
        assertTrue(assertThrows(UnsupportedOperationException.class,
                () -> MySqlStreamingChangeEventSource.requireFullImage(delete, tables, true)).getMessage().contains("writer session"));
        delete.setIncludedColumns(BitSet.valueOf(new long[]{7}));
        MySqlStreamingChangeEventSource.requireFullImage(delete, tables, true);
    }
}
