package io.tapdata.connector.iceberg.commit;

import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.WriteResult;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CommitPlannerTest {

    @Test
    void usesNewAppendWhenNoDeleteFilesAndSetsSummaryProperties() {
        Table table = mock(Table.class);
        AppendFiles append = mock(AppendFiles.class);
        when(table.newAppend()).thenReturn(append);
        DataFile df1 = mock(DataFile.class);
        DataFile df2 = mock(DataFile.class);

        WriteResult wr = WriteResult.builder().addDataFiles(df1, df2).build();
        TableHandle handle = new TableHandle(TableIdentifier.of("db", "t1"), table);
        CommitUnit unit = new CommitUnit(handle, 7L, wr, null, "offset-77", CommitTrigger.SIZE, 100L);

        CommitPlanner planner = new CommitPlanner("job-abc");
        SnapshotUpdate<?> op = planner.plan(handle, unit);

        assertSame(append, op);
        verify(append).appendFile(df1);
        verify(append).appendFile(df2);
        verify(append).set(CommitPlanner.PROP_JOB_ID, "job-abc");
        verify(append).set(CommitPlanner.PROP_COMMIT_SEQ, "7");
        verify(append).set(CommitPlanner.PROP_SOURCE_OFFSET, "offset-77");
        verify(table, never()).newRowDelta();
    }

    @Test
    void usesNewRowDeltaWithoutAnyValidateCallsWhenDeleteFilesExist() {
        Table table = mock(Table.class);
        RowDelta rowDelta = mock(RowDelta.class);
        when(table.newRowDelta()).thenReturn(rowDelta);
        DataFile df = mock(DataFile.class);
        DeleteFile del = mock(DeleteFile.class);

        WriteResult wr = WriteResult.builder().addDataFiles(df).addDeleteFiles(del).build();
        TableHandle handle = new TableHandle(TableIdentifier.of("db", "t2"), table);
        CommitUnit unit = new CommitUnit(handle, 12L, wr, null, "offset-120", CommitTrigger.TIME, 50L);

        CommitPlanner planner = new CommitPlanner("job-xyz");
        SnapshotUpdate<?> op = planner.plan(handle, unit);

        assertSame(rowDelta, op);
        verify(rowDelta).addRows(df);
        verify(rowDelta).addDeletes(del);
        verify(rowDelta).set(CommitPlanner.PROP_JOB_ID, "job-xyz");
        verify(rowDelta).set(CommitPlanner.PROP_COMMIT_SEQ, "12");
        verify(rowDelta).set(CommitPlanner.PROP_SOURCE_OFFSET, "offset-120");

        // Must never call any validate* methods (Spec §4.7 / Flink committer contract)
        verify(rowDelta, never()).validateFromSnapshot(anyLong());
        verify(rowDelta, never()).validateDataFilesExist(any());
        verify(rowDelta, never()).validateDeletedFiles();
        verify(rowDelta, never()).validateNoConflictingDataFiles();
        verify(rowDelta, never()).validateNoConflictingDeleteFiles();
        verify(table, never()).newAppend();
    }
}
