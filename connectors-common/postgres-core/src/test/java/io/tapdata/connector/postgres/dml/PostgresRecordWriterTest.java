package io.tapdata.connector.postgres.dml;

import io.tapdata.common.JdbcContext;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PostgresRecordWriterTest {
    private Connection connection;
    private Statement statement;
    private Savepoint savepoint;
    private PostgresRecordWriter writer;

    @BeforeEach
    void setUp() throws SQLException {
        connection = mock(Connection.class);
        statement = mock(Statement.class);
        savepoint = mock(Savepoint.class);
        when(connection.createStatement()).thenReturn(statement);
        when(connection.setSavepoint()).thenReturn(savepoint);
        writer = new PostgresRecordWriter(mock(JdbcContext.class), connection, new TapTable("target"));
    }

    @Test
    void permissionDeniedRollsBackOnlyTheReplicationRoleProbe() throws SQLException {
        doThrow(new SQLException("permission denied", "42501")).when(statement).execute(anyString());

        assertFalse(writer.closeConstraintCheck());

        InOrder order = inOrder(connection, statement);
        order.verify(connection).setSavepoint();
        order.verify(statement).execute("SET session_replication_role = 'replica'");
        order.verify(connection).rollback(savepoint);
        order.verify(connection).releaseSavepoint(savepoint);
        verify(connection, never()).rollback();
    }

    @Test
    void successfulProbeReleasesSavepointWithoutRollingBack() throws SQLException {
        assertTrue(writer.closeConstraintCheck());

        verify(connection).releaseSavepoint(savepoint);
        verify(connection, never()).rollback(savepoint);
        verify(connection, never()).rollback();
    }

    @Test
    void autocommitPermissionDeniedDoesNotUseTransactionControl() throws SQLException {
        when(connection.getAutoCommit()).thenReturn(true);
        doThrow(new SQLException("permission denied", "42501")).when(statement).execute(anyString());

        assertFalse(writer.closeConstraintCheck());

        verify(connection, never()).setSavepoint();
        verify(connection, never()).rollback();
    }

    @Test
    void unexpectedDatabaseErrorIsNotTreatedAsMissingPermission() throws SQLException {
        SQLException failure = new SQLException("connection lost", "08006");
        doThrow(failure).when(statement).execute(anyString());

        assertSame(failure, assertThrows(SQLException.class, writer::closeConstraintCheck));
        verify(connection, never()).rollback();
    }

    @Test
    void statementCloseErrorIsNotTreatedAsMissingPermission() throws SQLException {
        SQLException failure = new SQLException("statement close failed", "42501");
        doThrow(failure).when(statement).close();

        assertSame(failure, assertThrows(SQLException.class, writer::closeConstraintCheck));
        verify(connection, never()).rollback(savepoint);
        verify(connection, never()).rollback();
    }

    @Test
    void failedSavepointRollbackCannotBeReportedAsASuccessfulFallback() throws SQLException {
        SQLException failure = new SQLException("savepoint lost", "3B001");
        doThrow(new SQLException("permission denied", "42501")).when(statement).execute(anyString());
        doThrow(failure).when(connection).rollback(savepoint);

        assertSame(failure, assertThrows(SQLException.class, writer::closeConstraintCheck));
        verify(connection, never()).rollback();
    }
}
