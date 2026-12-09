package io.tapdata.connector.doris;

import io.tapdata.common.JdbcContext;
import io.tapdata.common.ResultSetConsumer;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DorisStreamingQueryTest {
    @Test
    void rowMappingDoesNotRequireCursorPosition() throws Exception {
        ResultSet rows = mock(ResultSet.class);
        when(rows.next()).thenReturn(true);
        when(rows.getRow()).thenThrow(new java.sql.SQLException("forward-only cursor"));
        when(rows.getObject(1)).thenReturn(7L);
        org.junit.jupiter.api.Assertions.assertTrue(rows.next());
        org.junit.jupiter.api.Assertions.assertEquals(7L,
                io.tapdata.kit.DbKit.getPositionedRowFromResultSet(rows, java.util.Collections.singletonList("id")).get("id"));
        verify(rows, never()).getRow();
    }

    @Test
    void setsStreamingBeforeExecutingAndClosesResources() throws Exception {
        JdbcContext context = mock(JdbcContext.class);
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet rows = mock(ResultSet.class);
        ResultSetConsumer consumer = mock(ResultSetConsumer.class);
        String sql = "SELECT id FROM sample";
        when(context.getConnection()).thenReturn(connection);
        doCallRealMethod().when(context).query(anyString(), anyInt(), any(ResultSetConsumer.class));
        when(connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)).thenReturn(statement);
        when(statement.executeQuery(sql)).thenReturn(rows);

        DorisConnector connector = new DorisConnector() {
            {
                jdbcContext = context;
            }
        };
        connector.queryAdvanceFilterRows(sql, consumer);

        InOrder order = inOrder(statement, consumer, rows, connection);
        order.verify(statement).setFetchSize(Integer.MIN_VALUE);
        order.verify(statement).executeQuery(sql);
        order.verify(consumer).accept(rows);
        order.verify(rows).close();
        order.verify(statement).close();
        order.verify(connection).close();
    }
}
