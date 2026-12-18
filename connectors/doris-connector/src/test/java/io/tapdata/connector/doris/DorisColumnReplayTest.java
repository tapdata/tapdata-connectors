package io.tapdata.connector.doris;

import io.tapdata.common.CommonDbConfig;
import io.tapdata.connector.doris.ddl.DorisDDLSqlGenerator;
import io.tapdata.common.JdbcContext;
import io.tapdata.common.ResultSetConsumer;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DorisColumnReplayTest {
    @Test
    void quoteEachAddedColumnOnceWithoutChangingEvent() {
        CommonDbConfig config = mock(CommonDbConfig.class);
        when(config.getDatabase()).thenReturn("db");
        TapNewFieldEvent event = new TapNewFieldEvent();
        event.setTableId("target");
        TapField rank = new TapField("`questionnaire_rank`", "varchar(600)");
        rank.setNullable(true);
        event.setNewFields(Arrays.asList(rank, new TapField("order", "INT")));
        String sql = new DorisDDLSqlGenerator().addColumn(config, event).get(0);
        assertTrue(sql.contains("add column ( `questionnaire_rank` varchar(600) null, `order` INT"), sql);
        assertEquals("`questionnaire_rank`", rank.getName());
    }

    @Test
    void duplicateErrorIsSpecific() {
        assertTrue(DorisConnector.isDuplicateColumn(new SQLException(
                "errCode = 2, detailMessage = Can not add column which already exists in base table: is_created_group")));
        assertFalse(DorisConnector.isDuplicateColumn(new SQLException("permission denied", "HY000", 1105)));
    }

    private boolean verifyColumns(String type, String nullable, TapField... fields) throws SQLException {
        JdbcContext jdbc = mock(JdbcContext.class);
        TapNewFieldEvent event = new TapNewFieldEvent();
        event.setTableId("target");
        event.setNewFields(Arrays.asList(fields));
        ResultSet rows = mock(ResultSet.class);
        when(rows.next()).thenReturn(true, false);
        when(rows.getString("Field")).thenReturn("is_created_group");
        when(rows.getString("Type")).thenReturn(type);
        when(rows.getString("Null")).thenReturn(nullable);
        when(rows.getString("Key")).thenReturn("false");
        doAnswer(call -> {
            call.<ResultSetConsumer>getArgument(1).accept(rows);
            return null;
        }).when(jdbc).query(eq("DESC `db`.`target`"), any(ResultSetConsumer.class));
        return DorisConnector.addedColumnsMatch(event, "db", jdbc);
    }

    @Test
    void onlyAcceptCompleteMatchingReplay() throws SQLException {
        TapField field = new TapField("is_created_group", "varchar(24564)");
        field.setNullable(true);
        assertTrue(verifyColumns("VARCHAR(24564)", "YES", field));
        field.setName("`is_created_group`");
        assertTrue(verifyColumns("VARCHAR(24564)", "YES", field));
        assertFalse(verifyColumns("VARCHAR(10)", "YES", field));
        assertFalse(verifyColumns("VARCHAR(24564)", "NO", field));
        assertFalse(verifyColumns("VARCHAR(24564)", "YES", field, new TapField("missing", "INT")));
    }
}
