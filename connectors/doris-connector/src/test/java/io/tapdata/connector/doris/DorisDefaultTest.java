package io.tapdata.connector.doris;

import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.connector.doris.ddl.DorisDDLSqlGenerator;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.simplify.pretty.BiClassHandlers;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static org.mockito.Mockito.*;

import static org.junit.jupiter.api.Assertions.*;

class DorisDefaultTest {
    @Test
    void modifyDefault() {
        DorisConfig config = new DorisConfig();
        config.setDatabase("dev_ods");
        TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent();
        event.setTableId("orders");
        event.fieldName("amount");
        event.dataType(ValueChange.create("DECIMALV3(10,2)"));
        DorisDDLSqlGenerator generator = new DorisDDLSqlGenerator();
        assertFalse(generator.alterColumnAttr(config, event).get(0).contains(" default "));
        event.defaultChange(ValueChange.create("1.00"));
        assertTrue(generator.alterColumnAttr(config, event).get(0).endsWith(" default '1.00'"));
        event.dataType(ValueChange.create("VARCHAR(32)"));
        event.defaultChange(ValueChange.create("O'Brien"));
        event.comment(ValueChange.create("name"));
        assertTrue(generator.alterColumnAttr(config, event).get(0).endsWith(" default 'O''Brien' comment 'name'"));
        event.defaultChange(ValueChange.create(null));
        assertThrows(UnsupportedOperationException.class, () -> generator.alterColumnAttr(config, event));
    }

    @Test
    void noChangeResponseMustNotHideRejectedDefault() throws SQLException {
        DorisJdbcContext jdbc = mock(DorisJdbcContext.class);
        SQLException rejected = new SQLException("Nothing is changed", "HY000", 1105);
        doThrow(rejected).when(jdbc).batchExecute(anyList());
        class TestConnector extends DorisConnector {
            TestConnector() {
                commonDbConfig = new DorisConfig();
                commonDbConfig.setDatabase("dev_ods");
                ddlSqlGenerator = new DorisDDLSqlGenerator();
                jdbcContext = jdbc;
                tapLogger = mock(Log.class);
                fieldDDLHandlers = new BiClassHandlers<>();
                fieldDDLHandlers.register(TapAlterFieldAttributesEvent.class, this::alterFieldAttr);
            }
        }
        DorisConnector connector = new TestConnector();
        TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent();
        event.setTableId("orders");
        event.fieldName("amount");
        event.dataType(ValueChange.create("DECIMALV3(10,2)"));
        connector.fieldDDLHandler(null, event);
        event.defaultChange(ValueChange.create("1.00"));
        SQLException failure = assertThrows(SQLException.class, () -> connector.fieldDDLHandler(null, event));
        assertSame(rejected, failure.getCause());
    }
}
