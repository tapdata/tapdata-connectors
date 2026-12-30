package io.tapdata.connector.mysql.ddl.sqlmaker;

import io.tapdata.common.CommonDbConfig;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MysqlDDLSqlGeneratorTest {
    private final CommonDbConfig config = new CommonDbConfig();
    private final TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent().fieldName("amount");
    private final MysqlDDLSqlGenerator generator = new MysqlDDLSqlGenerator("8.0.43", null);

    MysqlDDLSqlGeneratorTest() {
        config.setDatabase("shop");
        event.setTableId("orders");
    }

    private void assertSql(String clause) {
        assertEquals(Collections.singletonList("alter table `shop`.`orders` " + clause),
                generator.alterColumnAttr(config, event));
    }

    @Test
    void defaultChangeSet() {
        event.defaultChange(ValueChange.create(7, 9));
        assertSql("alter column `amount` set default 9");
    }

    @Test
    void defaultChangeDrop() {
        event.defaultChange(ValueChange.create(7, null));
        assertSql("alter column `amount` drop default");
    }

    @Test
    void defaultChangeType() {
        event.dataType(ValueChange.create("int", "bigint"));
        assertSql("modify `amount` bigint");
    }

    @Test
    void defaultChangeCombined() {
        MysqlDDLSqlGenerator sql = new MysqlDDLSqlGenerator("8.0.43", null,
                table -> new TapTable(table).add(new TapField("amount", "int").nullable(true)));
        event.dataType(ValueChange.create("int", "bigint"));
        event.defaultChange(ValueChange.create(7, 9));
        assertEquals(Collections.singletonList("alter table `shop`.`orders` modify `amount` bigint default 9"),
                sql.alterColumnAttr(config, event));
    }

    @Test
    void combinedChangeRejectsMissingColumnDefinition() {
        event.dataType(ValueChange.create("int", "bigint")).defaultChange(ValueChange.create(7, 9));
        IllegalStateException error = assertThrows(IllegalStateException.class, () -> generator.alterColumnAttr(config, event));
        assertEquals("Missing column definition for orders.amount", error.getMessage());
    }

    @Test
    void modifyAttributesWithoutDefaultDoesNotLoadTarget() {
        MysqlDDLSqlGenerator sql = new MysqlDDLSqlGenerator("8.0.43", null, table -> {
            throw new AssertionError("Unexpected metadata query for " + table);
        });
        event.dataType(ValueChange.create("int", "bigint"))
                .nullable(ValueChange.create(false, true))
                .comment(ValueChange.create("old", "updated"));
        assertEquals(Collections.singletonList("alter table `shop`.`orders` modify `amount` bigint null comment 'updated'"),
                sql.alterColumnAttr(config, event));
    }

    @Test
    void combinedChangePropagatesMetadataFailure() {
        IllegalStateException failure = new IllegalStateException("Cannot read target schema for orders");
        MysqlDDLSqlGenerator sql = new MysqlDDLSqlGenerator("8.0.43", null, table -> {
            throw failure;
        });
        event.dataType(ValueChange.create("int", "bigint")).defaultChange(ValueChange.create(7, 9));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> sql.alterColumnAttr(config, event)));
    }
}
