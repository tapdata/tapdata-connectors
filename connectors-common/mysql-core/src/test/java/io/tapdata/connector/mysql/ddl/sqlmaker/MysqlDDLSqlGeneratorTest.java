package io.tapdata.connector.mysql.ddl.sqlmaker;

import io.tapdata.common.CommonDbConfig;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
        event.dataType(ValueChange.create("int", "bigint"));
        event.defaultChange(ValueChange.create(7, 9));
        assertSql("modify `amount` bigint default 9");
    }

    @Test
    void modifyDatetimeWithCurrentTimestamp() {
        event.dataType(ValueChange.create("datetime", "DATETIME(3)"));
        event.defaultChange(ValueChange.create(null, "CURRENT_TIMESTAMP"));
        assertSql("modify `amount` DATETIME(3) default CURRENT_TIMESTAMP(3)");
    }

    @Test
    void modifyVarcharWithCurrentTimestampLiteral() {
        event.dataType(ValueChange.create("varchar(20)", "varchar(50)"));
        event.defaultChange(ValueChange.create(null, "CURRENT_TIMESTAMP"));
        assertSql("modify `amount` varchar(50) default 'CURRENT_TIMESTAMP'");
    }

    @Test
    void modifyAttributesWithoutDefault() {
        event.dataType(ValueChange.create("int", "bigint"))
                .nullable(ValueChange.create(false, true))
                .comment(ValueChange.create("old", "updated"));
        assertSql("modify `amount` bigint null comment 'updated'");
    }
}
