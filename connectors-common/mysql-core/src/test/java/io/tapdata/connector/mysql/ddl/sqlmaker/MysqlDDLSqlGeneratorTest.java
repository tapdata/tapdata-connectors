package io.tapdata.connector.mysql.ddl.sqlmaker;

import io.tapdata.common.CommonDbConfig;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MysqlDDLSqlGeneratorTest {
    private final TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent().fieldName("amount");

    private void assertSql(String clause) {
        CommonDbConfig config = new CommonDbConfig();
        config.setDatabase("shop");
        event.setTableId("orders");
        assertEquals(Collections.singletonList("alter table `shop`.`orders` " + clause),
                new MysqlDDLSqlGenerator("8.0.43", null).alterColumnAttr(config, event));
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
    void defaultChangeCombined() {
        event.dataType(ValueChange.create("int", "bigint")).defaultChange(ValueChange.create(7, 9));
        assertSql("modify `amount` bigint default 9");
    }
}
