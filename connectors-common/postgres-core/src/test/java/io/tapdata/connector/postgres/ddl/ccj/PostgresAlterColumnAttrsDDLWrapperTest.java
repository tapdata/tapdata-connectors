package io.tapdata.connector.postgres.ddl.ccj;

import io.tapdata.common.ddl.ccj.CCJBaseDDLWrapper.CCJDDLWrapperConfig;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.statement.alter.Alter;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PostgresAlterColumnAttrsDDLWrapperTest {
    @Test
    void onlySkipRenameWhenAllAttributesMatch() throws Exception {
        TapTable table = new TapTable("t").add(new TapField("a", "bigint")
                .nullable(false).defaultValue("1").comment("old"));
        PostgresAlterColumnAttrsDDLWrapper wrapper = new PostgresAlterColumnAttrsDDLWrapper();
        wrapper.init(CCJDDLWrapperConfig.create().split("`"));
        for (String specs : new String[]{"NOT NULL DEFAULT 1 COMMENT 'old'",
                "NOT NULL DEFAULT 2 COMMENT 'old'", "NOT NULL DEFAULT 1 COMMENT 'new'",
                "NULL DEFAULT 1 COMMENT 'old'"}) {
            Alter ddl = (Alter) CCJSqlParserUtil.parse("ALTER TABLE t CHANGE COLUMN a b bigint " + specs);
            List<TapDDLEvent> events = new ArrayList<>();
            wrapper.wrap(ddl, key -> table, events::add);
            assertEquals(specs.equals("NOT NULL DEFAULT 1 COMMENT 'old'") ? 0 : 1, events.size(), specs);
        }
    }
}
