package io.tapdata.connector.mysql.ddl.ccj;

import java.util.regex.Pattern;
import io.tapdata.common.ddl.DDLFilter;
import io.tapdata.common.ddl.type.DDLType;

public class MysqlDDLFilter extends DDLFilter {

    // Keep quoted identifiers and literals intact while stripping parser-unsupported positions.
    private static final Pattern FIRST = Pattern.compile(
            "(?is)('(?:\\\\.|''|[^'\\\\])*'|\"(?:\\\\.|\"\"|[^\"\\\\])*\"|`(?:``|[^`])*`)|\\s+FIRST(?=\\s*(?:,|;?$))");

    @Override
    public String filterDDL(DDLType type, String ddl) {
        switch (type.getType()) {
            case ADD_COLUMN:
            case MODIFY_COLUMN:
            case CHANGE_COLUMN:
                return FIRST.matcher(ddl).replaceAll("$1");
        }
        return super.filterDDL(type, ddl);
    }
}
