package io.tapdata.connector.mysql.ddl.ccj;

import io.tapdata.common.util.SqlCommentUtils;
import java.util.regex.Pattern;
import io.tapdata.common.ddl.DDLFilter;
import io.tapdata.common.ddl.type.DDLParserType;
import io.tapdata.common.ddl.type.DDLType;

public class MysqlDDLFilter extends DDLFilter {
    // The factory classifies the statement before invoking filterDDL.
    @Override
    public DDLType testAndGetType(DDLParserType parser, String ddl) {
        return super.testAndGetType(parser, SqlCommentUtils.removeMysqlComments(ddl).trim());
    }

    // Keep quoted identifiers and literals intact while stripping parser-unsupported positions.
    private static final Pattern FIRST = Pattern.compile(
            "(?is)('(?:\\\\.|''|[^'\\\\])*'|\"(?:\\\\.|\"\"|[^\"\\\\])*\"|`(?:``|[^`])*`)|\\s+FIRST(?=\\s*(?:,|;?$))");

    @Override
    public String filterDDL(DDLType type, String ddl) {
        ddl = SqlCommentUtils.removeMysqlComments(ddl).trim();
        switch (type.getType()) {
            case ADD_COLUMN:
            case MODIFY_COLUMN:
            case CHANGE_COLUMN:
                return FIRST.matcher(ddl).replaceAll("$1");
        }
        return super.filterDDL(type, ddl);
    }
}
