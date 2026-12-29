package io.tapdata.connector.mysql.ddl.ccj;

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import io.tapdata.common.ddl.DDLFilter;
import io.tapdata.common.ddl.type.DDLParserType;
import io.tapdata.common.ddl.type.DDLType;

public class MysqlDDLFilter extends DDLFilter {
    private static final Pattern TOKEN = Pattern.compile(
            "(?s)'(?:\\\\.|''|[^'\\\\])*+'|\"(?:\\\\.|\"\"|[^\"\\\\])*+\"|`(?:``|[^`])*+`"
                    + "|(?:#|--(?=[\\s\\p{Cntrl}]))[^\\r\\n]*|/\\*.*?\\*/");

    // The factory classifies the statement before invoking filterDDL.
    @Override
    public DDLType testAndGetType(DDLParserType parser, String ddl) {
        return super.testAndGetType(parser, withoutComments(ddl));
    }

    private static String withoutComments(String ddl) {
        Matcher tokens = TOKEN.matcher(ddl);
        StringBuilder sql = new StringBuilder();
        int start = 0;
        while (tokens.find()) {
            char c = ddl.charAt(tokens.start());
            if (c == '\'' || c == '"' || c == '`') {
                continue;
            }
            // Only the source knows whether version-gated SQL ran. Preserve it for unknown DDL handling.
            if (ddl.startsWith("/*!", tokens.start())) {
                throw new IllegalArgumentException("Executable MySQL comment requires source version");
            }
            sql.append(ddl, start, tokens.start()).append(' ');
            start = tokens.end();
        }
        return start == 0 ? ddl : sql.append(ddl, start, ddl.length()).toString().trim();
    }


    // Keep quoted identifiers and literals intact while stripping parser-unsupported positions.
    private static final Pattern FIRST = Pattern.compile(
            "(?is)('(?:\\\\.|''|[^'\\\\])*'|\"(?:\\\\.|\"\"|[^\"\\\\])*\"|`(?:``|[^`])*`)|\\s+FIRST(?=\\s*(?:,|;?$))");

    @Override
    public String filterDDL(DDLType type, String ddl) {
        ddl = withoutComments(ddl);
        switch (type.getType()) {
            case ADD_COLUMN:
            case MODIFY_COLUMN:
            case CHANGE_COLUMN:
                return FIRST.matcher(ddl).replaceAll("$1");
        }
        return super.filterDDL(type, ddl);
    }
}
