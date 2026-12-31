package io.tapdata.oceanbase.cdc;

/** Port of logminer-core SqlCommentUtils with MySQL comment rules. */
public final class SqlCommentUtils {
    private SqlCommentUtils() {
    }

    /**
     * Removes line and block comments while preserving quoted values, quoted
     * identifiers, and line breaks so comment text cannot affect DDL routing.
     */
    public static String removeComments(String sql) {
        StringBuilder result = new StringBuilder(sql.length());
        char quote = 0;
        boolean lineComment = false;
        boolean blockComment = false;
        for (int i = 0; i < sql.length(); i++) {
            char current = sql.charAt(i);
            char next = i + 1 < sql.length() ? sql.charAt(i + 1) : 0;

            if (lineComment) {
                if (current == '\n' || current == '\r') {
                    lineComment = false;
                    result.append(current);
                } else {
                    result.append(' ');
                }
            } else if (blockComment) {
                if (current == '*' && next == '/') {
                    result.append("  ");
                    i++;
                    blockComment = false;
                } else {
                    result.append(current == '\n' || current == '\r' ? current : ' ');
                }
            } else if (quote != 0) {
                result.append(current);
                if (current == quote) {
                    if (next == quote) {
                        result.append(next);
                        i++;
                    } else {
                        quote = 0;
                    }
                } else if (quote != '`' && current == '\\' && next != 0) {
                    result.append(next);
                    i++;
                }
            } else if (current == '\'' || current == '"' || current == '`') {
                quote = current;
                result.append(current);
            } else if (current == '/' && next == '*') {
                // Executable comments are SQL. Never silently erase them or malformed input.
                int end = sql.indexOf("*/", i + 2);
                if (end < 0) return result.append(sql.substring(i)).toString();
                if (sql.startsWith("/*!", i)) {
                    result.append(sql, i, end + 2);
                    i = end + 1;
                    continue;
                }
                result.append("  ");
                i++;
                blockComment = true;
            } else if (current == '#') {
                result.append(' ');
                lineComment = true;
            } else if (current == '-' && next == '-' && i + 2 < sql.length()
                    && Character.isWhitespace(sql.charAt(i + 2))) {
                result.append("  ");
                i++;
                lineComment = true;
            } else {
                result.append(current == '\uFEFF' ? ' ' : current);
            }
        }
        return result.toString();
    }
}
