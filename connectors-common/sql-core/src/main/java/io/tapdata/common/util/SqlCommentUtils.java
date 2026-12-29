package io.tapdata.common.util;

/** SQL comment handling shared by CDC DDL parsers. */
public final class SqlCommentUtils {
    private SqlCommentUtils() {
    }

    /**
     * Removes line and block comments while preserving quoted values, quoted
     * identifiers, and line breaks so comment text cannot affect DDL routing.
     */
    public static String removeComments(String sql) {
        return removeComments(sql, false);
    }

    /** Reject executable comments so the reader can report the original DDL as unknown. */
    public static String removeMysqlComments(String sql) {
        return removeComments(sql, true);
    }

    private static String removeComments(String sql, boolean mysql) {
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
                } else if ((quote == '\'' || (mysql && quote == '"')) && current == '\\' && next != 0) {
                    result.append(next);
                    i++;
                }
            } else if (current == '\'' || current == '"' || current == '`' || (!mysql && current == '[')) {
                quote = current == '[' ? ']' : current;
                result.append(current);
            } else if (current == '/' && next == '*') {
                if (mysql && sql.startsWith("/*!", i)) {
                    throw new IllegalArgumentException("Executable MySQL comment requires source version");
                }
                result.append("  ");
                i++;
                blockComment = true;
            } else if (mysql && current == '#') {
                result.append(' ');
                lineComment = true;
            } else if (current == '-' && next == '-' && (!mysql || followsWithSpace(sql, i + 2))) {
                result.append("  ");
                i++;
                lineComment = true;
            } else {
                result.append(current);
            }
        }
        return result.toString();
    }

    private static boolean followsWithSpace(String sql, int index) {
        return index < sql.length() && (Character.isWhitespace(sql.charAt(index))
                || Character.isISOControl(sql.charAt(index)));
    }
}
