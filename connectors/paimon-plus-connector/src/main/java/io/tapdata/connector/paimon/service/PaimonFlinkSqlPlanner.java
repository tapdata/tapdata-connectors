package io.tapdata.connector.paimon.service;

import org.apache.calcite.config.Lex;
import org.apache.calcite.sql.*;
import org.apache.calcite.sql.fun.SqlCase;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.flink.sql.parser.impl.FlinkSqlParserImpl;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.RowType;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;
import java.util.stream.Collectors;

/** Bind a single physical table. Only SQL rendered from validated nodes reaches Flink. */
final class PaimonFlinkSqlPlanner {
    private static final SqlParser.Config PARSER = SqlParser.config().withLex(Lex.JAVA)
            .withParserFactory(FlinkSqlParserImpl.FACTORY);
    private static final Set<String> AGGREGATES = set("SUM", "AVG", "MIN", "MAX", "COUNT");
    private static final Set<String> NUMERIC = set("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL");
    private final SqlSelect select;
    private final SqlNode where;
    private final SqlNodeList order;
    final String table;
    final boolean scalar;
    private final String sql;
    private RowType schema;
    private final Set<String> keys = new HashSet<>();
    private final Set<String> columns = new LinkedHashSet<>();
    private final List<String> groups = new ArrayList<>();
    private final List<Item> items = new ArrayList<>();
    private final Map<String, String> floatingColumns = new HashMap<>();

    private static String floatingKey(String expr) { return "tap_float_key(CAST(" + expr + " AS DOUBLE))"; }

    private static String floatingValue(String key, String type) {
        return "CAST(tap_float_value(" + key + ") AS " + type + ")";
    }

    private static Set<String> set(String... values) { return new HashSet<>(Arrays.asList(values)); }
    private static void require(boolean valid, String reason) {
        if (!valid) throw new IllegalArgumentException("Unsupported Paimon SELECT: " + reason);
    }

    static String quote(String name) { return "`" + name.replace("`", "``") + "`"; }

    // Keep literals opaque. Translate legacy identifier delimiters only outside strings.
    private static String normalize(String raw) {
        require(raw != null, "missing SQL");
        StringBuilder out = new StringBuilder();
        boolean afterFrom = false;
        for (int i = 0; i < raw.length();) {
            char c = raw.charAt(i++);
            if (c == '-' && raw.startsWith("-", i)) {
                while (i < raw.length() && raw.charAt(i) != '\n' && raw.charAt(i) != '\r') i++;
                out.append(' ');
            } else if (c == '/' && raw.startsWith("*", i)) {
                int end = raw.indexOf("*/", i + 1);
                require(end >= 0 && !raw.startsWith("*+", i), "hint or unterminated comment");
                out.append(' ');
                i = end + 2;
            } else if (c == '"' || c == '`' || c == '[' || c == '\'') {
                afterFrom = false;
                char end = c == '[' ? ']' : c;
                int start = i - 1;
                StringBuilder token = new StringBuilder();
                while (true) {
                    require(i < raw.length(), "unterminated quote");
                    char next = raw.charAt(i++);
                    if (next == end) {
                        if (i == raw.length() || raw.charAt(i) != end) break;
                        require(c != '"', "ambiguous double quote");
                        i++;
                    }
                    token.append(next);
                }
                out.append(c == '\'' ? raw.substring(start, i) : quote(token.toString()));
            } else if (Character.isJavaIdentifierPart(c)) {
                int start = i - 1;
                while (i < raw.length() && Character.isJavaIdentifierPart(raw.charAt(i))) i++;
                String word = raw.substring(start, i);
                // LARGE is reserved by Flink. Preserve the spelling of this legacy table name.
                out.append(afterFrom && "large".equalsIgnoreCase(word) ? quote(word) : word);
                afterFrom = "FROM".equalsIgnoreCase(word);
            } else {
                if (!Character.isWhitespace(c)) afterFrom = false;
                out.append(c == '\t' ? ' ' : c);
            }
        }
        return out.toString();
    }

    PaimonFlinkSqlPlanner(String raw) {
        String text = normalize(raw);
        SqlNodeList statements;
        boolean reservedAlias = false;
        try {
            try {
                statements = SqlParser.create(text, PARSER).parseStmtList();
            } catch (SqlParseException e) {
                java.util.regex.Matcher alias = java.util.regex.Pattern.compile("(?i)\\)\\s+AS\\s+(COUNT)\\s*;?\\s*\\z").matcher(text);
                if (!alias.find()) throw e;
                text = text.substring(0, alias.start(1)) + "`COUNT`" + text.substring(alias.end(1));
                reservedAlias = true;
                statements = SqlParser.create(text, PARSER).parseStmtList();
            }
        } catch (SqlParseException | RuntimeException e) {
            throw new IllegalArgumentException("Invalid Paimon SELECT syntax", e);
        }
        sql = text;
        require(statements.size() == 1, "one statement required");
        SqlNode root = statements.get(0);
        if (root instanceof SqlOrderBy) {
            SqlOrderBy sorted = (SqlOrderBy) root;
            require(sorted.fetch == null && sorted.offset == null, "pagination");
            root = sorted.query;
            order = sorted.orderList;
        } else order = SqlNodeList.EMPTY;
        select = plain(root);
        SqlNode first = select.getSelectList().get(0);
        scalar = order.isEmpty() && select.getGroup() == null && select.getSelectList().size() == 1
                && countOne(unalias(first));
        SqlNode from = select.getFrom();
        SqlSelect source = select;
        if (scalar && from != null && (from instanceof SqlSelect || from.getKind() == SqlKind.AS)) {
            require(select.getWhere() == null, "COUNT wrapper outer WHERE");
            if (from.getKind() == SqlKind.AS) {
                SqlCall wrapper = (SqlCall) from;
                require(wrapper.operandCount() == 2, "COUNT wrapper alias");
                simple(wrapper.operand(1));
                from = wrapper.operand(0);
            }
            source = plain(from);
            require(star(source) && source.getGroup() == null, "COUNT wrapper must contain SELECT *");
        }
        require(!reservedAlias || source != select, "reserved alias");
        table = simple(source.getFrom());
        require(!table.contains("$") && !table.contains("@") && !table.contains(".") && !table.contains("/")
                && !table.contains("\\") && !table.contains("#"), "system, branch or qualified table");
        where = source.getWhere();
    }

    private static SqlSelect plain(SqlNode node) {
        require(node instanceof SqlSelect, "only SELECT");
        SqlSelect s = (SqlSelect) node;
        require(!s.isDistinct() && s.getHaving() == null && s.getFetch() == null && s.getOffset() == null
                && (s.getHints() == null || s.getHints().isEmpty()) && s.getWindowList().isEmpty()
                && (s.getOrderList() == null || s.getOrderList().isEmpty()), "SELECT modifier");
        return s;
    }

    private static String simple(SqlNode n) {
        require(n instanceof SqlIdentifier && ((SqlIdentifier) n).isSimple(), "expected a simple identifier");
        return ((SqlIdentifier) n).getSimple();
    }

    private static boolean star(SqlSelect s) {
        return s.getSelectList().size() == 1 && isStar(s.getSelectList().get(0));
    }

    private static boolean isStar(SqlNode n) {
        return n instanceof SqlIdentifier && ((SqlIdentifier) n).isStar() && ((SqlIdentifier) n).names.size() == 1;
    }

    private static SqlNode unalias(SqlNode n) { return n.getKind() == SqlKind.AS ? ((SqlCall) n).operand(0) : n; }

    private static boolean countOne(SqlNode node) {
        if (!(node instanceof SqlCall)) return false;
        SqlCall call = (SqlCall) node;
        return "COUNT".equals(op(call)) && call.getFunctionQuantifier() == null && call.operandCount() == 1
                && call.operand(0) instanceof SqlNumericLiteral && "1".equals(call.operand(0).toString());
    }

    private static String op(SqlCall call) {
        SqlOperator operator = call.getOperator();
        if (operator instanceof SqlUnresolvedFunction) simple(((SqlUnresolvedFunction) operator).getSqlIdentifier());
        return operator.getName().toUpperCase(Locale.ROOT);
    }

    static final class Item {
        final String label, expression;
        final boolean exact, date, aggregate;
        Item(String label, String expression, boolean aggregate, boolean exact, boolean date) {
            this.label = label;
            this.expression = expression;
            this.aggregate = aggregate;
            this.exact = exact;
            this.date = date;
        }
    }

    static final class Plan {
        final String input, output;
        final List<Item> items;
        final List<String> groups;
        final boolean aggregate, ordered, scalar, legacy;
        Plan(PaimonFlinkSqlPlanner p, String input, String output, boolean aggregate) {
            this.input = input;
            this.output = output;
            this.aggregate = aggregate;
            items = Collections.unmodifiableList(new ArrayList<>(p.items));
            groups = Collections.unmodifiableList(new ArrayList<>(p.groups));
            scalar = p.scalar;
            ordered = !p.order.isEmpty();
            legacy = scalar || (!aggregate && !ordered && star(p.select));
        }
    }

    Plan bind(RowType type, List<String> partitions, List<String> primary, boolean allowFullScan) {
        require(schema == null, "plan already bound");
        schema = type;
        keys.addAll(partitions);
        if (!primary.isEmpty()) keys.add(primary.get(0));
        Predicate filter = where == null ? new Predicate("", false) : condition(where);
        require(allowFullScan || scalar || filter.prunes, keys.isEmpty()
                ? "table has no partition key or primary key. Set params.allowFullScan=true only for an intentional scan"
                : "requires a filter on a partition key or leading primary key in every OR branch, or params.allowFullScan=true");
        if (select.getGroup() != null) {
            require(!select.getGroup().isEmpty(), "empty GROUP BY");
            for (SqlNode node : select.getGroup()) {
                require(node instanceof SqlIdentifier || node.getKind() == SqlKind.CAST, "group key");
                groups.add(expression(node));
            }
        }
        if (star(select)) {
            require(groups.isEmpty(), "grouped star");
            for (String name : type.getFieldNames()) items.add(new Item(name, column(name), false, false, false));
        } else {
            for (SqlNode node : select.getSelectList()) items.add(item(node));
        }
        boolean aggregate = !groups.isEmpty() || items.stream().anyMatch(i -> i.aggregate);
        Set<String> labels = new HashSet<>();
        List<String> outputs = new ArrayList<>();
        for (Item item : items) {
            require(labels.add(item.label), "duplicate result label");
            require(!aggregate || item.aggregate || groups.contains(item.expression), "projection absent from GROUP BY");
            String expression = item.expression;
            if (!item.aggregate && aggregate && floatingColumns.containsKey(expression)) {
                expression = floatingValue(floatingKey(expression), floatingColumns.get(expression));
            }
            outputs.add(expression + " AS " + quote("c" + outputs.size()));
        }
        List<String> sorts = new ArrayList<>();
        for (SqlNode node : order) sorts.add(sort(node));
        if (columns.isEmpty()) columns.add(type.getFieldNames().get(0));
        String input = "SELECT " + columns.stream().map(PaimonFlinkSqlPlanner::quote).collect(Collectors.joining(", "))
                + " FROM " + quote(table) + " /*+ OPTIONS('scan.parallelism'='1') */"
                + (where == null ? "" : " WHERE " + filter.text);
        String output = "SELECT " + String.join(", ", outputs) + " FROM `checked_input`"
                + (groups.isEmpty() ? "" : " GROUP BY " + groups.stream()
                        .map(key -> floatingColumns.containsKey(key) ? floatingKey(key) : key).collect(Collectors.joining(", ")));
        if (!sorts.isEmpty()) output = "SELECT * FROM (" + output + ") AS `r` ORDER BY " + String.join(", ", sorts);
        return new Plan(this, input, output, aggregate);
    }

    private String sort(SqlNode node) {
        boolean last = node.getKind() == SqlKind.NULLS_LAST;
        boolean first = node.getKind() == SqlKind.NULLS_FIRST;
        if (last || first) node = ((SqlCall) node).operand(0);
        boolean desc = node.getKind() == SqlKind.DESCENDING;
        if (desc) node = ((SqlCall) node).operand(0);
        int index = -1;
        if (node instanceof SqlNumericLiteral) {
            index = ((SqlNumericLiteral) node).intValue(true) - 1;
        } else {
            if (node instanceof SqlIdentifier && ((SqlIdentifier) node).isSimple()) {
                String name = simple(node);
                for (int i = 0; i < items.size(); i++) {
                    String label = items.get(i).label;
                    if (((SqlIdentifier) node).isComponentQuoted(0) ? label.equals(name) : label.equalsIgnoreCase(name)) {
                        require(index < 0, "ambiguous sort alias");
                        index = i;
                    }
                }
            }
            if (index < 0) {
                String expr = item(node).expression;
                for (int i = 0; i < items.size(); i++) if (items.get(i).expression.equals(expr)) index = i;
            }
        }
        require(index >= 0 && index < items.size(), "ORDER BY must reference a selected expression");
        String key = quote("c" + index);
        if (items.get(index).exact) key = "tap_decimal_key(" + key + ")";
        if (floatingColumns.containsKey(items.get(index).expression)) key = floatingKey(key);
        return key + (desc ? " DESC" : " ASC") + (first || !last && !desc ? " NULLS FIRST" : " NULLS LAST");
    }

    private String original(SqlNode node) {
        org.apache.calcite.sql.parser.SqlParserPos pos = node.getParserPosition();
        String[] lines = sql.split("\\r\\n|\\r|\\n", -1);
        int start = pos.getLineNum() - 1, end = pos.getEndLineNum() - 1;
        StringBuilder label = new StringBuilder();
        for (int i = start; i <= end; i++) {
            if (i != start) label.append(' ');
            label.append(lines[i], i == start ? pos.getColumnNum() - 1 : 0,
                    i == end ? pos.getEndColumnNum() : lines[i].length());
        }
        return label.toString();
    }

    private Item item(SqlNode node) {
        SqlNode value = unalias(node);
        String label = value == node ? original(value) : simple(((SqlCall) node).operand(1));
        if (value instanceof SqlCall) {
            SqlCall call = (SqlCall) value;
            String name = op(call);
            if (AGGREGATES.contains(name)) {
                require(call.operandCount() == 1 && (call.getFunctionQuantifier() == null
                        || "ALL".equals(call.getFunctionQuantifier().toString())), "aggregate argument");
                SqlNode arg = call.operand(0);
                boolean exact = name.equals("SUM") || name.equals("AVG");
                String rendered;
                if (name.equals("COUNT") && (isStar(arg) || countOne(value))) rendered = "*";
                else {
                    require(arg instanceof SqlIdentifier || arg.getKind() == SqlKind.CAST || exact && arg instanceof SqlCase, "aggregate argument");
                    if (exact && !(arg instanceof SqlCase)) {
                        require(arg instanceof SqlIdentifier && NUMERIC.contains(root(type(arg))), "numeric aggregate required");
                    }
                    rendered = exact && arg instanceof SqlCase ? caseSql((SqlCase) arg, true) : expression(arg);
                }
                String result = exact ? "tap_" + name + "(CAST(" + rendered + " AS STRING))" : name + "(" + rendered + ")";
                if (("MIN".equals(name) || "MAX".equals(name)) && floatingColumns.containsKey(rendered)) {
                    result = floatingValue(name + "(" + floatingKey(rendered) + ")", floatingColumns.get(rendered));
                    floatingColumns.put(result, floatingColumns.get(rendered));
                }
                if (("MIN".equals(name) || "MAX".equals(name)) && arg instanceof SqlIdentifier
                        && Arrays.asList("BINARY", "VARBINARY").contains(root(type(arg)))) {
                    result = "tap_binary_value(" + name + "(tap_binary_key(" + rendered + ")))";
                }
                return new Item(label, result, true, exact, arg.getKind() == SqlKind.CAST);
            }
        }
        return new Item(label, expression(value), false, false, value.getKind() == SqlKind.CAST);
    }

    private String name(SqlNode node) {
        require(node instanceof SqlIdentifier && !((SqlIdentifier) node).isStar(), "physical column expected");
        List<String> parts = ((SqlIdentifier) node).names;
        require(parts.size() == 1 || parts.size() == 2 && parts.get(0).equals(table), "foreign column");
        return parts.get(parts.size() - 1);
    }

    private DataType type(SqlNode node) {
        String name = name(node);
        int index = schema.getFieldNames().indexOf(name);
        require(index >= 0, "unknown column " + name);
        return schema.getTypeAt(index);
    }

    private static String root(DataType dataType) { return dataType.getTypeRoot().name(); }

    private String column(String name) {
        int index = schema.getFieldNames().indexOf(name);
        require(index >= 0, "unknown column " + name);
        require(!Arrays.asList("ROW","MAP","MULTISET","ARRAY","VARIANT").contains(root(schema.getTypeAt(index))), "complex type");
        columns.add(name);
        String column = quote(name);
        String kind = root(schema.getTypeAt(index));
        if (kind.equals("FLOAT") || kind.equals("DOUBLE")) floatingColumns.put(column, kind);
        return column;
    }

    private String caseSql(SqlCase c, boolean exact) {
        require(c.getValueOperand() == null, "searched CASE required");
        StringBuilder text = new StringBuilder("CASE");
        List<SqlNode> results = new ArrayList<>(c.getThenOperands().getList());
        results.add(c.getElseOperand());
        for (int i = 0; i < results.size(); i++) {
            if (i < c.getWhenOperands().size()) text.append(" WHEN ").append(condition(c.getWhenOperands().get(i)).text).append(" THEN ");
            else text.append(" ELSE ");
            SqlNode result = results.get(i);
            if (result == null || result.getKind() == SqlKind.LITERAL && ((SqlLiteral) result).getValue() == null) {
                text.append("NULL");
            } else if (exact) {
                // Cast each arm independently, before Flink can coerce the CASE to a narrower decimal.
                require(result instanceof SqlNumericLiteral || result instanceof SqlIdentifier && NUMERIC.contains(root(type(result))),
                        "numeric CASE branch required");
                text.append("CAST(").append(expression(result)).append(" AS STRING)");
            } else text.append(expression(result));
        }
        return text.append(" END").toString();
    }

    private String expression(SqlNode n) {
        if (n instanceof SqlIdentifier) return column(name(n));
        if (n instanceof SqlLiteral) return literal(n, null);
        require(n instanceof SqlCall, "scalar expression");
        SqlCall c = (SqlCall) n;
        String op = op(c);
        switch (c.getKind()) {
            case CAST:
                require("DATE".equalsIgnoreCase(c.operand(1).toString())
                        && Arrays.asList("DATE", "TIMESTAMP_WITHOUT_TIME_ZONE").contains(root(type(c.operand(0)))), "CAST AS DATE");
                return "CAST(" + column(name(c.operand(0))) + " AS DATE)";
            case PLUS: case MINUS: case TIMES: case DIVIDE:
                return "(" + expression(c.operand(0)) + " " + op + " " + expression(c.operand(1)) + ")";
            case CASE: return caseSql((SqlCase) c, false);
            case OTHER_FUNCTION: case COALESCE:
                require(c.getFunctionQuantifier() == null && ("UPPER".equals(op) && c.operandCount() == 1
                        || "COALESCE".equals(op) && c.operandCount() >= 2), "unsupported function");
                return op + "(" + c.getOperandList().stream().map(this::expression).collect(Collectors.joining(", ")) + ")";
            default: throw new IllegalArgumentException("Unsupported projection " + op);
        }
    }

    private static final class Predicate {
        final String text;
        final boolean prunes;
        Predicate(String text, boolean prunes) { this.text = text; this.prunes = prunes; }
    }

    private Predicate condition(SqlNode node) {
        return condition(node, false);
    }

    private Predicate condition(SqlNode node, boolean underNot) {
        require(node instanceof SqlCall, "predicate expected");
        SqlCall c = (SqlCall) node;
        SqlNode left = c.operand(0);
        String operator = op(c);
        switch (c.getKind()) {
            case AND: case OR:
                Predicate a = condition(left, underNot), b = condition(c.operand(1), underNot);
                return new Predicate("(" + a.text + " " + operator + " " + b.text + ")",
                        c.getKind() == SqlKind.AND ? a.prunes || b.prunes : a.prunes && b.prunes);
            case NOT: return new Predicate("NOT (" + condition(left, true).text + ")", false);
            case EQUALS: case NOT_EQUALS: case LESS_THAN: case GREATER_THAN: case LESS_THAN_OR_EQUAL: case GREATER_THAN_OR_EQUAL:
                SqlNode right = c.operand(1);
                if (!(left instanceof SqlIdentifier) && !(right instanceof SqlIdentifier)) {
                    return new Predicate(literal(left, null) + " " + operator + " " + literal(right, null), false);
                }
                if (!(left instanceof SqlIdentifier)) {
                    SqlNode swap = left;
                    left = right;
                    right = swap;
                    if (c.getKind() != SqlKind.NOT_EQUALS) operator = operator.replace('<', '~').replace('>', '<').replace('~', '>');
                }
                return new Predicate(column(name(left)) + " " + operator + " " + literal(right, type(left)),
                        keys.contains(name(left)) && c.getKind() != SqlKind.NOT_EQUALS && !SqlUtil.isNullLiteral(right, true));
            case IS_NULL: case IS_NOT_NULL:
                return new Predicate(column(name(left)) + " " + operator, keys.contains(name(left)) && c.getKind() == SqlKind.IS_NULL);
            case IN: case NOT_IN:
                require(c.operand(1) instanceof SqlNodeList, "literal IN list required");
                List<String> values = new ArrayList<>();
                for (SqlNode value : (SqlNodeList) c.operand(1)) values.add(literal(value, type(left)));
                require(!values.isEmpty() && !values.contains("NULL"), "empty or null IN");
                return new Predicate(column(name(left)) + " " + operator + " (" + String.join(", ", values) + ")",
                        keys.contains(name(left)) && c.getKind() == SqlKind.IN);
            case BETWEEN:
                require(!operator.contains("SYMMETRIC") || operator.contains("ASYMMETRIC"), "symmetric BETWEEN");
                boolean negated = operator.startsWith("NOT");
                return new Predicate(column(name(left)) + (negated ? " NOT" : "") + " BETWEEN "
                        + literal(c.operand(1), type(left)) + " AND " + literal(c.operand(2), type(left)),
                        keys.contains(name(left)) && !negated);
            case LIKE:
                require(c.operandCount() == 2 && c.operand(1) instanceof SqlCharStringLiteral
                        && ("LIKE".equals(operator) || "NOT LIKE".equals(operator)), "LIKE pattern");
                String pattern = ((SqlCharStringLiteral) c.operand(1)).getValueAs(String.class);
                require(pattern.matches("%?[^%_]*%?"), "LIKE supports only leading or trailing percent");
                if (pattern.contains("%")) {
                    // Legacy startsWith/endsWith/contains predicates could not be negated, even inside NOT (...).
                    require(!underNot && "LIKE".equals(operator), "cannot negate wildcard LIKE");
                } else {
                    operator = "NOT LIKE".equals(operator) ? "<>" : "=";
                }
                return new Predicate(column(name(left)) + " " + operator + " " + string(pattern), false);
            default: throw new IllegalArgumentException("Unsupported Paimon predicate " + operator);
        }
    }

    private static String string(String text) { return "'" + text.replace("'", "''") + "'"; }

    private String literal(SqlNode node, DataType target) {
        if (node.getKind() == SqlKind.CAST) {
            SqlCall cast = (SqlCall) node;
            require(Arrays.asList("DATE","TIMESTAMP").contains(cast.operand(1).toString())
                    && cast.operand(0) instanceof SqlCharStringLiteral && target != null, "literal cast");
            node = cast.operand(0);
        }
        String kind = target == null ? "" : root(target);
        if (node instanceof SqlCharStringLiteral || node instanceof SqlDateLiteral || node instanceof SqlTimestampLiteral) {
            String value = node instanceof SqlCharStringLiteral ? ((SqlLiteral) node).getValueAs(String.class)
                    : ((SqlLiteral) node).getValue().toString();
            if (kind.equals("DATE")) return "DATE " + string(LocalDate.parse(value).toString());
            if (kind.startsWith("TIMESTAMP")) {
                LocalDateTime time = value.length() == 10 ? LocalDate.parse(value).atStartOfDay() : LocalDateTime.parse(value.replace(' ', 'T'));
                return "TIMESTAMP " + string(time.toLocalDate() + " " + time.toLocalTime().withNano(0).format(
                        java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss")) + String.format(Locale.ROOT, ".%09d", time.getNano()));
            }
            if (!NUMERIC.contains(kind)) return string(value);
            return number(value, target);
        }
        if (node instanceof SqlNumericLiteral) return number(original(node), target);
        if (node.getKind() == SqlKind.PLUS_PREFIX || node.getKind() == SqlKind.MINUS_PREFIX) {
            SqlNode child = ((SqlCall) node).operand(0);
            require(child instanceof SqlNumericLiteral, "signed number");
            return number((node.getKind() == SqlKind.MINUS_PREFIX ? "-" : "") + original(child), target);
        }
        if (node instanceof SqlLiteral && ((SqlLiteral) node).getValue() instanceof Boolean) return node.toString();
        if (target == null && SqlUtil.isNullLiteral(node, false)) return "NULL";
        throw new IllegalArgumentException("Expected a typed literal");
    }

    private static String number(String text, DataType target) {
        String kind = target == null ? "" : root(target);
        try {
            BigDecimal value = new BigDecimal(text.replace(" ", "")).stripTrailingZeros();
            long integerDigits = (long) value.precision() - value.scale();
            if (value.scale() > 324 || integerDigits > 309) throw new ArithmeticException("exponent out of range");
            switch (kind) {
                case "TINYINT": return Byte.toString(value.byteValueExact());
                case "SMALLINT": return Short.toString(value.shortValueExact());
                case "INTEGER": return Integer.toString(value.intValueExact());
                case "BIGINT": return Long.toString(value.longValueExact());
                case "DECIMAL":
                    DecimalType d = (DecimalType) target;
                    if (value.signum() != 0 && integerDigits > d.getPrecision() - d.getScale()) throw new ArithmeticException("precision");
                    value = value.setScale(d.getScale(), RoundingMode.UNNECESSARY);
                    return "CAST(" + string(value.toPlainString()) + " AS DECIMAL(" + d.getPrecision() + "," + d.getScale() + "))";
                case "FLOAT": case "DOUBLE":
                    if (!Double.isFinite(value.doubleValue()) || kind.equals("FLOAT") && !Float.isFinite(value.floatValue()))
                        throw new ArithmeticException("non-finite");
                    return "CAST(" + string(value.toString()) + " AS " + kind + ")";
                default:
                    require(Math.max(value.scale(), integerDigits) <= 38 && value.precision() <= 38, "numeric precision");
                    return value.toPlainString();
            }
        } catch (NumberFormatException | ArithmeticException failure) {
            throw new IllegalArgumentException("Literal " + text + " is not representable as " + target
                    + ", integer columns accept only whole numbers within range", failure);
        }
    }
}
