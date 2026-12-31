package io.tapdata.connector.paimon.service;

import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonSqlQueryParserTest {

    private static final RowType ROW_TYPE = RowType.of(
            new DataType[]{DataTypes.INT(), DataTypes.STRING(), DataTypes.STRING()},
            new String[]{"id", "category", "nullable_value"});

    static PaimonFlinkSqlPlanner.Plan plan(String sql, RowType type) {
        return new PaimonFlinkSqlPlanner(sql).bind(type, java.util.List.of(), java.util.List.of(), true);
    }

    @Test
    void bindsWhereBeforeAggregationAndProjectsOnlyRequiredColumns() {
        PaimonFlinkSqlPlanner.Plan query = plan("SELECT id FROM orders WHERE category = 'A' AND id >= 2", ROW_TYPE);
        assertTrue(query.input.contains("`category` = 'A' AND `id` >= 2"));
        assertFalse(query.input.contains("nullable_value"));
        assertFalse(query.output.contains("WHERE"));
        assertFalse(query.scalar);
    }

    @Test
    void parsesCountWrapperAndNullPredicate() {
        PaimonFlinkSqlPlanner.Plan query = plan(
                "SELECT COUNT(1) FROM (SELECT * FROM orders WHERE nullable_value IS NULL) AS COUNT", ROW_TYPE);
        assertTrue(query.scalar);
        assertTrue(query.input.contains("`nullable_value` IS NULL"));
        assertTrue(query.output.contains("COUNT(*)"));
    }

    @Test
    void allowsOnlySimpleCountWrappersWithOptionalAlias() {
        for (String alias : java.util.List.of("", " AS COUNT", " AS c", " result_rows", " AS `row count`")) {
            PaimonFlinkSqlPlanner.Plan query = plan(
                    "SELECT COUNT(1) AS n FROM (SELECT * FROM orders WHERE category = 'west')" + alias, ROW_TYPE);
            assertTrue(query.scalar, alias);
            assertTrue(query.input.contains("FROM `orders`"), alias);
            assertTrue(query.input.contains("`category` = 'west'"), alias);
        }
        Stream.of("orders AS c", "(SELECT * FROM orders) c(a,b)", "(SELECT id FROM orders) AS c",
                "(SELECT * FROM orders) WHERE id=1", "(SELECT * FROM orders) AS c WHERE id=1",
                "(SELECT * FROM orders ORDER BY id) AS c", "(SELECT * FROM orders LIMIT 1)",
                "(SELECT * FROM (SELECT * FROM orders)) AS c", "(SELECT * FROM sample.orders) AS c")
                .forEach(from -> assertThrows(IllegalArgumentException.class,
                        () -> plan("SELECT COUNT(1) FROM " + from, ROW_TYPE), from));
    }

    @Test
    void preservesLegacyLikeNegationAndEmptyPatternSemantics() {
        String sql = "SELECT id FROM orders WHERE ";
        for (String pattern : java.util.List.of("west", "", " ", "west ")) {
            String literal = "'" + pattern + "'";
            assertTrue(plan(sql + "category LIKE " + literal, ROW_TYPE).input.contains("`category` = " + literal));
            assertTrue(plan(sql + "category NOT LIKE " + literal, ROW_TYPE).input.contains("`category` <> " + literal));
        }
        for (String pattern : java.util.List.of("we%", "%st", "%es%", "%", "%%")) {
            String like = "category LIKE '" + pattern + "'";
            assertTrue(plan(sql + like + " OR NOT(id=1)", ROW_TYPE).input.contains("LIKE '" + pattern + "'"));
            Stream.of("category NOT LIKE '" + pattern + "'", "NOT (" + like + ")",
                    "NOT (" + like + " AND id>1)", "NOT (id>1 OR " + like + ")", "NOT (NOT (" + like + "))")
                    .forEach(where -> assertThrows(IllegalArgumentException.class, () -> plan(sql + where, ROW_TYPE), where));
        }
    }

    @Test
    void quotesLargeOnlyAsAnUnqualifiedTableName() {
        assertEquals("large", new PaimonFlinkSqlPlanner("SELECT id FROM /* table */ large").table);
        assertEquals("LaRgE", new PaimonFlinkSqlPlanner("SELECT COUNT(1) FROM (SELECT * FrOm LaRgE) AS COUNT").table);
        assertEquals("large_rows", new PaimonFlinkSqlPlanner("SELECT * FROM large_rows").table);
        assertEquals(plan("SELECT id FROM `large`", ROW_TYPE).input, plan("SELECT id FROM large", ROW_TYPE).input);
        assertTrue(plan("SELECT id AS `FROM large` FROM orders WHERE category='a'' FROM large'", ROW_TYPE)
                .input.contains("'a'' FROM large'"));
        Stream.of("sample.large", "large AS t", "large$snapshots", "large; SELECT * FROM orders",
                "large /*+ OPTIONS('scan.parallelism'='2') */")
                .forEach(from -> assertThrows(IllegalArgumentException.class, () -> plan("SELECT * FROM " + from, ROW_TYPE), from));
    }

    @Test
    void parsesDirectCountAndCastTimestampPredicate() {
        RowType type = RowType.of(new DataType[]{DataTypes.TIMESTAMP(3)}, new String[]{"created"});
        PaimonFlinkSqlPlanner.Plan query = plan("SELECT COUNT(1) FROM orders WHERE created > CAST('2026-04-01' AS TIMESTAMP)", type);
        assertTrue(query.scalar);
        assertTrue(query.input.contains("TIMESTAMP '2026-04-01 00:00:00"));
    }

    @Test
    void parsesQueriesWithoutWhereAndCommonWherePredicates() {
        assertTrue(plan("SELECT COUNT(1) FROM orders", ROW_TYPE).scalar);
        assertFalse(plan("SELECT COUNT(*) FROM orders", ROW_TYPE).scalar);
        assertTrue(plan("SELECT * FROM orders WHERE id BETWEEN 1 AND 2 OR category LIKE 'A%'", ROW_TYPE)
                .input.contains("`id` BETWEEN 1 AND 2 OR `category` LIKE 'A%'"));
    }

    @Test
    void parsesOrInAndNotInPredicates() {
        assertTrue(plan("SELECT * FROM orders WHERE id IN (1, 3) OR category NOT IN ('B')", ROW_TYPE)
                .input.contains("`id` IN (1, 3) OR `category` NOT IN ('B')"));
    }

    @Test
    void numericConstantPredicatesPreserveBooleanAndNullSemantics() {
        Stream.of("1=1", "1.0=1", "-1 < +2", "2 > 1", "2 >= 2", "1 <= 1", "1 <> 0",
                "NOT (1=0)", "1=0 OR 1=1", "1=1 AND (1=1)", "1=0", "1<>1", "1 > 2",
                "1 >= 2", "2 < 1", "2 <= 1", "NOT (1=1)", "1=0 OR 1=0", "1=1 AND 1=0",
                "1=1 AND id=2", "1=0 OR id=2", "NOT (1=0) AND id=2").forEach(condition ->
                assertTrue(plan("SELECT * FROM orders WHERE " + condition, ROW_TYPE).input.contains(" WHERE ")));
    }

    @Test
    void acceptsExpressionsAndLiteralDelimiters() {
        plan("SELECT id + 1, UPPER(COALESCE(category, 'unknown')) FROM orders WHERE category = 'a;''b';", ROW_TYPE);
        plan("SELECT SUM(CASE WHEN category = 'A' THEN id ELSE 0 END) AS total FROM orders", ROW_TYPE);
        plan("SELECT [id] FROM orders ORDER BY \"id\"", ROW_TYPE);
    }

    @Test
    void rejectsStatementsThatCouldMutateOrSilentlyScanTheWholeTable() {
        Stream.of(
                "INSERT INTO orders VALUES (1, 'A', NULL)",
                "DELETE FROM orders WHERE id = 1",
                "SELECT * FROM orders JOIN other ON orders.id = other.id WHERE orders.id = 1",
                "SELECT * FROM orders WHERE id = 1 LIMIT 1",
                "SELECT * FROM orders WHERE id = (SELECT id FROM other)",
                "SELECT SUM(id) FROM orders HAVING SUM(id) > 1",
                "SELECT SUM(DISTINCT id) FROM orders",
                "SELECT SUM(category) FROM orders",
                "SELECT id, SUM(id) FROM orders",
                "SELECT SUM(id) OVER () FROM orders",
                "SELECT bogus(id) FROM orders",
                "SELECT * FROM orders /*+ OPTIONS('scan.parallelism'='2') */",
                "SELECT * FROM `orders$snapshots`",
                "SELECT * FROM orders WHERE category LIKE 'a_b'",
                "SELECT * FROM orders WHERE category LIKE 'a%b'",
                "SELECT * FROM orders WHERE UPPER(category) = 'A'",
                "SELECT * FROM orders AS t",
                "SELECT * FROM orders UNION SELECT * FROM orders",
                "SELECT * FROM orders ORDER BY id OFFSET 1 ROWS",
                "SELECT COUNT(1) FROM (SELECT id FROM orders) AS COUNT",
                "SELECT id FROM orders ORDER BY category",
                "SELECT id, id FROM orders",
                "SELECT * FROM orders WHERE other.orders.id = 1",
                "SELECT FIRST 2 * FROM orders",
                "SELECT * INTO other FROM orders",
                "SELECT * FROM other.orders",
                "SELECT * FROM orders; DELETE FROM orders",
                "CALL refresh_table('orders')",
                "CREATE TABLE other (id INT)")
                .forEach(sql -> assertThrows(IllegalArgumentException.class,
                        () -> plan(sql, ROW_TYPE), sql));
    }

    @Test
    void reportsUnrepresentableIntegerLiteralsAsSuchInsteadOfSyntaxErrors() {
        Stream.of("SELECT * FROM orders WHERE id = 1.5",
                "SELECT * FROM orders WHERE id < 3000000000",
                "SELECT * FROM orders WHERE id BETWEEN 1 AND 2147483648")
                .forEach(sql -> {
                    IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                            () -> plan(sql, ROW_TYPE), sql);
                    String message = failure.getMessage();
                    assertTrue(message.contains("is not representable as"), message);
                    assertTrue(message.contains("integer columns accept only whole numbers"), message);
                    // The real cause must not be hidden behind a generic syntax error.
                    assertFalse(message.contains("invalid SELECT syntax"), message);
                });
    }
}
