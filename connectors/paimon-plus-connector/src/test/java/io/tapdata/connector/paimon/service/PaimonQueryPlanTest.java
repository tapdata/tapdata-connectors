package io.tapdata.connector.paimon.service;

import org.apache.flink.types.Row;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;

import java.sql.SQLTimeoutException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class PaimonQueryPlanTest {
    private static final RowType TYPE = RowType.of(
            new DataType[]{DataTypes.STRING(), DataTypes.DECIMAL(20, 2), DataTypes.INT()},
            new String[]{"region", "amount", "unused"});

    @Test
    void limitsValidateValuesAndCheckMonotonicDeadlineAndInterrupts() throws Exception {
        for (Object invalid : Arrays.asList(-1, 0, "1.5", "9223372036854775808", "oops")) {
            assertThrows(IllegalArgumentException.class,
                    () -> new PaimonQueryLimits(Collections.singletonMap("maxScanRows", invalid)));
        }
        assertThrows(IllegalArgumentException.class,
                () -> new PaimonQueryLimits(Collections.singletonMap("queryTimeoutSeconds", "2147483648")));
        assertTrue(new PaimonQueryLimits(Collections.singletonMap("allowFullScan", "true")).allowFullScan);
        assertFalse(new PaimonQueryLimits(Collections.singletonMap("allowFullScan", "FALSE")).allowFullScan);
        assertThrows(IllegalArgumentException.class,
                () -> new PaimonQueryLimits(Collections.singletonMap("allowFullScan", "yes")));
        AtomicLong clock = new AtomicLong();
        PaimonQueryLimits limits = new PaimonQueryLimits(Collections.singletonMap("queryTimeoutSeconds", 1), clock::get);
        limits.check();
        clock.set(1_000_000_000L);
        assertThrows(SQLTimeoutException.class, limits::check);
        try {
            Thread.currentThread().interrupt();
            assertThrows(InterruptedException.class, limits()::check);
        } finally { Thread.interrupted(); }
    }

    @Test
    void timeoutIsOptInAndLegacyLimitsPreserveExistingQueries() throws Exception {
        AtomicLong clock = new AtomicLong();
        PaimonQueryLimits defaults = new PaimonQueryLimits(Collections.emptyMap(), clock::get);
        PaimonQueryLimits zero = new PaimonQueryLimits(Collections.singletonMap("queryTimeoutSeconds", 0), clock::get);
        clock.set(600_000_000_000L);
        defaults.check();
        zero.check();
        PaimonQueryLimits legacy = defaults.forLegacyQuery();
        assertEquals(Long.MAX_VALUE, legacy.maxScanRows);
        assertEquals(Integer.MAX_VALUE, legacy.maxResultRows);
        assertEquals(Integer.MAX_VALUE, defaults.maxResultRows);
        PaimonQueryLimits explicit = new PaimonQueryLimits(Collections.singletonMap("maxResultRows", 7)).forLegacyQuery();
        assertEquals(7, explicit.maxResultRows);
        // ORDER BY buffers rows, so it keeps a real default cap in both new and legacy modes.
        assertEquals(100_000, defaults.maxBufferedRows);
        assertEquals(100_000, legacy.maxBufferedRows);
        assertEquals(5, new PaimonQueryLimits(Collections.singletonMap("maxBufferedRows", 5)).forLegacyQuery().maxBufferedRows);
        assertThrows(IllegalArgumentException.class,
                () -> new PaimonQueryLimits(Collections.singletonMap("maxBufferedRows", 0)));
        assertThrows(IllegalArgumentException.class,
                () -> new PaimonQueryLimits(Collections.singletonMap("queryTimeoutSeconds", -1)));
    }

    private PaimonQueryLimits limits() { return new PaimonQueryLimits(Collections.emptyMap()); }

    private PaimonFlinkSqlPlanner.Plan plan(String sql) { return PaimonSqlQueryParserTest.plan(sql, TYPE); }

    @Test
    void requiresAPositiveKeyConstraintInEveryOrBranch() {
        for (String predicate : List.of("region = 'A'", "region = 'A' OR region = 'B'", "region = 'A' AND amount > 1",
                "region IS NULL", "region IN ('A','B')", "unused BETWEEN 1 AND 2", "1 = unused")) {
            keyed(predicate);
        }
        for (String predicate : List.of("region = 'A' OR amount > 1", "region IS NOT NULL", "NOT (region = 'A')",
                "region NOT IN ('A','B')", "amount > 1", "unused <> 1", "unused NOT BETWEEN 1 AND 5",
                "region LIKE 'x%'", "1=1")) {
            assertThrows(IllegalArgumentException.class, () -> keyed(predicate), predicate);
        }
    }

    private void keyed(String predicate) {
        new PaimonFlinkSqlPlanner("SELECT SUM(amount) FROM orders WHERE " + predicate)
                .bind(TYPE, List.of("region"), List.of("unused","amount"), false);
    }

    @Test
    void onlyLegacyCountBypassesKeyRequirement() {
        for (String query : List.of("COUNT(*)", "COUNT(amount)", "*", "COUNT(1), SUM(amount)")) {
            assertThrows(IllegalArgumentException.class, () -> new PaimonFlinkSqlPlanner("SELECT " + query + " FROM orders")
                    .bind(TYPE, List.of(), List.of(), false));
        }
        assertTrue(new PaimonFlinkSqlPlanner("SELECT COUNT(1) FROM orders").bind(TYPE, List.of(), List.of(), false).legacy);
        assertFalse(plan("SELECT * FROM orders ORDER BY 1").legacy);
    }

    @Test
    void resolvesAliasesAndAggregateExpressions() {
        for (String alias : List.of("amount", "AMOUNT", "\"Amount\"", "SUM(amount)", "1")) {
            assertTrue(plan("SELECT SUM(amount) AS Amount FROM orders ORDER BY " + alias).output.contains("tap_decimal_key"));
        }
        assertThrows(IllegalArgumentException.class, () -> plan("SELECT SUM(amount) AS Amount FROM orders ORDER BY \"amount\""));
        assertTrue(plan("SELECT COUNT(ALL amount) FROM orders").aggregate);
        assertEquals(2, plan("SELECT region, amount, COUNT(*) AS n FROM orders GROUP BY region, amount ORDER BY n")
                .groups.size());
    }

    @Test
    void validatesIdentifiersAndDecodesQuotesOnce() {
        assertThrows(IllegalArgumentException.class, () -> plan("SELECT \"col\"\"name\" FROM orders"));
        assertEquals("a]b", PaimonSqlQueryParserTest.plan("SELECT amount AS [a]]b] FROM orders", TYPE).items.get(0).label);
        assertEquals("a`b", plan("SELECT amount AS `a``b` FROM orders").items.get(0).label);
    }

    @Test
    void reversedComparisonsPreserveDirection() {
        for (String op : List.of("=", "<", "<=", ">", ">=")) {
            String reverse = op.replace('<', '~').replace('>', '<').replace('~', '>');
            assertEquals(plan("SELECT SUM(amount) FROM orders WHERE unused " + reverse + " 5").input,
                    plan("SELECT SUM(amount) FROM orders WHERE 5 " + op + " unused").input);
        }
    }

    private PaimonQueryGuard guard(String sql, String param, int limit) {
        return new PaimonQueryGuard(new PaimonQueryLimits(Map.of(param, limit)), plan(sql), TYPE.getFieldNames());
    }

    @Test
    void checksRowsBeforeReductionAndGroupResultsOnlyAtEnd() {
        String sql = "SELECT region, SUM(amount) FROM orders GROUP BY region ORDER BY region";
        for (String key : List.of("maxScanRows", "maxGroups", "maxResultRows", "maxBufferedRows")) {
            PaimonQueryGuard guard = guard(sql, key, 1);
            guard.check(Row.of("A"));
            PaimonQueryGuard.Exceeded error = assertThrows(PaimonQueryGuard.Exceeded.class, () -> {
                guard.check(Row.of("B"));
                assertTrue(key.equals("maxResultRows") || key.equals("maxBufferedRows"));
                guard.endInput();
            });
            assertEquals(key, error.parameter);
            assertEquals(2, error.actual);
        }
    }

    @Test
    void onlyOrderedResultsConsumeSortBudget() {
        for (String clause : List.of("", " GROUP BY region", " ORDER BY region")) {
            PaimonQueryGuard guard = guard("SELECT region FROM orders" + clause, "maxBufferedRows", 1);
            guard.check(Row.of("A"));
            if (clause.contains("ORDER")) assertThrows(PaimonQueryGuard.Exceeded.class, () -> guard.check(Row.of("B")));
            else { guard.check(Row.of("B")); guard.endInput(); }
        }
    }

    @Test
    void streamsTwoHundredThousandRowsIntoOneHundredGroups() {
        PaimonQueryGuard guard = guard("SELECT region, COUNT(*) FROM orders GROUP BY region", "maxGroups", 100);
        for (int i = 0; i < 200000; i++) guard.check(Row.of("region_" + i % 100));
        guard.endInput();
        assertThrows(PaimonQueryGuard.Exceeded.class, () -> guard.check(Row.of("another")));
    }

    @Test
    void groupKeysCompareBinaryContentSignedZerosAndNaN() {
        PaimonQueryGuard guard = guard("SELECT region FROM orders GROUP BY region", "maxGroups", 3);
        for (Object key : Arrays.asList(-0d, 0d, Double.NaN, Double.NaN, new byte[]{1}, new byte[]{1})) guard.check(Row.of(key));
        assertThrows(PaimonQueryGuard.Exceeded.class, () -> guard.check(Row.of(new byte[]{2})));
    }
}
