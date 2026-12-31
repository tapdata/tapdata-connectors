package io.tapdata.connector.paimon.service;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class PaimonExactAggregateTest {
    @Test
    void mergesWithoutRoundingAndDividesOnce() {
        PaimonExactAggregate sum = new PaimonExactAggregate(false);
        PaimonExactAggregate avg = new PaimonExactAggregate(true);
        PaimonExactAggregate.State first = sum.createAccumulator(), second = sum.createAccumulator();
        sum.accumulate(first, null);
        assertNull(avg.getValue(first));
        sum.accumulate(first, "1.00");
        sum.accumulate(first, "2.00");
        sum.accumulate(second, "4.00");
        sum.merge(first, List.of(second, sum.createAccumulator()));
        assertEquals("7.00", sum.getValue(first));
        assertEquals("2.333333333333333333333333333333333", avg.getValue(first));
    }

    @Test
    void sumsBeyondDecimal38AndRejectsInvalidInputs() {
        PaimonExactAggregate sum = new PaimonExactAggregate(false);
        PaimonExactAggregate.State state = sum.createAccumulator();
        sum.accumulate(state, "9".repeat(38));
        sum.accumulate(state, "1");
        assertEquals("1" + "0".repeat(38), sum.getValue(state));
        for (String value : List.of("NaN", "-Infinity", "Infinity")) {
            assertTrue(assertThrows(IllegalArgumentException.class, () -> sum.accumulate(state, value))
                    .getMessage().contains("requires finite numeric values"));
        }
        state.count = Long.MAX_VALUE;
        assertThrows(ArithmeticException.class, () -> sum.accumulate(state, "1"));
    }

    @Test
    void decimalSortKeyPreservesFullPrecisionAndSign() {
        PaimonExactAggregate.SortKey key = new PaimonExactAggregate.SortKey();
        assertNull(key.eval(null));
        List<String> values = List.of("-100", "-11", "-10", "-10.01", "-0.1", "0", "-0.00", "0.1", "2",
                "2.000000000000000000000000000000001", "2.0", "10", "10.01", "1E+300", "1E-300");
        for (String a : values) for (String b : values) {
            assertEquals(Integer.signum(new BigDecimal(a).compareTo(new BigDecimal(b))),
                    Integer.signum(key.eval(a).compareTo(key.eval(b))), a + " vs " + b);
        }
    }
}
