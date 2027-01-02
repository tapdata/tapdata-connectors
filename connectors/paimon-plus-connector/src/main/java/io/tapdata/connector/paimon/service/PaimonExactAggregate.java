package io.tapdata.connector.paimon.service;

import org.apache.flink.table.functions.AggregateFunction;
import org.apache.flink.table.functions.ScalarFunction;

import java.math.BigDecimal;
import java.math.MathContext;

/** Strings are the lossless transport across Flink's DECIMAL(38) boundary. */
public final class PaimonExactAggregate extends AggregateFunction<String, PaimonExactAggregate.State> {
    public static final class State {
        public String sum;
        public long count;
    }

    private final boolean average;

    public PaimonExactAggregate(boolean average) { this.average = average; }

    @Override
    public State createAccumulator() { return new State(); }

    public void accumulate(State state, String input) {
        if (input != null) add(state, input, 1L);
    }

    private void add(State state, String text, long count) {
        BigDecimal value;
        try {
            value = new BigDecimal(text);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("SUM/AVG requires finite numeric values", e);
        }
        state.count = Math.addExact(state.count, count);
        state.sum = (state.sum == null ? value : new BigDecimal(state.sum).add(value)).toString();
    }

    public void merge(State target, Iterable<State> parts) {
        for (State part : parts) if (part.count > 0) add(target, part.sum, part.count);
    }

    @Override
    public String getValue(State state) {
        if (state.count == 0) return null;
        return average ? new BigDecimal(state.sum).divide(BigDecimal.valueOf(state.count), MathContext.DECIMAL128).toString()
                : state.sum;
    }

    /** Compare exponent then significand. A negative prefix sorts after its longer negative extension. */
    public static final class SortKey extends ScalarFunction {
        public String eval(String text) {
            if (text == null) return null;
            BigDecimal number = new BigDecimal(text).stripTrailingZeros();
            if (number.signum() == 0) return "1";
            boolean negative = number.signum() < 0;
            String digits = number.unscaledValue().abs().toString();
            String magnitude = Long.toString(20000000000L + digits.length() - number.scale()) + digits;
            if (!negative) return "2" + magnitude;
            StringBuilder key = new StringBuilder("0");
            for (int i = 0; i < magnitude.length(); i++) key.append((char) ('9' - magnitude.charAt(i) + '0'));
            return key.append(':').toString();
        }
    }

    /** One sortable key for both signed zeros and one for all NaNs. */
    public static final class FloatingKey extends ScalarFunction {
        public Long eval(Double value) {
            if (value == null) return null;
            long bits = Double.doubleToLongBits(value == 0d ? 0d : value);
            return bits < 0 ? bits ^ Long.MAX_VALUE : bits;
        }
    }

    public static final class FloatingValue extends ScalarFunction {
        public Double eval(Long bits) {
            return bits == null ? null : Double.longBitsToDouble(bits < 0 ? bits ^ Long.MAX_VALUE : bits);
        }
    }

    /** Flink 1.19 has no MIN/MAX for VARBINARY. Hex preserves unsigned byte order and prefixes. */
    public static final class BinaryKey extends ScalarFunction {
        public String eval(byte[] value) {
            return value == null ? null : org.apache.flink.util.StringUtils.byteToHexString(value);
        }
    }

    public static final class BinaryValue extends ScalarFunction {
        public byte[] eval(String key) {
            return key == null ? null : org.apache.flink.util.StringUtils.hexStringToByte(key);
        }
    }
}
