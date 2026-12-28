package io.tapdata.kafka.schema_mode.numberrule;

import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class NumberRulePlanTest {

    static TapTable orders() {
        TapTable table = new TapTable("orders");
        table.add(new TapField("id", "LONG").pureDataType("bigint").precision(19).scale(0));
        table.add(new TapField("quantity", "NUMBER(19,0)").pureDataType("decimal").precision(19).scale(0));
        table.add(new TapField("amount", "NUMBER(19,4)").pureDataType("money").precision(19).scale(4));
        table.add(new TapField("small_amount", "NUMBER(10,4)").pureDataType("smallmoney"));
        table.add(new TapField("ratio", "NUMBER(38,18)").pureDataType("decimal").precision(38).scale(18));
        table.add(new TapField("score", "DOUBLE").pureDataType("float").precision(17).scale(0));
        table.add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"));
        return table;
    }

    @Test
    void shouldOnlyContainDecimalAndMoneyFields() {
        NumberRulePlan plan = NumberRulePlan.build(orders(), NumberRulePlan.signatureOf(orders()));

        assertTrue(plan.hasActions());
        assertEquals(5, plan.getRules().size(), "定点/货币/浮点都应有规则");
        assertTrue(plan.getRules().containsKey("quantity"));
        assertTrue(plan.getRules().containsKey("amount"));
        assertTrue(plan.getRules().containsKey("small_amount"));
        assertTrue(plan.getRules().containsKey("ratio"));
        assertFalse(plan.getRules().containsKey("id"));
        assertFalse(plan.getRules().containsKey("name"));
        assertEquals(NumberRulePlan.Kind.FLOAT, plan.getRules().get("score").getKind());
    }

    @Test
    void shouldClassifyTypes() {
        NumberRulePlan plan = NumberRulePlan.build(orders(), "sig");
        Map<String, NumberRulePlan.FieldRule> rules = plan.getRules();

        assertEquals(NumberRulePlan.Kind.DECIMAL_STRING, rules.get("quantity").getKind());
        assertEquals(NumberRulePlan.Kind.MONEY_STRING, rules.get("amount").getKind());
        assertEquals(NumberRulePlan.Kind.MONEY_STRING, rules.get("small_amount").getKind());
        assertEquals(0, rules.get("quantity").getScale().intValue());
        assertEquals(4, rules.get("amount").getScale().intValue());
        assertEquals(18, rules.get("ratio").getScale().intValue());
        assertEquals(38, rules.get("ratio").getPrecision().intValue());
        assertEquals(14, rules.get("score").getDigits().intValue(), "FLOAT 对应 REAL8(14)");
    }

    @Test
    void shouldFallbackMoneyPrecisionWhenMetadataMissing() {
        NumberRulePlan plan = NumberRulePlan.build(orders(), "sig");

        assertEquals(10, plan.getRules().get("small_amount").getPrecision().intValue());
        assertEquals(4, plan.getRules().get("small_amount").getScale().intValue());
        assertTrue(plan.getRules().get("small_amount").isValid());
    }

    @Test
    void shouldMarkInvalidWhenScaleMissing() {
        TapTable table = new TapTable("broken");
        table.add(new TapField("amount", "NUMBER").pureDataType("decimal").precision(19));

        NumberRulePlan plan = NumberRulePlan.build(table, "sig");

        assertTrue(plan.hasActions());
        assertFalse(plan.getRules().get("amount").isValid());
        assertEquals("metadata_missing", plan.getRules().get("amount").getInvalidReason());
    }

    @Test
    void shouldMarkInvalidWhenScaleGreaterThanPrecision() {
        TapTable table = new TapTable("broken");
        table.add(new TapField("amount", "NUMBER").pureDataType("decimal").precision(4).scale(6));

        NumberRulePlan plan = NumberRulePlan.build(table, "sig");

        assertFalse(plan.getRules().get("amount").isValid());
        assertEquals("metadata_invalid", plan.getRules().get("amount").getInvalidReason());
    }

    @Test
    void shouldDescribeRulesWithoutBusinessValues() {
        NumberRulePlan plan = NumberRulePlan.build(orders(), "sig");
        String description = plan.getDescription();

        assertTrue(description.contains("\"table\":\"orders\""));
        assertTrue(description.contains("quantity"));
        assertTrue(description.contains("\"action\":\"STRING\""));
        assertTrue(description.contains("\"scale\":0"));
    }

    @Test
    void shouldChangeSignatureWhenScaleChanged() {
        TapTable source = orders();
        String before = NumberRulePlan.signatureOf(source);

        TapTable changed = orders();
        changed.getNameFieldMap().get("ratio").scale(12);
        String after = NumberRulePlan.signatureOf(changed);

        assertNotEquals(before, after);
        assertEquals(before, NumberRulePlan.signatureOf(source));
    }

    @Test
    void shouldMarkInvalidWhenPureDataTypeMissingButTargetNumber() {
        TapTable table = new TapTable("legacy");
        table.add(new TapField("amount", "NUMBER(19,0)").precision(19).scale(0));

        NumberRulePlan plan = NumberRulePlan.build(table, "sig");

        assertTrue(plan.hasActions());
        assertFalse(plan.getRules().get("amount").isValid());
        assertEquals("metadata_missing", plan.getRules().get("amount").getInvalidReason());
    }

    @Test
    void shouldBeNoOpWhenNoNumericField() {
        TapTable table = new TapTable("plain");
        table.add(new TapField("id", "LONG").pureDataType("bigint"));
        table.add(new TapField("name", "VARCHAR(64)").pureDataType("varchar"));

        NumberRulePlan plan = NumberRulePlan.build(table, "sig");

        assertFalse(plan.hasActions());
        assertTrue(plan.getRules().isEmpty());
        assertTrue(plan.getDescription().contains("\"rules\":[]"));
    }
}
