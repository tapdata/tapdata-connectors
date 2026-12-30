package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;
import io.tapdata.entity.logger.Log;
import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.CoreOptions.MergeEngine;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/**
 * Verifies Slice 4 hot-path performance & accuracy improvements:
 * - Pre-compiled field arrays on PaimonWriteSemanticContract
 * - Direct LocalZonedTimestampType precision reading without per-row regex parsing
 */
class PaimonHotPathPerformanceAndAccuracyTest {

    @Test
    void semanticContractPrecompilesFieldArraysAndSyntheticHashKeyIndex() {
        RowType rowType = RowType.of(
                new DataField(0, "id", DataTypes.INT().notNull()),
                new DataField(1, "_hash_key", DataTypes.STRING().notNull()),
                new DataField(2, "ts", new LocalZonedTimestampType(6)));
        PaimonWriteSemanticContract contract = new PaimonWriteSemanticContract(
                BucketMode.HASH_FIXED, false, MergeEngine.DEDUPLICATE, ChangelogProducer.NONE,
                false, rowType, Collections.singleton("id"), Collections.emptySet(),
                Collections.singleton("_hash_key"), Collections.emptySet(), null, -1);

        assertEquals(3, contract.fieldCount());
        assertEquals("id", contract.fieldName(0));
        assertEquals("_hash_key", contract.fieldName(1));
        assertEquals("ts", contract.fieldName(2));
        assertEquals(1, contract.syntheticHashKeyIndex());
        assertEquals(DataTypes.INT().notNull(), contract.fieldType(0));
    }

    @Test
    void convertPaimonValueToJavaHandlesLocalZonedTimestampDirectlyWithoutRegexFallback() throws Exception {
        PaimonConfig config = new PaimonConfig();
        config.setDatabase("default");
        PaimonService service = new PaimonService(config, mock(Log.class));
        Method convert = PaimonService.class.getDeclaredMethod(
                "convertPaimonValueToJava", InternalRow.class, int.class, DataType.class);
        convert.setAccessible(true);

        LocalDateTime ldt = LocalDateTime.of(2026, 12, 7, 10, 20, 30, 123_456_000);
        GenericRow row = GenericRow.of(Timestamp.fromLocalDateTime(ldt));
        // Precision 6 LocalZonedTimestampType previously fell through to regex getFieldFraction(asSQLString())!
        Object result = convert.invoke(service, row, 0, new LocalZonedTimestampType(6));
        assertEquals(ZonedDateTime.of(ldt, ZoneOffset.UTC), result);
    }
}
