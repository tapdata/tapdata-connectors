package io.tapdata.connector.paimon;

import io.tapdata.connector.paimon.service.PaimonService;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonConnectorDiscoveryTest {

    private PaimonConnector connectorWithTables(List<TapTable> tables) throws Exception {
        PaimonService service = mock(PaimonService.class);
        when(service.discoverTables(null)).thenReturn(tables);
        PaimonConnector connector = new PaimonConnector();
        Field field = PaimonConnector.class.getDeclaredField("paimonService");
        field.setAccessible(true);
        field.set(connector, service);
        return connector;
    }

    @Test
    void deliversOrderedBatchesWithPartialFinalBatch() throws Throwable {
        TapTable first = new TapTable("first");
        TapTable second = new TapTable("second");
        TapTable third = new TapTable("third");
        PaimonConnector connector = connectorWithTables(Arrays.asList(first, second, third));
        List<List<TapTable>> batches = new ArrayList<>();

        connector.discoverSchema(null, null, 2, batches::add);

        assertEquals(Arrays.asList(Arrays.asList(first, second),
                Collections.singletonList(third)), batches);
    }

    @Test
    void exactMultipleProducesNoTrailingEmptyBatch() throws Throwable {
        TapTable first = new TapTable("first");
        TapTable second = new TapTable("second");
        PaimonConnector connector = connectorWithTables(Arrays.asList(first, second));
        List<List<TapTable>> batches = new ArrayList<>();

        connector.discoverSchema(null, null, 1, batches::add);

        assertEquals(Arrays.asList(Collections.singletonList(first),
                Collections.singletonList(second)), batches);
    }

    @Test
    void nonPositiveSizePreservesSingleDelivery() throws Throwable {
        List<TapTable> tables = Arrays.asList(new TapTable("first"), new TapTable("second"));
        PaimonConnector connector = connectorWithTables(tables);
        for (int size : new int[]{0, -1}) {
            List<List<TapTable>> batches = new ArrayList<>();
            connector.discoverSchema(null, null, size, batches::add);
            assertEquals(Collections.singletonList(tables), batches);
        }
    }

    @Test
    void emptyDiscoveryPreservesSingleEmptyDelivery() throws Throwable {
        PaimonConnector connector = connectorWithTables(Collections.emptyList());
        List<List<TapTable>> batches = new ArrayList<>();

        connector.discoverSchema(null, null, 2, batches::add);

        assertEquals(Collections.singletonList(Collections.emptyList()), batches);
    }
}
