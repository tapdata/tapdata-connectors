import io.tapdata.connector.doris.DorisConnector;
import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.mockito.Mockito.*;

public class DorisConnectorTest {

    @Test
    void testRegisterCapabilitiesCountByPartitionFilter(){
        DorisConnector clickhouseConnector = new DorisConnector();
        ConnectorFunctions connectorFunctions = new ConnectorFunctions();
        TapCodecsRegistry codecRegistry = new TapCodecsRegistry();
        ReflectionTestUtils.invokeMethod(clickhouseConnector,"registerCapabilities",connectorFunctions,codecRegistry);
        Assertions.assertNotNull(connectorFunctions.getCountByPartitionFilterFunction());
        Assertions.assertNotNull(connectorFunctions.getProcessControlFunction());
    }
    @Nested
    class GetDorisStreamLoaderTest{
        @DisplayName("test getDorisStreamLoader useHTTPS is true")
        @Test
        void test1() {
            checkLoader(true);
        }
        @DisplayName("test getDorisStreamLoader useHTTPS is false")
        @Test
        void test2(){
            checkLoader(false);
        }

        private void checkLoader(boolean useHTTPS) {
            TapConnectorContext context = mock(TapConnectorContext.class);
            Log log = mock(Log.class);
            when(context.getLog()).thenReturn(log);
            when(context.getConnectionConfig()).thenReturn(new DataMap().kv("dorisHttp", "localhost:8030").kv("useHTTPS", useHTTPS));
            when(context.getNodeConfig()).thenReturn(new DataMap());
            DorisConnector connector = new DorisConnector();
            connector.onStart(context);
            try {
                Assertions.assertNotNull(connector.getDorisStreamLoader());
                verify(log).info(contains("format"), eq(DorisConfig.WriteFormat.json));
            } finally {
                connector.onStop(context);
            }
        }
    }
}
