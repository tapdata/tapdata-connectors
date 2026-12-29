package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;
import io.tapdata.connector.doris.streamload.exception.DorisTabletVersionLimitException;
import io.tapdata.connector.doris.streamload.exception.StreamLoadException;
import io.tapdata.connector.doris.streamload.rest.models.RespContent;
import org.apache.http.HttpVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.entity.StringEntity;
import org.apache.http.message.BasicStatusLine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DorisImportTest {
    private final CloseableHttpResponse response = mock(CloseableHttpResponse.class);

    @BeforeEach
    void httpOk() {
        when(response.getStatusLine()).thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, 200, "OK"));
    }

    @Test
    void filteredRowsErrorPreservesOriginalDorisResponse() throws Exception {
        String body = "{ \"Status\": \"Fail\", \"Message\": \"[DATA_QUALITY_ERROR]too many filtered rows\","
                + "\"TxnId\":42,\"NumberTotalRows\":2,\"NumberLoadedRows\":0,\"NumberFilteredRows\":1,"
                + "\"ErrorURL\":\"http://be:8040/api/_load_error_log?file=example\" }";
        when(response.getEntity()).thenReturn(new StringEntity(body));
        StreamLoadException error = assertThrows(StreamLoadException.class,
                () -> DorisStreamLoader.validateImport(response, 2));
        assertTrue(error.getMessage().contains(body), error.getMessage());
    }

    @Test
    void retryableFailurePreservesOriginalDorisResponse() throws Exception {
        String body = "{ \"Status\": \"Fail\", \"Message\": \"backend busy\", \"TxnId\": 42 }";
        when(response.getEntity()).thenReturn(new StringEntity(body));
        DorisRetryableException error = assertThrows(DorisRetryableException.class,
                () -> DorisStreamLoader.validateImport(response, 2));
        assertEquals(body, error.getMessage());
    }

    @Test
    void rejectsUnconfirmedOrPartialLoads() throws Exception {
        String ok = "{\"Status\":\"Success\",\"NumberTotalRows\":2,\"NumberLoadedRows\":2,"
                + "\"NumberFilteredRows\":0,\"NumberUnselectedRows\":0}";
        when(response.getEntity()).thenReturn(new StringEntity(ok));
        assertTrue(DorisStreamLoader.validateImport(response, 2).isSuccess());
        for (String body : Arrays.asList(ok.replace("LoadedRows\":2", "LoadedRows\":1"),
                ok.replace("FilteredRows\":0", "FilteredRows\":1"),
                ok.replace("NumberUnselectedRows", "missing"), ok.replace("TotalRows\":2", "TotalRows\":3"))) {
            when(response.getEntity()).thenReturn(new StringEntity(body));
            StreamLoadException error = assertThrows(StreamLoadException.class,
                    () -> DorisStreamLoader.validateImport(response, 2));
            assertTrue(error.getMessage().contains(body), error.getMessage());
        }
    }

    @Test
    void publishTimeoutReturnsOriginalStatusWithoutRequiringRowCounts() throws Exception {
        String body = "{\"Status\":\"Publish Timeout\",\"TxnId\":42,\"Message\":\"visible later\"}";
        when(response.getEntity()).thenReturn(new StringEntity(body));
        RespContent result = DorisStreamLoader.validateImport(response, 2);
        assertEquals("Publish Timeout", result.getStatus());
        assertEquals(42, result.getTxnId());
        assertEquals("visible later", result.getMessage());
    }

    @Test
    void versionLimitPreservesFullResponseForEngineRetry() throws Exception {
        String reason = "[E-235]version count: 7, exceed limit: 6, tablet: 42";
        String body = "{\"Status\":\"Fail\",\"TxnId\":42,\"NumberLoadedRows\":0,\"Message\":\"" + reason + "\"}";
        for (String result : Arrays.asList(body, body.replace("NumberLoadedRows", "missing"),
                body.replace(reason, "[E-235]Failed to init rowset builder"))) {
            when(response.getEntity()).thenReturn(new StringEntity(result));
            DorisTabletVersionLimitException error = assertThrows(DorisTabletVersionLimitException.class,
                    () -> DorisStreamLoader.validateImport(response, 1));
            assertEquals(result, error.getMessage());
        }
        for (String result : Arrays.asList(body.replace("Fail", "Label Already Exists"),
                body.replace("[E-235]", "[E-2350]"))) {
            when(response.getEntity()).thenReturn(new StringEntity(result));
            DorisRetryableException error = assertThrows(DorisRetryableException.class,
                    () -> DorisStreamLoader.validateImport(response, 1));
            assertEquals(result, error.getMessage());
        }
    }
}
