package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.streamload.exception.StreamLoadException;
import org.apache.http.HttpVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.entity.StringEntity;
import org.apache.http.message.BasicStatusLine;
import org.junit.jupiter.api.Test;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DorisImportTest {
    @Test
    void rejectsUnconfirmedOrPartialLoads() throws Exception {
        CloseableHttpResponse response = mock(CloseableHttpResponse.class);
        when(response.getStatusLine()).thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, 200, "OK"));
        String ok = "{\"Status\":\"Success\",\"NumberTotalRows\":2,\"NumberLoadedRows\":2,"
                + "\"NumberFilteredRows\":0,\"NumberUnselectedRows\":0}";
        when(response.getEntity()).thenReturn(new StringEntity(ok));
        assertTrue(DorisStreamLoader.validateImport(response, 2).isSuccess());
        for (String body : Arrays.asList(ok.replace("Success", "Publish Timeout"),
                ok.replace("LoadedRows\":2", "LoadedRows\":1"), ok.replace("FilteredRows\":0", "FilteredRows\":1"),
                ok.replace("NumberUnselectedRows", "missing"), ok.replace("TotalRows\":2", "TotalRows\":3"))) {
            when(response.getEntity()).thenReturn(new StringEntity(body));
            assertThrows(StreamLoadException.class, () -> DorisStreamLoader.validateImport(response, 2));
        }
    }
}
