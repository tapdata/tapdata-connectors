package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.bean.DorisConfig;
import org.junit.jupiter.api.*;
import org.springframework.test.util.ReflectionTestUtils;

import static org.mockito.Mockito.*;

public class DorisStreamLoaderTest {

    @Nested
    class TestBuildLoadUrl{
        DorisStreamLoader dorisStreamLoader;
        @BeforeEach
        void setup() {
            dorisStreamLoader = mock(DorisStreamLoader.class);
        }
        @DisplayName("test Stream load build url when useHTTPS is true")
        @Test
        void test1(){
            DorisConfig dorisConfig = mock(DorisConfig.class);
            when(dorisConfig.getUseHTTPS()).thenReturn(Boolean.TRUE);
            ReflectionTestUtils.setField(dorisStreamLoader, "dorisConfig", dorisConfig);
            doCallRealMethod().when(dorisStreamLoader).buildLoadUrl(anyString(),anyString(),anyString());
            String url = dorisStreamLoader.buildLoadUrl("localhost:8080","testDataBase","testTable");
            Assertions.assertEquals("https://localhost:8080/api/testDataBase/testTable/_stream_load", url);
        }
        @DisplayName("test Stream load build url when useHTTPS is false")
        @Test
        void test2(){
            DorisConfig dorisConfig = mock(DorisConfig.class);
            when(dorisConfig.getUseHTTPS()).thenReturn(Boolean.FALSE);
            ReflectionTestUtils.setField(dorisStreamLoader, "dorisConfig", dorisConfig);
            doCallRealMethod().when(dorisStreamLoader).buildLoadUrl(anyString(),anyString(),anyString());
            String url = dorisStreamLoader.buildLoadUrl("localhost:8080","testDataBase","testTable");
            Assertions.assertEquals("http://localhost:8080/api/testDataBase/testTable/_stream_load", url);
        }
    }
}
