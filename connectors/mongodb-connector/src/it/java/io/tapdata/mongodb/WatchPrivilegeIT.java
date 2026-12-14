package io.tapdata.mongodb;

import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.tapdata.exception.TapPdkReadMissingPrivilegesEx;
import io.tapdata.mongodb.reader.MongodbStreamReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** A replica set user with find, but without changeStream, on regtest.watchme. */
@EnabledIfEnvironmentVariable(named = "MONGO_FIND_ONLY_URI", matches = ".+")
class WatchPrivilegeIT {
    @Test
    void reportsWatchDenialAsReadFailure() throws Exception {
        try (MongoClient client = MongoClients.create(System.getenv("MONGO_FIND_ONLY_URI"))) {
            MongodbConnector connector = new MongodbConnector();
            connector.exceptionCollector = new MongodbExceptionCollector();
            MongodbStreamReader reader = mock(MongodbStreamReader.class);
            doAnswer(call -> {
                client.getDatabase("regtest").getCollection("watchme").watch().iterator().close();
                return null;
            }).when(reader).read(any(), any(), any(), anyInt(), any());
            TapPdkReadMissingPrivilegesEx failure = assertThrows(TapPdkReadMissingPrivilegesEx.class,
                    () -> connector.doStreamRead(reader, null, Collections.singletonList("watchme"), null, 1, null));
            assertEquals(13, ((MongoException) failure.getCause()).getCode());
            verify(reader).onDestroy();
        }
    }
}
