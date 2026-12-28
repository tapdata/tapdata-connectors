package io.tapdata.oceanbase.cdc;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.tapdata.data.ob.ObReadLogServerGrpc;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class GrpcStopTest {
    @Test
    void failedStopClosesChannelAndPreventsRestart() throws Throwable {
        OceanbaseConfig config = mock(OceanbaseConfig.class);
        when(config.getRawLogServerHost()).thenReturn("localhost");
        when(config.getRawLogServerPort()).thenReturn(1);
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(config, "stop-test");
        reader.stop();
        reader.start(() -> false);
        reader.initSource();
        ManagedChannel transport = (ManagedChannel) ReflectionTestUtils.getField(reader, "readChannel");
        try {
            Channel rpc = mock(Channel.class);
            when(rpc.newCall(any(), any())).thenAnswer(invocation -> {
                CallOptions options = invocation.getArgument(1);
                assertNotNull(options.getDeadline());
                assertTrue(options.getDeadline().timeRemaining(TimeUnit.MILLISECONDS) <= 5000);
                throw Status.UNAVAILABLE.asRuntimeException();
            });
            ReflectionTestUtils.setField(reader, "blockingStub", ObReadLogServerGrpc.newBlockingStub(rpc));

            assertThrows(StatusRuntimeException.class, reader::stop);
            assertTrue(transport.isShutdown());
            reader.stop();
            reader.start(() -> true);
            verify(rpc).newCall(any(), any());
        } finally {
            transport.shutdownNow();
        }
    }
}
