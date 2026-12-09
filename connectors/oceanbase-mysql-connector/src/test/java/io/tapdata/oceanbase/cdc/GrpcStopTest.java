package io.tapdata.oceanbase.cdc;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.tapdata.data.ob.ObReadLogServerGrpc;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class GrpcStopTest {
    @Test void failedStopHasDeadlineAndIsNotRepeated() {
        Channel channel = mock(Channel.class);
        when(channel.newCall(any(), any())).thenAnswer(invocation -> {
            CallOptions options = invocation.getArgument(1);
            assertNotNull(options.getDeadline());
            assertTrue(options.getDeadline().timeRemaining(TimeUnit.MILLISECONDS) <= 5000);
            assertTrue(options.getDeadline().timeRemaining(TimeUnit.MILLISECONDS) > 0);
            throw Status.UNAVAILABLE.asRuntimeException();
        });
        OceanbaseReaderV2 reader = new OceanbaseReaderV2(new OceanbaseConfig(), "stop-test");
        ReflectionTestUtils.setField(reader, "blockingStub", ObReadLogServerGrpc.newBlockingStub(channel));
        assertThrows(StatusRuntimeException.class, reader::stop);
        assertDoesNotThrow(reader::stop);
        verify(channel, times(1)).newCall(any(), any());
    }
}
