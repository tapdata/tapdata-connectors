package io.tapdata.storage.ftp;

import org.apache.commons.net.ftp.FTPClient;
import org.apache.ftpserver.FtpServer;
import org.apache.ftpserver.FtpServerFactory;
import org.apache.ftpserver.ftplet.Authority;
import org.apache.ftpserver.listener.Listener;
import org.apache.ftpserver.listener.ListenerFactory;
import org.apache.ftpserver.usermanager.impl.BaseUser;
import org.apache.ftpserver.usermanager.impl.WritePermission;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class FtpReconnectIT {
    private static class Storage extends FtpFileStorage {
        FTPClient client;
        int connections;
        boolean timeoutOnCompletion;

        @Override
        protected FTPClient createFtpClient() {
            connections++;
            client = new FTPClient() {
                @Override
                public boolean completePendingCommand() throws IOException {
                    if (timeoutOnCompletion) {
                        timeoutOnCompletion = false;
                        // Leave the server's final transfer reply unread on the control socket.
                        throw new SocketTimeoutException("timeout waiting for final reply");
                    }
                    return super.completePendingCommand();
                }
            };
            return client;
        }
    }

    @TempDir Path root;
    private final Storage storage = new Storage();
    private FtpServer server;
    private Listener listener;

    @BeforeEach
    void startServer() throws Exception {
        ListenerFactory listeners = new ListenerFactory();
        listeners.setServerAddress("127.0.0.1");
        listeners.setPort(0);
        listener = listeners.createListener();
        FtpServerFactory factory = new FtpServerFactory();
        factory.addListener("default", listener);
        BaseUser user = new BaseUser();
        user.setName("test");
        user.setPassword("test");
        user.setHomeDirectory(root.toString());
        user.setAuthorities(Collections.<Authority>singletonList(new WritePermission()));
        factory.getUserManager().save(user);
        server = factory.createServer();
        server.start();
        Map<String, Object> config = new HashMap<>();
        config.put("ftpHost", "127.0.0.1");
        config.put("ftpPort", listener.getPort());
        config.put("ftpUsername", "test");
        config.put("ftpPassword", "test");
        config.put("ftpConnectTimeout", 3);
        storage.init(config);
    }

    @AfterEach
    void stopServer() throws Exception {
        try {
            storage.destroy();
        } finally {
            if (server != null && !server.isStopped()) server.stop();
        }
    }

    @Test
    void firstWriteAndReadAfterDisconnect() throws Exception {
        storage.client.disconnect();
        byte[] data = {0, 13, 10, 42};
        storage.saveFile("/data.bin", new ByteArrayInputStream(data), true);
        assertArrayEquals(data, Files.readAllBytes(root.resolve("data.bin")));
        assertNotNull(storage.getFile("/data.bin"));
        assertEquals(2, storage.connections);
        storage.client.disconnect();
        try (InputStream stream = storage.readFile("/data.bin")) {
            Files.copy(stream, root.resolve("copy.bin"));
        }
        assertArrayEquals(data, Files.readAllBytes(root.resolve("copy.bin")));
        assertEquals(3, storage.connections);
    }

    private void simulateIdle() throws ReflectiveOperationException {
        Field lastActivity = FtpFileStorage.class.getDeclaredField("lastActivityNanos");
        lastActivity.setAccessible(true);
        lastActivity.setLong(storage, System.nanoTime() - TimeUnit.MINUTES.toNanos(1));
    }

    @Test
    void silentControlConnectionIsReplacedBeforeUpload() throws Exception {
        listener.getActiveSessions().iterator().next().suspendRead();
        simulateIdle();
        byte[] data = {1, 2, 3};
        storage.saveFile("/data.bin", new ByteArrayInputStream(data), true);
        assertEquals(2, storage.connections);
        assertArrayEquals(data, Files.readAllBytes(root.resolve("data.bin")));
    }

    @Test
    void idleServerCloseTriggersOneReconnectForConcurrentCallers() throws Exception {
        Files.write(root.resolve("data.bin"), new byte[]{42});
        listener.getActiveSessions().iterator().next().closeNow().awaitUninterruptibly();
        // The remote socket is gone, but the client has not observed EOF yet.
        assertTrue(storage.client.isConnected());
        simulateIdle();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Boolean> first = workers.submit(() -> {
                start.await();
                return storage.isFileExist("/data.bin");
            });
            Future<Boolean> second = workers.submit(() -> {
                start.await();
                return storage.isFileExist("/data.bin");
            });
            start.countDown();
            assertTrue(first.get(5, TimeUnit.SECONDS));
            assertTrue(second.get(5, TimeUnit.SECONDS));
            assertEquals(2, storage.connections);
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void failedUploadDoesNotCorruptTheNextFileLookup() throws Exception {
        Files.write(root.resolve("known.bin"), new byte[]{42});
        IOException interrupted = new IOException("source interrupted");
        InputStream source = new InputStream() {
            private int remaining = 16 * 1024;

            @Override
            public int read() throws IOException {
                if (remaining-- > 0) return 1;
                throw interrupted;
            }
        };

        IOException failure = assertThrows(IOException.class,
                () -> storage.saveFile("/partial.bin", source, true));
        assertSame(interrupted, failure.getCause());
        assertEquals(1, storage.connections);

        // The server can still send a final transfer reply on the old control socket.
        assertTrue(storage.isFileExist("/known.bin"));
        assertEquals(2, storage.connections);
        assertTrue(storage.isFileExist("/known.bin"));
        assertEquals(2, storage.connections);
    }

    @Test
    void downloadCloseTimeoutDoesNotCorruptTheNextLookup() throws Exception {
        Files.write(root.resolve("known.bin"), new byte[]{42});
        InputStream input = storage.readFile("/known.bin");
        assertEquals(42, input.read());
        storage.timeoutOnCompletion = true;
        assertThrows(SocketTimeoutException.class, input::close);
        assertEquals(1, storage.connections);

        assertTrue(storage.isFileExist("/known.bin"));
        assertEquals(2, storage.connections);
        assertTrue(storage.isFileExist("/known.bin"));
        assertEquals(2, storage.connections);
    }

    @Test
    void unavailableServerDoesNotConsumeInputOrRetryInALoop() throws Exception {
        storage.client.disconnect();
        server.stop();
        ByteArrayInputStream input = new ByteArrayInputStream(new byte[]{42});
        assertThrows(IOException.class, () -> storage.saveFile("/data.bin", input, true));
        assertEquals(1, input.available());
        assertEquals(2, storage.connections);
    }
}
