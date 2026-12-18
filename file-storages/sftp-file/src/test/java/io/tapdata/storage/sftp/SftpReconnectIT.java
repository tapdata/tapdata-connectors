package io.tapdata.storage.sftp;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.Session;
import com.jcraft.jsch.SftpException;
import org.apache.sshd.common.file.virtualfs.VirtualFileSystemFactory;
import org.apache.sshd.common.keyprovider.KeyPairProvider;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.sftp.server.SftpSubsystemFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class SftpReconnectIT {
    @TempDir Path root;
    private final SshServer server = SshServer.setUpDefaultServer();
    private final SftpFileStorage storage = new SftpFileStorage();

    @BeforeEach
    void startServer() throws Exception {
        server.setHost("127.0.0.1");
        server.setPort(0);
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(256);
        server.setKeyPairProvider(KeyPairProvider.wrap(generator.generateKeyPair()));
        server.setPasswordAuthenticator((user, password, session) ->
                "test".equals(user) && "test".equals(password));
        server.setSubsystemFactories(Collections.singletonList(new SftpSubsystemFactory.Builder().build()));
        server.setFileSystemFactory(new VirtualFileSystemFactory(root));
        server.start();
        Map<String, Object> config = new HashMap<>();
        config.put("sftpHost", "127.0.0.1");
        config.put("sftpPort", server.getPort());
        config.put("sftpUsername", "test");
        config.put("sftpPassword", "test");
        config.put("sftpConnectionTimeoutMillis", 1500);
        storage.init(config);
    }

    @AfterEach
    void stopServer() throws Exception {
        try {
            storage.destroy();
        } finally {
            server.stop(true);
        }
    }

    private ChannelSftp channel() throws ReflectiveOperationException {
        Field field = SftpFileStorage.class.getDeclaredField("channel");
        field.setAccessible(true);
        return (ChannelSftp) field.get(storage);
    }

    private void simulateIdle() throws ReflectiveOperationException {
        Field field = SftpFileStorage.class.getDeclaredField("lastActivityNanos");
        field.setAccessible(true);
        field.setLong(storage, System.nanoTime() - TimeUnit.MINUTES.toNanos(1));
    }

    @Test
    void firstWriteAndReadAfterChannelOrSessionLoss() throws Exception {
        ChannelSftp first = channel();
        first.disconnect();
        byte[] data = {0, 13, 10, 42};
        storage.saveFile("/data.bin", new ByteArrayInputStream(data), true);
        assertArrayEquals(data, Files.readAllBytes(root.resolve("data.bin")));
        ChannelSftp second = channel();
        assertNotSame(first, second);
        assertEquals(1500, second.getSession().getServerAliveInterval());
        assertEquals(3, second.getSession().getServerAliveCountMax());
        simulateIdle();
        assertNotNull(storage.getFile("/data.bin"));
        assertSame(second, channel());
        Session session = second.getSession();
        session.disconnect();
        try (InputStream stream = storage.readFile("/data.bin")) {
            Files.copy(stream, root.resolve("copy.bin"));
        }
        assertArrayEquals(data, Files.readAllBytes(root.resolve("copy.bin")));
        ChannelSftp third = channel();
        assertNotSame(second, third);
    }

    @Test
    void idleServerClosureIsDetectedBeforeFind() throws Exception {
        Files.write(root.resolve("data.bin"), new byte[]{42});
        ChannelSftp original = channel();
        server.getActiveSessions().forEach(active -> active.close(true));
        simulateIdle();
        assertNotNull(storage.getFile("/data.bin"));
        assertNotSame(original, channel());
    }

    @Test
    void unresponsiveSessionIsReplacedBeforeWriting() throws Exception {
        ChannelSftp original = channel();
        server.getActiveSessions().iterator().next().getIoSession().suspendRead();
        assertTrue(original.isConnected());
        simulateIdle();
        byte[] data = {1, 2, 3};
        storage.saveFile("/data.bin", new ByteArrayInputStream(data), true);
        assertNotSame(original, channel());
        assertArrayEquals(data, Files.readAllBytes(root.resolve("data.bin")));
    }

    @Test
    void neverReplacesAChannelWhileAnInputStreamIsOpen() throws Exception {
        Files.write(root.resolve("data.bin"), new byte[]{42});
        ChannelSftp original = channel();
        try (InputStream input = storage.readFile("/data.bin")) {
            assertNotNull(input);
            original.disconnect();
            assertThrows(SftpException.class, () -> storage.getFile("/data.bin"));
            assertSame(original, channel());
            // Closing the dead handle still reports the transfer error and releases the permit.
            assertThrows(IOException.class, input::close);
        }
        assertNotNull(storage.getFile("/data.bin"));
        assertNotSame(original, channel());
    }

    @Test
    void interruptedTransferIsNotReplayed() throws Exception {
        ChannelSftp original = channel();
        Session session = original.getSession();
        ByteArrayInputStream input = new ByteArrayInputStream(new byte[65536]) {
            @Override
            public int read(byte[] b, int off, int len) {
                session.disconnect();
                return super.read(b, off, len);
            }
        };
        assertThrows(SftpException.class, () -> storage.saveFile("/partial", input, true));
        assertTrue(input.available() < 65536);
        assertSame(original, channel());
    }
}
