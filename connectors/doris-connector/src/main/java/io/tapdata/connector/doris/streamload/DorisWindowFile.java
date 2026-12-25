package io.tapdata.connector.doris.streamload;

import io.tapdata.entity.logger.Log;
import org.apache.http.entity.AbstractHttpEntity;

import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** One sequential writer per window. Sealed slices use positional reads, including on redirects. */
final class DorisWindowFile implements AutoCloseable {
    private final Log log;
    private final FileChannel channel;
    private long length;

    DorisWindowFile(Log log) {
        this.log = log;
        try {
            Path dir = Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir"), "tapdata-doris"));
            Path path = dir.resolve(UUID.randomUUID() + ".tmp");
            Set<StandardOpenOption> flags = EnumSet.of(StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.DELETE_ON_CLOSE);
            boolean posix = dir.getFileSystem().supportedFileAttributeViews().contains("posix");
            channel = posix
                    ? FileChannel.open(path, flags, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))
                    : FileChannel.open(path, flags);
            // On Unix the JDK tries to unlink on open. Never write data if the name is still visible.
            if (posix && !Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) {
                channel.close();
                throw new IOException("Cannot unlink Doris cache file in " + dir);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot create Doris disk cache", e);
        }
    }

    void seal() {
        try {
            if (channel.size() != length) throw new IOException("Doris cache length mismatch");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void close() {
        try {
            channel.close();
        } catch (IOException e) {
            log.warn("[DorisWindowFile] Cannot close Doris disk cache: {}", e.getMessage());
        }
    }

    static final class Slice {
        final long offset;
        final int size;

        Slice(long offset, int size) {
            this.offset = offset;
            this.size = size;
        }
    }

    final class Part extends AbstractHttpEntity {
        private final List<Slice> rows = new ArrayList<>();
        private final byte[] start;
        private final byte[] separator;
        private final byte[] end;
        private long bytes;
        private StreamLoadDiagnostics diagnostics;

        Part(MessageSerializer serializer) {
            start = serializer.batchStart();
            separator = serializer.lineEnd();
            end = serializer.batchEnd();
            bytes = (long) start.length + end.length;
            setContentEncoding("UTF-8");
            setContentType("application/json");
        }

        void add(byte[] row) {
            ByteBuffer buffer = ByteBuffer.wrap(row);
            try {
                while (buffer.hasRemaining()) {
                    if (channel.write(buffer) <= 0) throw new IOException("Incomplete Doris disk cache write");
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            addSlice(new Slice(length, row.length));
            length += row.length;
        }

        // Reuse the sealed file when a BE rejects a request before starting a transaction.
        void addSlice(Slice row) {
            if (!rows.isEmpty()) bytes += separator.length;
            rows.add(row);
            bytes += row.size;
        }

        Slice row(int index) {
            return rows.get(index);
        }

        int rows() {
            return rows.size();
        }

        void append(Part other) {
            rows.addAll(other.rows);
            bytes += separator.length + other.bytes - start.length - end.length;
        }

        Part emptyPart(MessageSerializer serializer) {
            return new Part(serializer);
        }

        Part request(StreamLoadDiagnostics diagnostics) {
            this.diagnostics = diagnostics;
            return this;
        }

        @Override public boolean isRepeatable() { return true; }
        @Override public boolean isStreaming() { return false; }
        @Override public long getContentLength() { return bytes; }

        @Override
        public InputStream getContent() {
            return new InputStream() {
                private int index;
                private int consumed;
                private ByteBuffer marker = ByteBuffer.wrap(start);

                @Override
                public int read() throws IOException {
                    byte[] one = new byte[1];
                    return read(one, 0, 1) == -1 ? -1 : one[0] & 255;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    if (len == 0) return 0;
                    while (true) {
                        if (marker.hasRemaining()) {
                            int count = Math.min(len, marker.remaining());
                            marker.get(b, off, count);
                            return count;
                        }
                        if (index == rows.size()) return -1;
                        Slice row = rows.get(index);
                        if (consumed < row.size) {
                            ByteBuffer target = ByteBuffer.wrap(b, off, Math.min(len, row.size - consumed));
                            int count = channel.read(target, row.offset + consumed);
                            if (count <= 0) throw new EOFException("Incomplete Doris disk cache row");
                            consumed += count;
                            return count;
                        }
                        consumed = 0;
                        marker = ByteBuffer.wrap(++index == rows.size() ? end : separator);
                    }
                }
            };
        }

        @Override
        public void writeTo(OutputStream out) throws IOException {
            diagnostics.bodyWrites++;
            if (diagnostics.firstBodyMs < 0) diagnostics.firstBodyMs = diagnostics.elapsedMs();
            BufferedOutputStream buffered = new BufferedOutputStream(out, 8192);
            try (InputStream input = getContent()) {
                byte[] block = new byte[64 * 1024];
                int count;
                while ((count = input.read(block)) != -1) {
                    buffered.write(block, 0, count);
                    diagnostics.bytesWritten += count;
                }
            }
            buffered.flush();
        }
    }
}
