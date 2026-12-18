package io.tapdata.connector.doris.streamload;

import java.util.ArrayList;
import java.util.List;

/** One synchronous PUT. The serializer transfers ownership of each byte array to this batch. */
final class DorisBatch {
    private final long limit;
    private final byte[] separator;
    private final byte[] end;
    private final List<byte[]> segments = new ArrayList<>();
    private long length;
    private int rows;

    DorisBatch(long limit, MessageSerializer serializer) {
        this.limit = limit;
        separator = serializer.lineEnd();
        end = serializer.batchEnd();
    }

    boolean canWrite(int bytes) {
        // A single oversize record travels alone, without waiting for a buffer to drain.
        return rows == 0 || length + separator.length + bytes + end.length <= limit;
    }

    void addRow(byte[] bytes) {
        if (rows++ > 0) write(separator);
        write(bytes);
    }

    // Both open JSON batches have a leading '[' and no closing ']' yet.
    boolean appendJson(DorisBatch other) {
        long bytes = other.length - other.segments.get(0).length;
        if (length + separator.length + bytes + end.length > limit) return false;
        write(separator);
        for (int i = 1; i < other.segments.size(); i++) write(other.segments.get(i));
        rows += other.rows;
        return true;
    }

    void write(byte[] bytes) {
        if (bytes.length > 0) segments.add(bytes);
        length += bytes.length;
    }

    int rows() {
        return rows;
    }

    void finish() {
        write(end);
    }

    long getContentLength() {
        return length;
    }

    byte[][] snapshot() {
        return segments.toArray(new byte[segments.size()][]);
    }

    void clear() {
        segments.clear();
        length = 0;
        rows = 0;
    }
}
