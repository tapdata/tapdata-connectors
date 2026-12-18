package io.tapdata.connector.doris.streamload;

import java.util.ArrayList;
import java.util.List;

/** One synchronous PUT. The serializer transfers ownership of each byte array to this batch. */
final class DorisBatch {
    private final long limit;
    final DorisWindowFile.Part disk;
    private final byte[] separator;
    private final byte[] end;
    private final List<byte[]> segments = new ArrayList<>();
    private long length;
    private int rows;

    DorisBatch(long limit, MessageSerializer serializer) {
        this(limit, serializer, null);
    }

    DorisBatch(long limit, MessageSerializer serializer, DorisWindowFile.Part disk) {
        this.disk = disk;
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
        if (disk == null) {
            write(bytes);
        } else {
            disk.add(bytes);
            length += bytes.length;
        }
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
        if (disk == null && bytes.length > 0) segments.add(bytes);
        length += bytes.length;
    }

    DorisBatch jsonPart(int from, long max, MessageSerializer serializer) {
        if (from == 0 && length + end.length <= max) return this;
        DorisBatch part = new DorisBatch(max, serializer, disk == null ? null : disk.emptyPart(serializer));
        part.write(serializer.batchStart());
        for (int i = from; i < rows; i++) {
            // A JSON array stores the opening bracket, then alternating rows and commas.
            byte[] row = disk == null ? segments.get(1 + 2 * i) : null;
            int bytes = disk == null ? row.length : disk.row(i).size;
            if (part.length + (i == from ? 0 : separator.length) + bytes + end.length > max) break;
            if (disk == null) {
                part.addRow(row);
            } else {
                if (part.rows++ > 0) part.length += separator.length;
                part.disk.addSlice(disk.row(i));
                part.length += bytes;
            }
        }
        if (part.rows == 0) throw new IllegalArgumentException("One JSON row exceeds Doris request limit of " + max + " bytes");
        return part;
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
