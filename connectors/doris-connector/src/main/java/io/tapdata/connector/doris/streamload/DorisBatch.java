package io.tapdata.connector.doris.streamload;

import io.tapdata.entity.event.dml.TapRecordEvent;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** One table and column set. Store each serialized row once until the upload starts. */
final class DorisBatch {
    final DorisWriteSchema schema;
    final Set<String> columns;
    private final long limit;
    final DorisWindowFile.Part disk;
    private final int startLength;
    private final byte[] separator;
    private final byte[] end;
    private final List<byte[]> segments = new ArrayList<>();
    private long length;
    private int rows;
    private boolean finished;
    private final boolean json;
    private List<Object> rowKeys;

    DorisBatch(long limit, MessageSerializer serializer) {
        this(limit, serializer, null);
    }

    DorisBatch(long limit, MessageSerializer serializer, DorisWriteSchema schema, Set<String> columns) {
        this(limit, serializer, null, schema, columns);
    }

    DorisBatch(long limit, MessageSerializer serializer, DorisWindowFile.Part disk) {
        this(limit, serializer, disk, null, null);
    }

    DorisBatch(long limit, MessageSerializer serializer, DorisWindowFile.Part disk,
               DorisWriteSchema schema, Set<String> columns) {
        this.schema = schema;
        this.columns = columns == null ? Collections.emptySet() : new HashSet<>(columns);
        json = serializer instanceof JsonSerializer;
        this.disk = disk;
        this.limit = limit;
        startLength = serializer.batchStart().length;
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
        long bytes = other.length - other.startLength;
        if (length + separator.length + bytes + end.length > limit) return false;
        write(separator);
        if (disk == null) {
            for (int i = 1; i < other.segments.size(); i++) write(other.segments.get(i));
        } else {
            disk.append(other.disk);
            length += bytes;
        }
        rows += other.rows;
        return true;
    }

    void write(byte[] bytes) {
        if (disk == null && bytes.length > 0) segments.add(bytes);
        length += bytes.length;
    }

    DorisBatch jsonPart(int from, long max, MessageSerializer serializer) {
        if (from == 0 && length + (finished ? 0 : end.length) <= max) return this;
        DorisBatch part = new DorisBatch(max, serializer, disk == null ? null : disk.emptyPart(serializer), schema, columns);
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
        if (!finished) write(end);
        finished = true;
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
        finished = false;
    }

    void add(TapRecordEvent event, byte[] row) {
        if (rows == 0 && schema.partialUpdate() && json) rowKeys = new ArrayList<>();
        if (rowKeys != null) rowKeys.add(DorisRowKey.capture(event, schema));
        addRow(row);
    }

    List<Object> keys() {
        return rowKeys;
    }

    DorisBatch emptyJson(MessageSerializer serializer) {
        DorisBatch result = new DorisBatch(limit, serializer, disk == null ? null : disk.emptyPart(serializer),
                schema, columns);
        result.write(serializer.batchStart());
        return result;
    }

    int rowSize(int index) {
        return disk == null ? segments.get(1 + 2 * index).length : disk.row(index).size;
    }

    // Reuse the JSON array's row bytes or sealed disk slices. Never reserialize an event.
    void copyRow(DorisBatch source, int index) {
        if (disk == null) {
            addRow(source.segments.get(1 + 2 * index));
        } else {
            if (rows++ > 0) length += separator.length;
            disk.addSlice(source.disk.row(index));
            length += source.rowSize(index);
        }
    }
}
