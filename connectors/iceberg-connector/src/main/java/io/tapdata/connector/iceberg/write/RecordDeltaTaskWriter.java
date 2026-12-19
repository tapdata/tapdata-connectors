package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.config.DataFileFormat;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.DeleteGranularity;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.Tasks;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Equality-delete upsert writer for V2/V3 tables, ported from Iceberg Flink's
 * {@code BaseDeltaTaskWriter} / {@code UnpartitionedDeltaWriter} / {@code PartitionedDeltaWriter}
 * to {@link Record} + {@link InternalRecordWrapper} (Spec §4.6.2 & §22.2).
 *
 * <p>Uses {@code useDv = tableHandle.formatVersion() >= 3} so V3 tables emit Puffin deletion
 * vectors for same-commit deduplication while V2 tables emit position deletes, with
 * equality deletes for cross-commit updates/deletes. Partitioned tables route via
 * {@code new PartitionKey(spec, deleteSchema)} so PK-only {@code DELETE} events work seamlessly.
 */
public final class RecordDeltaTaskWriter extends BaseTaskWriter<Record> {

    private final Schema schema;
    private final Schema deleteSchema;
    private final InternalRecordWrapper rowWrapper;
    private final InternalRecordWrapper keyWrapper;
    private final PartitionKey partitionKey;
    private final RecordDeltaWriter unpartitionedWriter;
    private final Map<PartitionKey, RecordDeltaWriter> partitionedWriters;

    public static RecordDeltaTaskWriter create(
            TableHandle tableHandle,
            String commitUser,
            long commitSeq,
            Set<Integer> equalityFieldIds,
            IcebergWriteOptions options) {
        Objects.requireNonNull(tableHandle, "tableHandle");
        Objects.requireNonNull(commitUser, "commitUser");
        Objects.requireNonNull(equalityFieldIds, "equalityFieldIds");
        Objects.requireNonNull(options, "options");
        if (equalityFieldIds.isEmpty()) {
            throw new IllegalArgumentException("equalityFieldIds must not be empty");
        }

        Table table = WriterTable.forHandle(tableHandle);
        DataFileFormat format = tableHandle.format();
        FileFormat icebergFormat = format.toIceberg();
        Schema schema = table.schema();
        Schema deleteSchema = TypeUtil.select(schema, equalityFieldIds);
        int[] eqIds = equalityFieldIds.stream().mapToInt(Integer::intValue).toArray();

        long targetFileSize =
                PropertyUtil.propertyAsLong(
                        table.properties(),
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT);

        Map<String, String> writerProps = new LinkedHashMap<>();
        String codec = options.compressionCodecFor(format);
        writerProps.put(format.compressionProperty(), codec);
        writerProps.put(format.deleteCompressionProperty(), codec);

        // Delete files share the data file format, so both are passed explicitly.
        FileWriterFactory<Record> fileWriterFactory =
                new GenericFileWriterFactory.Builder(table)
                        .dataFileFormat(icebergFormat)
                        .deleteFileFormat(icebergFormat)
                        .dataSchema(schema)
                        .equalityFieldIds(eqIds)
                        .equalityDeleteRowSchema(deleteSchema)
                        .writerProperties(writerProps)
                        .build();

        // Omit operationId so OutputFileFactory assigns a fresh UUID per writer and retries never overwrite files.
        OutputFileFactory outputFileFactory =
                OutputFileFactory.builderFor(table, 0, commitSeq)
                        .format(icebergFormat)
                        .build();

        boolean useDv = tableHandle.formatVersion() >= 3;
        return new RecordDeltaTaskWriter(
                table.spec(),
                icebergFormat,
                fileWriterFactory,
                outputFileFactory,
                table.io(),
                targetFileSize,
                schema,
                deleteSchema,
                useDv);
    }

    private RecordDeltaTaskWriter(
            PartitionSpec spec,
            FileFormat format,
            FileWriterFactory<Record> fileWriterFactory,
            OutputFileFactory outputFileFactory,
            FileIO io,
            long targetFileSize,
            Schema schema,
            Schema deleteSchema,
            boolean useDv) {
        super(spec, format, fileWriterFactory, outputFileFactory, io, targetFileSize, useDv);
        this.schema = schema;
        this.deleteSchema = deleteSchema;
        this.rowWrapper = new InternalRecordWrapper(schema.asStruct());
        this.keyWrapper = new InternalRecordWrapper(deleteSchema.asStruct());
        if (spec.isUnpartitioned()) {
            this.partitionKey = null;
            this.unpartitionedWriter = new RecordDeltaWriter(null);
            this.partitionedWriters = null;
        } else {
            this.partitionKey = new PartitionKey(spec, deleteSchema);
            this.unpartitionedWriter = null;
            this.partitionedWriters = new HashMap<>();
        }
    }

    public Schema deleteSchema() {
        return deleteSchema;
    }

    /** Upsert semantics: equality-delete prior rows matching {@code key}, then insert {@code row}. */
    public void upsert(Record key, Record row) throws IOException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(row, "row");
        RecordDeltaWriter writer = routeByKey(key);
        writer.deleteKey(key);
        writer.write(row);
    }

    /** Delete semantics: emit key-only equality delete (or internal pos-delete if written in same commit). */
    public void deleteKey(Record key) throws IOException {
        Objects.requireNonNull(key, "key");
        RecordDeltaWriter writer = routeByKey(key);
        writer.deleteKey(key);
    }

    @Override
    public void write(Record row) throws IOException {
        throw new UnsupportedOperationException("Use upsert(key, row) or deleteKey(key)");
    }

    private RecordDeltaWriter routeByKey(Record key) {
        if (unpartitionedWriter != null) {
            return unpartitionedWriter;
        }
        partitionKey.partition(keyWrapper.wrap(key));
        RecordDeltaWriter writer = partitionedWriters.get(partitionKey);
        if (writer == null) {
            PartitionKey copied = partitionKey.copy();
            writer = new RecordDeltaWriter(copied);
            partitionedWriters.put(copied, writer);
        }
        return writer;
    }

    @Override
    public void close() throws IOException {
        try {
            if (unpartitionedWriter != null) {
                unpartitionedWriter.close();
            } else if (partitionedWriters != null) {
                Tasks.foreach(partitionedWriters.values())
                        .throwFailureWhenFinished()
                        .noRetry()
                        .run(RecordDeltaWriter::close, IOException.class);
                partitionedWriters.clear();
            }
        } finally {
            super.close();
        }
    }

    private final class RecordDeltaWriter extends BaseEqualityDeltaWriter {
        RecordDeltaWriter(PartitionKey partition) {
            super(partition, schema, deleteSchema, DeleteGranularity.FILE, dvFileWriter());
        }

        @Override
        protected StructLike asStructLike(Record data) {
            return rowWrapper.wrap(data);
        }

        @Override
        protected StructLike asStructLikeKey(Record key) {
            return keyWrapper.wrap(key);
        }
    }
}
