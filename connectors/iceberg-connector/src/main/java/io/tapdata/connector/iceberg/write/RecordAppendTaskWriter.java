package io.tapdata.connector.iceberg.write;

import io.tapdata.connector.iceberg.config.DataFileFormat;
import io.tapdata.connector.iceberg.config.IcebergWriteOptions;
import io.tapdata.connector.iceberg.table.TableHandle;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.PartitionedFanoutWriter;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.UnpartitionedWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.util.PropertyUtil;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Append-only {@link TaskWriter}{@code <Record>} wrapper using {@link UnpartitionedWriter} for
 * unpartitioned tables and {@link PartitionedFanoutWriter} + {@link InternalRecordWrapper} for
 * partitioned tables (Spec §4.6.1).
 */
public final class RecordAppendTaskWriter implements TaskWriter<Record> {

    private final TaskWriter<Record> delegate;

    public RecordAppendTaskWriter(
            TableHandle tableHandle,
            String commitUser,
            long commitSeq,
            IcebergWriteOptions options) {
        Objects.requireNonNull(tableHandle, "tableHandle");
        Objects.requireNonNull(commitUser, "commitUser");
        Objects.requireNonNull(options, "options");

        Table table = WriterTable.forHandle(tableHandle);
        DataFileFormat format = tableHandle.format();
        FileFormat icebergFormat = format.toIceberg();
        PartitionSpec spec = table.spec();
        Schema schema = table.schema();
        FileIO io = table.io();
        long targetFileSize =
                PropertyUtil.propertyAsLong(
                        table.properties(),
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                        TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT);

        Map<String, String> writerProps = new LinkedHashMap<>();
        writerProps.put(format.compressionProperty(), options.compressionCodecFor(format));

        // GenericFileWriterFactory.builderFor(table) is package-private in Iceberg 1.12.0;
        // use the public Builder(Table) constructor directly. The format is passed explicitly so
        // that a configured fileFormat wins over the table's write.format.default.
        FileWriterFactory<Record> fileWriterFactory =
                new GenericFileWriterFactory.Builder(table)
                        .dataFileFormat(icebergFormat)
                        .dataSchema(schema)
                        .writerProperties(writerProps)
                        .build();

        // Omit operationId so OutputFileFactory assigns a fresh UUID per writer and retries never overwrite files.
        OutputFileFactory outputFileFactory =
                OutputFileFactory.builderFor(table, 0, commitSeq)
                        .format(icebergFormat)
                        .build();

        if (spec.isUnpartitioned()) {
            this.delegate =
                    new UnpartitionedWriter<>(
                            spec,
                            icebergFormat,
                            fileWriterFactory,
                            outputFileFactory,
                            io,
                            targetFileSize);
        } else {
            this.delegate =
                    new PartitionedRecordAppendWriter(
                            spec,
                            schema,
                            icebergFormat,
                            fileWriterFactory,
                            outputFileFactory,
                            io,
                            targetFileSize);
        }
    }

    @Override
    public void write(Record row) throws IOException {
        delegate.write(row);
    }

    @Override
    public void abort() throws IOException {
        delegate.abort();
    }

    @Override
    public WriteResult complete() throws IOException {
        return delegate.complete();
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    private static final class PartitionedRecordAppendWriter
            extends PartitionedFanoutWriter<Record> {

        private final PartitionKey partitionKey;
        private final InternalRecordWrapper wrapper;

        PartitionedRecordAppendWriter(
                PartitionSpec spec,
                Schema schema,
                FileFormat format,
                FileWriterFactory<Record> fileWriterFactory,
                OutputFileFactory outputFileFactory,
                FileIO io,
                long targetFileSize) {
            super(spec, format, fileWriterFactory, outputFileFactory, io, targetFileSize);
            this.partitionKey = new PartitionKey(spec, schema);
            this.wrapper = new InternalRecordWrapper(schema.asStruct());
        }

        @Override
        protected PartitionKey partition(Record row) {
            partitionKey.partition(wrapper.wrap(row));
            return partitionKey;
        }
    }
}
