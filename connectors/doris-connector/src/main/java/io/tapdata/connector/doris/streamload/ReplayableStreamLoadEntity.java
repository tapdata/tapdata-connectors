package io.tapdata.connector.doris.streamload;

import org.apache.http.entity.AbstractHttpEntity;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.stream.Collectors;

/** Redirects replay the same serialized segments without copying the entire payload. */
final class ReplayableStreamLoadEntity extends AbstractHttpEntity {
    private final StreamLoadDiagnostics diagnostics;
    private final byte[][] segments;
    private final long length;

    ReplayableStreamLoadEntity(DorisBatch batch, StreamLoadDiagnostics diagnostics) {
        this.segments = batch.snapshot();
        this.length = batch.getContentLength();
        this.diagnostics = diagnostics;
        setContentEncoding("UTF-8");
        setContentType("application/json");
    }

    @Override
    public boolean isRepeatable() {
        return true;
    }

    @Override
    public boolean isStreaming() {
        return false;
    }

    @Override
    public long getContentLength() {
        return length;
    }

    @Override
    public InputStream getContent() {
        return new SequenceInputStream(Collections.enumeration(Arrays.stream(segments)
                .map(ByteArrayInputStream::new).collect(Collectors.toList())));
    }

    @Override
    public void writeTo(OutputStream out) throws IOException {
        diagnostics.bodyWrites++;
        diagnostics.hops.add("bodyStart@" + diagnostics.elapsedMs() + "ms sinceRequestMs="
                + (diagnostics.elapsedMs() - diagnostics.requestStartedMs));
        if (diagnostics.firstBodyMs < 0) diagnostics.firstBodyMs = diagnostics.elapsedMs();
        // Count bytes accepted by the socket stream; this does not imply a committed Doris load.
        for (byte[] segment : segments) {
            for (int offset = 0; offset < segment.length; ) {
                int size = Math.min(8192, segment.length - offset);
                out.write(segment, offset, size);
                diagnostics.bytesWritten += size;
                offset += size;
            }
        }
        out.flush();
    }
}
