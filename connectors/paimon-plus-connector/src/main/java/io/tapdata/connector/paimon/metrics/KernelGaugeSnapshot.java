package io.tapdata.connector.paimon.metrics;

import io.tapdata.connector.paimon.metrics.PaimonMetricsRegistry.TableMetricScope;

/** Constructed only on the exclusive writer/committer path. No native suppliers escape. */
final class KernelGaugeSnapshot {
    final long sampleSequence;
    final long sampledAtNanos;
    final long numWriters;
    final long bufferUsedBytes;
    final long bufferTotalBytes;
    final long bufferPreemptCount;
    final long maxLevel0FileCount;
    final double avgLevel0FileCount;
    final long maxTotalFileBytes;
    final double avgTotalFileBytes;
    final double avgCompactionTimeMs;

    KernelGaugeSnapshot(
            TableMetricScope scope, TableMetricCapabilities cap, long sequence, long now) {
        sampleSequence = sequence;
        sampledAtNanos = now;
        numWriters = scope.sample("writerBuffer", "numWriters").longValue();
        bufferUsedBytes = scope.sample("writerBuffer", "usedWriteBufferSizeByte").longValue();
        bufferTotalBytes = scope.sample("writerBuffer", "totalWriteBufferSizeByte").longValue();
        bufferPreemptCount = scope.sample("writerBuffer", "bufferPreemptCount").longValue();
        maxLevel0FileCount =
                cap.level0Supported
                        ? scope.sample("compaction", "maxLevel0FileCount").longValue()
                        : -1;
        avgLevel0FileCount =
                cap.level0Supported
                        ? scope.sample("compaction", "avgLevel0FileCount").doubleValue()
                        : -1;
        maxTotalFileBytes =
                cap.level0Supported
                        ? scope.sample("compaction", "maxTotalFileSize").longValue()
                        : -1;
        avgTotalFileBytes =
                cap.level0Supported
                        ? scope.sample("compaction", "avgTotalFileSize").doubleValue()
                        : -1;
        avgCompactionTimeMs =
                cap.onlineCompaction
                        ? scope.sample("compaction", "avgCompactionTime").doubleValue()
                        : -1;
    }
}
