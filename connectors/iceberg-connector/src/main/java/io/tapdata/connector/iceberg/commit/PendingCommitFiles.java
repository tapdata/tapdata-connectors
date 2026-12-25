package io.tapdata.connector.iceberg.commit;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Pending commit file manifest persisted to {@code stateMap} before {@code operation.commit()}
 * so R3 startup recovery can clean up uncommitted files without listing object storage (FR-015).
 */
public final class PendingCommitFiles {

    private final long seq;
    private final List<String> files;

    public PendingCommitFiles(long seq, List<String> files) {
        this.seq = seq;
        this.files =
                files == null
                        ? Collections.emptyList()
                        : Collections.unmodifiableList(new ArrayList<>(files));
    }

    public long getSeq() {
        return seq;
    }

    public List<String> getFiles() {
        return files;
    }
}
