package io.tapdata.connector.iceberg.commit;

import java.util.Locale;

public enum CommitTrigger {
    SIZE,
    TIME,
    FINAL,
    DDL;

    public String logValue() {
        return name().toLowerCase(Locale.ROOT);
    }
}
