package io.tapdata.oceanbase.cdc;

import io.tapdata.oceanbase.bean.OceanbaseConfig;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.StringWriter;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NativeLogConfigTest {
    @Test
    void debugRequiresExplicitOptIn() throws IOException {
        OceanbaseConfig config = new OceanbaseConfig();
        check(config, "ALL.*:WARN;TLOG.*:INFO;TLOG.FETCHER:INFO;STORAGE.TRANS:WARN");
        config.setCdcDebugLog(true);
        check(config, "ALL.*:WARN;STORAGE.TRANS:DEBUG;TLOG.*:INFO;TLOG.FETCHER:DEBUG");
        config.setCdcDebugLog(false);
        check(config, "ALL.*:WARN;TLOG.*:INFO;TLOG.FETCHER:INFO;STORAGE.TRANS:WARN");
        config.setCdcDebugLog(null);
        check(config, "ALL.*:WARN;TLOG.*:INFO;TLOG.FETCHER:INFO;STORAGE.TRANS:WARN");
    }

    private void check(OceanbaseConfig config, String level) throws IOException {
        StringWriter out = new StringWriter();
        OceanbaseNativeReader.writeLogConfig(out, config.getCdcDebugLog());
        assertEquals("init_log_level=ALL.*:INFO;PALF.*:WARN;SHARE.SCHEMA:INFO\n"
                + "log_level=" + level + "\nmax_log_file_count=10\n", out.toString());
    }
}
