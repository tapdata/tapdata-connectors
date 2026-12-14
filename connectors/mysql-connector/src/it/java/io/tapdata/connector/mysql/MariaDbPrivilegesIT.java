package io.tapdata.connector.mysql;

import io.tapdata.connector.mysql.config.MysqlConfig;
import io.tapdata.entity.utils.DataMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import static org.junit.jupiter.api.Assertions.*;

/** MariaDB 11.4 with log_bin enabled and REPLICATION SLAVE, BINLOG MONITOR (no SUPER). */
@EnabledIfEnvironmentVariable(named = "MARIADB_MONITOR_HOST", matches = ".+")
class MariaDbPrivilegesIT {
    @Test
    void monitorCanReadBinlogPosition() throws Throwable {
        DataMap values = DataMap.create();
        values.put("host", System.getenv("MARIADB_MONITOR_HOST"));
        values.put("port", Integer.parseInt(System.getenv().getOrDefault("MARIADB_MONITOR_PORT", "3306")));
        values.put("database", System.getenv("MARIADB_MONITOR_DATABASE"));
        values.put("user", System.getenv("MARIADB_MONITOR_USER"));
        values.put("password", System.getenv("MARIADB_MONITOR_PASSWORD"));
        MysqlConfig config = new MysqlConfig().load(values);
        MysqlConnectionTest check = new MysqlConnectionTest(config, item -> {}, null);
        MysqlJdbcContextV2 jdbc = new MysqlJdbcContextV2(config);
        try {
            assertTrue(check.testCDCPrivileges());
            assertNotNull(jdbc.readBinlogPosition());
        } finally {
            jdbc.close();
            check.close();
        }
    }
}
