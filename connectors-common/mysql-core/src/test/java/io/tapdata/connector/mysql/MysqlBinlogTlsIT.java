package io.tapdata.connector.mysql;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import io.tapdata.connector.mysql.config.MysqlConfig;
import io.tapdata.connector.mysql.util.MysqlBinlogPositionUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "TAP_TEST_MYSQL_HOST", matches = ".+")
class MysqlBinlogTlsIT {
    @Test
    void serverReportsCipherOnBinlogDumpWithoutCustomCa() throws Exception {
        String host = System.getenv("TAP_TEST_MYSQL_HOST");
        int port = Integer.parseInt(System.getenv().getOrDefault("TAP_TEST_MYSQL_PORT", "3306"));
        String user = System.getenv("TAP_TEST_MYSQL_USER");
        String password = System.getenv("TAP_TEST_MYSQL_PASSWORD");
        MysqlConfig config = new MysqlConfig();
        config.setHost(host);
        config.setPort(port);
        config.setDatabase("mysql");
        config.setUseSSL(true);
        config.setProperties(new Properties());
        config.generateSSlFile();
        Properties props = MysqlBinlogPositionUtil.connectionProperties(config);
        BinaryLogClient client = new BinaryLogClient(host, port, user, password);
        MysqlBinlogPositionUtil.configureClient(client, props);
        props.setProperty("user", user);
        props.setProperty("password", password);
        String query = "SELECT s.VARIABLE_VALUE FROM performance_schema.status_by_thread s "
                + "JOIN performance_schema.threads t ON t.THREAD_ID=s.THREAD_ID "
                + "WHERE t.PROCESSLIST_ID=? AND s.VARIABLE_NAME='Ssl_cipher'";
        try (Connection db = new com.mysql.cj.jdbc.Driver().connect(config.getDatabaseUrl(), props);
             PreparedStatement statement = db.prepareStatement(query)) {
            client.connect(10000);
            statement.setLong(1, client.getConnectionId());
            try (ResultSet rs = statement.executeQuery()) {
                assertTrue(rs.next(), "No status for binlog connection");
                assertFalse(rs.getString(1).isEmpty(), "Binlog connection uses plaintext");
            }
            try (ResultSet rs = db.createStatement().executeQuery("SHOW SESSION STATUS LIKE 'Ssl_cipher'")) {
                assertTrue(rs.next());
                assertFalse(rs.getString(2).isEmpty(), "Helper JDBC connection uses plaintext");
            }
        } finally {
            client.disconnect();
        }
    }
}
