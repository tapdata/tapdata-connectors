package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDateTime;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class TemporalPrecisionIT {
    @Test
    void jsonRoundTrip() throws Throwable {
        roundTrip(new JsonSerializer(), "json");
    }

    @Test
    void csvRoundTrip() throws Throwable {
        roundTrip(new CsvSerializer(), "csv");
    }

    private void roundTrip(MessageSerializer serializer, String format) throws Throwable {
        String user = Objects.requireNonNull(System.getenv("DORIS_USER"));
        String password = System.getenv().getOrDefault("DORIS_PASSWORD", "");
        String name = "tap_precision_" + UUID.randomUUID().toString().replace("-", "");
        String type = TemporalPrecisionTest.infer(6);
        String expected = "2026-12-11 15:37:59.797123";
        TapTable table = new TapTable(name).add(new TapField("v", type).tapType(new TapDateTime()));
        TapInsertRecordEvent event = new TapInsertRecordEvent().init()
                .after(Collections.singletonMap("v", expected.replace(' ', 'T') + "Z"));
        byte[] payload = serializer.serialize(table, event, false);
        try (Connection db = DriverManager.getConnection(System.getenv("DORIS_JDBC_URL"), user, password);
             Statement sql = db.createStatement();
             CloseableHttpClient client = HttpClients.custom().disableRedirectHandling().build()) {
            sql.execute("CREATE TABLE " + name + " (v " + type + " NOT NULL) UNIQUE KEY(v) "
                    + "DISTRIBUTED BY HASH(v) BUCKETS 1 PROPERTIES ('replication_num'='1')");
            try {
                HttpPut put = new HttpPut(System.getenv("DORIS_BE_URL") + "/api/" + db.getCatalog() + "/" + name + "/_stream_load");
                put.setConfig(org.apache.http.client.config.RequestConfig.custom()
                        .setExpectContinueEnabled(true).setConnectTimeout(5000).setSocketTimeout(30000).build());
                put.setHeader("Authorization", "Basic " + Base64.getEncoder().encodeToString(
                        (user + ":" + password).getBytes(StandardCharsets.UTF_8)));
                put.setHeader("format", format);
                put.setHeader("columns", "v," + Constants.DORIS_DELETE_SIGN);
                put.setHeader("column_separator", Constants.FIELD_DELIMITER_DEFAULT);
                put.setEntity(new ByteArrayEntity(payload));
                try (CloseableHttpResponse response = client.execute(put)) {
                    assertEquals(200, response.getStatusLine().getStatusCode());
                    JsonNode result = new ObjectMapper().readTree(response.getEntity().getContent());
                    assertEquals("Success", result.path("Status").asText(), result.toString());
                    assertEquals(1, result.path("NumberLoadedRows").asInt());
                }
                try (ResultSet rows = sql.executeQuery("SELECT CAST(v AS STRING) FROM " + name)) {
                    assertTrue(rows.next());
                    assertEquals(expected, rows.getString(1));
                    assertFalse(rows.next());
                }
            } finally {
                sql.execute("DROP TABLE " + name);
            }
        }
    }
}
