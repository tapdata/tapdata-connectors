package io.tapdata.oceanbase.cdc;

import io.tapdata.oceanbase.runtime.OceanbaseCdcRuntime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.jar.Attributes;
import java.util.jar.JarFile;

import static org.junit.jupiter.api.Assertions.*;

class OceanbasePackageIT {
    // A test-compile only run has no assembly. Pass the exact delivery artifact to avoid testing a stale jar.
    @Test
    @EnabledIfSystemProperty(named = "ob.mysql.jar", matches = ".+")
    void deliveryJarSupportsConnectionVersionDisplayAndBothPlatforms() throws Exception {
        try (JarFile jar = new JarFile(System.getProperty("ob.mysql.jar"))) {
            Attributes fields = jar.getManifest().getMainAttributes();
            for (String key : new String[]{"Git-Build-Time", "Git-Branch", "Git-Commit-Id", "PDK-API-Version"}) {
                String value = fields.getValue(key);
                assertNotNull(value, key);
                assertFalse(value.trim().isEmpty() || value.contains("${"), key);
            }
            assertTrue(fields.getValue("Git-Commit-Id").matches("[0-9a-fA-F]{7,40}"));
            String time = fields.getValue("Git-Build-Time");
            OffsetDateTime.parse(time, DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ssZ"));
            assertEquals(19, time.substring(0, time.length() - 5).replace("T", " ").length());
            for (String arch : new String[]{"x86_64", "aarch64"}) {
                String path = "native/obcdc/" + OceanbaseCdcRuntime.VERSION + "/linux-" + arch + "/";
                assertNotNull(jar.getEntry(path + "obcdc-helper"), path);
                assertNotNull(jar.getEntry(path + "runtime.zip"), path);
            }
        }
    }
}
