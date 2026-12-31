package io.tapdata.connector.paimon.service;

import io.tapdata.entity.logger.Log;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.*;
import java.util.*;
import java.util.jar.JarFile;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class PaimonFlinkPackageIT {
    @TempDir Path temp;

    @Test
    void shadedPluginOwnsPlannerServicesAndExecutesAQuery() throws Exception {
        Path path = Paths.get(System.getProperty("connector.jar"));
        try (JarFile jar = new JarFile(path.toFile())) {
            for (String name : List.of("org/apache/paimon/utils/HintFileUtils.class","org/apache/paimon/utils/ThreadUtils.class",
                    "org/apache/flink/sql/parser/impl/FlinkSqlParserImpl.class", "META-INF/services/org.apache.flink.table.factories.Factory",
                    "META-INF/services/org.apache.flink.core.execution.PipelineExecutorFactory")) {
                assertNotNull(jar.getEntry(name), name);
            }
            assertFalse(jar.stream().anyMatch(entry -> entry.getName().startsWith("net/sf/jsqlparser/")
                    || entry.getName().startsWith("org/rocksdb/") || entry.getName().contains("librocksdbjni")));
        }
        PaimonFlinkQueryIT.seed(temp);
        Thread thread = Thread.currentThread();
        ClassLoader original = thread.getContextClassLoader();
        try (URLClassLoader loader = new URLClassLoader(new URL[]{path.toUri().toURL()}, original) {
            @Override
            protected synchronized Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("org.apache.flink.") || name.startsWith("org.apache.paimon.")
                        || name.startsWith("org.apache.calcite.") || name.startsWith("io.tapdata.connector.paimon.")) {
                    Class<?> loaded = findLoadedClass(name);
                    if (loaded == null) loaded = findClass(name);
                    if (resolve) resolveClass(loaded);
                    return loaded;
                }
                return super.loadClass(name, resolve);
            }

            @Override
            public Enumeration<URL> getResources(String name) throws java.io.IOException {
                if (name.startsWith("META-INF/services/org.apache.flink") || name.startsWith("META-INF/services/org.apache.paimon"))
                    return findResources(name);
                return super.getResources(name);
            }
        }) {
            thread.setContextClassLoader(loader);
            Class<?> configType = loader.loadClass("io.tapdata.connector.paimon.config.PaimonConfig");
            Object config = configType.getConstructor().newInstance();
            configType.getMethod("setWarehouse", String.class).invoke(config, temp.toString());
            configType.getMethod("setDatabase", String.class).invoke(config, "sample");
            configType.getMethod("setStorageType", String.class).invoke(config, "local");
            configType.getMethod("setDiskTmpDir", String.class).invoke(config, Files.createDirectory(temp.resolve("tmp")).toString());
            Class<?> serviceType = loader.loadClass("io.tapdata.connector.paimon.service.PaimonService");
            Log log = mock(Log.class);
            Object service = serviceType.getConstructor(configType, Log.class).newInstance(config, log);
            try {
                serviceType.getMethod("init").invoke(service);
                Object result = serviceType.getMethod("executeQuery", String.class, Log.class).invoke(service,
                        "SELECT AVG(id) AS mean_id FROM orders WHERE id BETWEEN 1 AND 2", log);
                assertEquals(List.of(Map.of("mean_id", new java.math.BigDecimal("1.5"))), result);
            } finally {
                serviceType.getMethod("close").invoke(service);
            }
        } finally {
            thread.setContextClassLoader(original);
        }
    }
}
