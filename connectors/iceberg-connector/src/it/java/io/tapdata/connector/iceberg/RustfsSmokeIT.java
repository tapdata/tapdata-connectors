package io.tapdata.connector.iceberg;

import io.tapdata.connector.iceberg.catalog.CatalogConfig;
import io.tapdata.connector.iceberg.catalog.CatalogHandle;
import io.tapdata.connector.iceberg.catalog.HadoopCatalogProvider;
import io.tapdata.connector.iceberg.commit.CommitPlanner;
import io.tapdata.connector.iceberg.commit.CommitStateStore;
import io.tapdata.connector.iceberg.commit.MicroBatchCoordinator;
import io.tapdata.connector.iceberg.commit.TableCommitter;
import io.tapdata.connector.iceberg.config.IcebergConfig;
import io.tapdata.connector.iceberg.service.IcebergService;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.schema.TapTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.junit.jupiter.api.Assumptions;
import com.github.dockerjava.api.DockerClient;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;

import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Smoke test against a RustFS object store started with Testcontainers: the connector must
 * create a table over S3A, write rows, and read the same rows back through Iceberg.
 *
 * <p>Skipped (reported as one skipped test) when no Docker daemon is reachable, or when no configured
 * registry serves the images; see {@link DockerImages}. The assumptions live in the test method on purpose:
 * an assumption aborted in {@code @BeforeAll} is reported as zero tests run.
 */
public class RustfsSmokeIT {

    private static DockerImageName rustfsImage(String registry) {
        return DockerImageName.parse(registry + "/" + DockerImages.RUSTFS_IMAGE);
    }
    private static final int S3_PORT = 9000;
    private static final String ACCESS_KEY = "iceberg-it-access";
    private static final String SECRET_KEY = "iceberg-it-secret";
    private static final String BUCKET = "iceberg-rustfs-it";
    private static final String NAMESPACE = "rustfs_db";
    private static final String TABLE = "rustfs_orders";

    @Test
    void createsTableWritesAndReadsBackThroughS3a() throws Exception {
        DockerClient docker = DockerImages.dockerClientOrNull();
        Assumptions.assumeTrue(docker != null, "Skipping RustFS IT: no Docker daemon is reachable");
        List<String> registries = DockerImages.registries();
        String registry = DockerImages.pull(docker, registries, DockerImages.RUSTFS_IMAGE, DockerImages.RYUK_IMAGE);
        Assumptions.assumeTrue(
                registry != null,
                "Skipping RustFS IT: no registry out of " + registries + " serves the RustFS and Ryuk images");
        DockerImageName rustfsImage = rustfsImage(registry);

        try (GenericContainer<?> rustfs = startRustfs(rustfsImage)) {
            String endpoint = "http://" + rustfs.getHost() + ":" + rustfs.getMappedPort(S3_PORT);
            ensureBucket(endpoint);

            Map<String, Object> conn = new LinkedHashMap<>();
            conn.put("catalogType", "hadoop");
            conn.put("warehouse", "s3a://" + BUCKET + "/warehouse");
            conn.put("namespace", NAMESPACE);
            conn.put("accessKey", ACCESS_KEY);
            conn.put("secretKey", SECRET_KEY);
            conn.put("endpoint", endpoint);
            conn.put("region", "us-east-1");
            IcebergConfig config =
                    IcebergConfig.fromMaps(conn, Collections.emptyMap(), Collections.emptyMap());

            HadoopCatalogProvider provider = new HadoopCatalogProvider();
            provider.testConnection(CatalogConfig.from(config));

            CatalogHandle handle = provider.create(CatalogConfig.from(config));
            try {
                CommitStateStore store = new CommitStateStore(new TestFixtures.MemoryKVMap());
                String user = store.commitUser();
                IcebergService service =
                        new IcebergService(
                                config,
                                handle,
                                store,
                                new TableCommitter(new CommitPlanner(user), user),
                                new MicroBatchCoordinator(10, 60_000L),
                                o -> {},
                                null);
                try {
                    TapTable tapTable = TestFixtures.simpleTapTable(TABLE);
                    service.createTable(null, new TapCreateTableEvent().table(tapTable));
                    service.writeRecords(
                            null,
                            List.of(
                                    TestFixtures.initialInsert(TABLE, Map.of("id", 1L, "name", "alpha")),
                                    TestFixtures.initialInsert(TABLE, Map.of("id", 2L, "name", "beta")),
                                    TestFixtures.initialInsert(TABLE, Map.of("id", 3L, "name", "gamma"))),
                            tapTable);
                    service.afterInitialSync(null, tapTable);

                    Table table = handle.catalog().loadTable(TableIdentifier.of(NAMESPACE, TABLE));
                    assertEquals("true", table.properties().get(TableProperties.OBJECT_STORE_ENABLED));
                    assertTrue(table.location().startsWith("s3a://" + BUCKET + "/"), table.location());
                    assertTrue(table.currentSnapshot() != null, "initial sync must produce a snapshot");

                    Map<Long, String> byId = new LinkedHashMap<>();
                    for (Record row : TestFixtures.readAllRows(table)) {
                        byId.put((Long) row.getField("id"), (String) row.getField("name"));
                    }
                    assertEquals(
                            Map.of(1L, "alpha", 2L, "beta", 3L, "gamma"),
                            byId,
                            "rows written over S3A must read back unchanged from RustFS");
                } finally {
                    service.stop();
                }
            } finally {
                handle.close();
            }
        }
    }

    private static GenericContainer<?> startRustfs(DockerImageName image) {
        GenericContainer<?> rustfs =
                new GenericContainer<>(image)
                        .withEnv("RUSTFS_ACCESS_KEY", ACCESS_KEY)
                        .withEnv("RUSTFS_SECRET_KEY", SECRET_KEY)
                        .withExposedPorts(S3_PORT)
                        .waitingFor(
                                Wait.forHttp("/health")
                                        .forPort(S3_PORT)
                                        .withStartupTimeout(Duration.ofSeconds(90)));
        rustfs.start();
        return rustfs;
    }

    private static void ensureBucket(String endpoint) {
        try (S3Client s3 = newS3Client(endpoint)) {
            s3.headBucket(HeadBucketRequest.builder().bucket(BUCKET).build());
        } catch (NoSuchBucketException e) {
            try (S3Client s3 = newS3Client(endpoint)) {
                s3.createBucket(b -> b.bucket(BUCKET));
            }
        }
    }

    private static S3Client newS3Client(String endpoint) {
        return S3Client.builder()
                .endpointOverride(URI.create(endpoint))
                .region(Region.US_EAST_1)
                .credentialsProvider(
                        StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
                .forcePathStyle(true)
                .build();
    }
}
