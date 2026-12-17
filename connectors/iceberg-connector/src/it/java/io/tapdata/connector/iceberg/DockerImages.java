package io.tapdata.connector.iceberg;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.model.PullResponseItem;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.utility.TestcontainersConfiguration;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Locates the Docker images of an IT through a list of registries: the CI runner has a Docker daemon but
 * cannot reach Docker Hub, so every image is pulled through the first registry that serves all of them and
 * is then started from the local cache. All images are pinned by digest, so a mirror can only hand out the
 * same content as Docker Hub.
 *
 * <p>The registries come from the system property {@code iceberg.it.docker.registries} or the environment
 * variable {@code ICEBERG_IT_DOCKER_REGISTRIES} (comma-separated). Without either, Docker Hub is tried first
 * and two public mirrors after it; put a company registry first to avoid the public ones.
 */
final class DockerImages {

    // Docker Hub publishes RustFS under a moving "latest" tag only; the digest pins the image for CI.
    static final String RUSTFS_IMAGE =
            "rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c";
    // The resource reaper Testcontainers starts before any other container.
    static final String RYUK_IMAGE =
            "testcontainers/ryuk@sha256:dd3f023a6ed7015b3f95a49ccd65a2daf0c56e681422c12952b19a810dfa6298";

    private static final String REGISTRIES_PROPERTY = "iceberg.it.docker.registries";
    private static final String REGISTRIES_ENV = "ICEBERG_IT_DOCKER_REGISTRIES";
    private static final String HUB = "docker.io";
    private static final String DEFAULT_REGISTRIES = HUB + ",docker.m.daocloud.io,docker.1ms.run";
    private static final Duration PULL_TIMEOUT = Duration.ofSeconds(90);

    private DockerImages() {}

    static List<String> registries() {
        String configured = System.getProperty(REGISTRIES_PROPERTY);
        if (configured == null || configured.isBlank()) {
            configured = System.getenv(REGISTRIES_ENV);
        }
        if (configured == null || configured.isBlank()) {
            configured = DEFAULT_REGISTRIES;
        }
        return Arrays.stream(configured.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toList());
    }

    /** The Docker client Testcontainers will use, or null when no daemon is reachable. */
    static DockerClient dockerClientOrNull() {
        DockerClient docker = DockerClientFactory.lazyClient();
        try {
            docker.pingCmd().exec();
            return docker;
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Makes every image available locally through the first registry that serves them all, and does the
     * same for the resource reaper Testcontainers starts on its own.
     *
     * @return the registry that served the images, or null when no registry serves all of them
     */
    static String pull(DockerClient docker, List<String> registries, String... images) {
        for (String registry : registries) {
            if (Arrays.stream(images).allMatch(image -> ensure(docker, registry + "/" + image))
                    && ensure(docker, registry + "/" + RYUK_IMAGE)) {
                tagDefaultRyuk(docker, registry, TestcontainersConfiguration.getInstance().getRyukImage());
                return registry;
            }
        }
        return null;
    }

    // Testcontainers resolves the reaper image from an environment variable or a file in the home
    // directory only, so the mirrored copy is given the name it expects instead of reconfiguring it.
    private static void tagDefaultRyuk(DockerClient docker, String registry, String defaultRyuk) {
        if (isPresent(docker, defaultRyuk)) {
            return;
        }
        int tagStart = defaultRyuk.lastIndexOf(':');
        docker.tagImageCmd(
                        registry + "/" + RYUK_IMAGE,
                        defaultRyuk.substring(0, tagStart),
                        defaultRyuk.substring(tagStart + 1))
                .exec();
    }

    private static boolean ensure(DockerClient docker, String reference) {
        if (isPresent(docker, reference)) {
            return true;
        }
        ResultCallback.Adapter<PullResponseItem> callback = null;
        try {
            callback = docker.pullImageCmd(reference).start();
            callback.awaitCompletion(PULL_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            callback.close();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (IOException | RuntimeException e) {
            // The image is not available from this registry.
        }
        return isPresent(docker, reference);
    }

    private static boolean isPresent(DockerClient docker, String reference) {
        try {
            docker.inspectImageCmd(reference).exec();
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }
}