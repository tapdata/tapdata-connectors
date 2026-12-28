package io.tapdata.oceanbase.cdc;

import io.netty.util.BooleanSupplier;
import io.tapdata.data.ob.ReadLogPayload;
import io.tapdata.entity.logger.Log;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Iterator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class OceanbaseNativeReaderLifecycleIT {
    @TempDir Path runtime;

    private class Reader extends OceanbaseNativeReader {
        final CountDownLatch reading = new CountDownLatch(1);
        final CountDownLatch releaseConsumer = new CountDownLatch(1);
        final java.util.concurrent.atomic.AtomicBoolean alive = new java.util.concurrent.atomic.AtomicBoolean(true);
        volatile Path directory;
        boolean failExtraction;
        boolean missingExecutable;

        Reader() {
            super(new OceanbaseConfig(), "lifecycle", mock(Log.class));
            tableList = Collections.emptyList();
        }

        @Override
        File extractHelper(File dir) throws IOException {
            directory = dir.toPath();
            Files.createSymbolicLink(directory.resolve("obcdc"), runtime);
            Files.createDirectories(directory.resolve("log"));
            Files.createFile(directory.resolve("log/helper.log"));
            if (failExtraction) {
                throw new IOException("incomplete extraction");
            }
            Path script = directory.resolve("helper");
            if (missingExecutable) {
                return script.toFile();
            }
            Files.write(script, ("#!/bin/sh\ncat >/dev/null\necho $$ > helper.pid\necho 'launch ok' >&2\nexec sleep 60\n")
                    .getBytes(StandardCharsets.UTF_8));
            assertTrue(script.toFile().setExecutable(true));
            return script.toFile();
        }

        @Override
        protected void run(Iterator<ReadLogPayload> payloads, BooleanSupplier isAlive) throws InterruptedException {
            reading.countDown();
            assertTrue(releaseConsumer.await(30, TimeUnit.SECONDS));
        }

        Future<?> launch(ExecutorService executor) {
            return executor.submit(() -> {
                try {
                    start(alive::get);
                } catch (Throwable error) {
                    throw new AssertionError(error);
                }
            });
        }
    }

    @Test
    void failedStartupRemovesPartialExtractionAndPreservesSharedRuntime() throws IOException {
        Path sharedFile = Files.createFile(runtime.resolve("runtime-library"));
        Reader reader = new Reader();
        reader.failExtraction = true;
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThrows(IOException.class, () -> reader.start(() -> true));
            assertFalse(Files.exists(reader.directory));
            reader.stop();
            assertTrue(Files.exists(sharedFile));
        }
    }

    @Test
    void launchFailureReclaimsDirectoryBeforeReturning() throws IOException {
        Path sharedFile = Files.createFile(runtime.resolve("runtime-library"));
        Reader reader = new Reader();
        reader.missingExecutable = true;
        assertThrows(IOException.class, () -> reader.start(() -> true));
        assertFalse(Files.exists(reader.directory));
        assertTrue(Files.exists(sharedFile));
    }

    @Test
    void resettingOneReaderOnlyReclaimsItsOwnDirectory() throws Exception {
        Path sharedFile = Files.createFile(runtime.resolve("runtime-library"));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        Reader other = new Reader();
        try {
            Future<?> active = other.launch(executor);
            assertTrue(other.reading.await(10, TimeUnit.SECONDS));
            for (int reset = 0; reset < 2; reset++) {
                Reader reader = new Reader();
                try {
                    Future<?> stopped = reader.launch(executor);
                    assertTrue(reader.reading.await(10, TimeUnit.SECONDS));
                    String pid = Files.readAllLines(reader.directory.resolve("helper.pid")).get(0);
                    assertEquals(0, new ProcessBuilder("kill", "-0", pid).start().waitFor());
                    reader.alive.set(false);
                    reader.stop();
                    assertNotEquals(0, new ProcessBuilder("kill", "-0", pid).start().waitFor());
                    reader.releaseConsumer.countDown();
                    stopped.get(10, TimeUnit.SECONDS);
                    reader.stop();
                    assertFalse(Files.exists(reader.directory));
                    assertTrue(Files.exists(other.directory.resolve("log/helper.log")));
                    assertTrue(Files.exists(sharedFile));
                    assertFalse(active.isDone());
                } finally {
                    reader.releaseConsumer.countDown();
                    reader.stop();
                }
            }
            other.alive.set(false);
            other.stop();
            other.releaseConsumer.countDown();
            active.get(10, TimeUnit.SECONDS);
            assertFalse(Files.exists(other.directory));
        } finally {
            other.releaseConsumer.countDown();
            other.stop();
            executor.shutdownNow();
        }
    }
}
