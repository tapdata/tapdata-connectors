package io.tapdata.oceanbase.cdc;

import io.netty.util.BooleanSupplier;
import io.tapdata.data.ob.ReadLogPayload;
import io.tapdata.entity.logger.Log;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import io.tapdata.oceanbase.runtime.OceanbaseCdcRuntime;

import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Native CDC reader: spawns one obcdc-helper subprocess per task which drives
 * libobcdc directly and streams "4-byte big-endian length + ReadLogPayload"
 * frames on stdout. Replaces the ob-log-decoder gRPC server and loads the
 * packaged obcdc runtime from Tapdata's shared native cache.
 */
public class OceanbaseNativeReader extends OceanbaseReaderV2 {

    private static final String HELPER_NAME = "obcdc-helper";
    private static final int HELPER_LAUNCH_TIMEOUT_SECONDS = 375;
    private static final int HELPER_READY_TIMEOUT_SECONDS = 450;
    private static final int NATIVE_LOG_TAIL_LINES = 80;

    private final Log tapLogger;
    private Process process;
    private boolean reading;
    private File workDir;
    private Thread cleanupRetry;

    public OceanbaseNativeReader(OceanbaseConfig oceanbaseConfig, String connectorId, Log tapLogger) {
        super(oceanbaseConfig, connectorId);
        this.tapLogger = tapLogger;
    }

    @Override
    protected void initSource() {
        // no gRPC stub in native mode
    }

    @Override
    public void start(BooleanSupplier isAlive) throws Throwable {
        final File directory;
        final Process helperProcess;
        synchronized (this) {
            if (reading || process != null || workDir != null) {
                throw new IllegalStateException("Previous obcdc-helper session has not finished: " + workDir);
            }
            if (!isAlive.get()) {
                return;
            }
            directory = Files.createTempDirectory("obcdc-" + connectorId).toFile();
            workDir = directory;
            try {
                File helper = extractHelper(directory);
                helperProcess = new ProcessBuilder(helper.getAbsolutePath()).directory(directory).start();
                process = helperProcess;
                reading = true;
            } catch (Throwable failure) {
                stop();
                throw failure;
            }
        }
        Thread cancellation = watchCancellation(isAlive, helperProcess);
        try {
            readHelper(isAlive, directory, helperProcess);
        } finally {
            cancellation.interrupt();
            synchronized (this) {
                try {
                    if (workDir == directory) {
                        stop();
                    }
                } finally {
                    reading = false;
                }
            }
        }
    }

    private void readHelper(BooleanSupplier isAlive, File directory, Process helperProcess) throws Throwable {
        tapLogger.info("obcdc-helper started, pid dir: {}", directory.getAbsolutePath());
        CountDownLatch ready = new CountDownLatch(1);

        Thread stderrPump = new Thread(() -> {
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(helperProcess.getErrorStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    tapLogger.info("[obcdc-helper] {}", line);
                    if (line.contains("launch ok")) {
                        ready.countDown();
                    }
                }
            } catch (IOException ignore) {
                // The helper closes stderr during shutdown; readiness and exit checks report startup failures.
            }
        });
        stderrPump.setName("OceanBaseNativeReader-StderrPump");
        stderrPump.setDaemon(true);
        stderrPump.start();

        // configuration goes through stdin so credentials never appear on argv
        try (Writer writer = new OutputStreamWriter(helperProcess.getOutputStream(), StandardCharsets.UTF_8)) {
            writeConf(writer, "_task_id", connectorId);
            writeConf(writer, "_start_timestamp", String.valueOf(offsetState));
            writeConf(writer, "_conf_template", new File(directory, "obcdc/etc/libobcdc.conf").getAbsolutePath());
            writeConf(writer, "_launch_timeout_sec", String.valueOf(HELPER_LAUNCH_TIMEOUT_SECONDS));
            writeConf(writer, "cluster_user", oceanbaseConfig.getCdcUser());
            writeConf(writer, "cluster_password", oceanbaseConfig.getCdcPassword());
            writeConf(writer, "rootserver_list", oceanbaseConfig.getRootServerList());
            writeLogConfig(writer, oceanbaseConfig.getCdcDebugLog());
            writeConf(writer, "memory_limit", oceanbaseConfig.getCdcMemoryLimit());
            writeConf(writer, "tb_white_list", tableList.stream()
                    .map(table -> oceanbaseConfig.getTenant() + "." + oceanbaseConfig.getDatabase() + "." + table)
                    .collect(Collectors.joining("|")));
        } catch (IOException e) {
            if (!isAlive.get()) {
                return;
            }
            throw helperEarlyExit(helperProcess, e);
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(HELPER_READY_TIMEOUT_SECONDS);
        while (!ready.await(100, TimeUnit.MILLISECONDS)) {
            if (!isAlive.get()) {
                return;
            }
            if (!helperProcess.isAlive()) {
                throw helperEarlyExit(helperProcess, null);
            }
            if (System.nanoTime() >= deadline) {
                dumpNativeLogTail(directory);
                throw new IllegalStateException("obcdc-helper did not become ready within "
                        + HELPER_READY_TIMEOUT_SECONDS + " seconds; see preceding [obcdc-helper] and [libobcdc] log lines");
            }
        }
        if (!isAlive.get()) {
            return;
        }
        DataInputStream dataIn = new DataInputStream(helperProcess.getInputStream());
        run(new FrameIterator(dataIn, isAlive), isAlive);
        checkUnexpectedExit(isAlive, helperProcess);
    }

    /** Build a descriptive error for a helper that exited before reading its config. */
    private Throwable helperEarlyExit(Process helperProcess, IOException cause) {
        Integer exitCode = null;
        try {
            if (helperProcess.waitFor(3, TimeUnit.SECONDS)) {
                exitCode = helperProcess.exitValue();
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
        return new IllegalStateException("obcdc-helper exited immediately"
                + (exitCode == null ? "" : " (exit code " + exitCode + ")")
                + " before accepting configuration; see preceding [obcdc-helper] log lines."
                + " The packaged OceanBase CDC runtime may be missing, corrupted, or unsupported on this host", cause);
    }

    private void dumpNativeLogTail(File directory) {
        File nativeLog = new File(directory, "log/libobcdc.log");
        if (!nativeLog.isFile()) {
            tapLogger.warn("[libobcdc] native log not found: {}", nativeLog.getAbsolutePath());
            return;
        }
        Deque<String> tail = new ArrayDeque<>(NATIVE_LOG_TAIL_LINES);
        try (BufferedReader reader = Files.newBufferedReader(nativeLog.toPath(), StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (tail.size() == NATIVE_LOG_TAIL_LINES) {
                    tail.removeFirst();
                }
                tail.addLast(line);
            }
            tapLogger.warn("[libobcdc] last {} lines from {}", tail.size(), nativeLog.getAbsolutePath());
            for (String logLine : tail) {
                tapLogger.warn("[libobcdc] {}", logLine);
            }
        } catch (IOException e) {
            tapLogger.warn("[libobcdc] failed to read {}: {}", nativeLog.getAbsolutePath(), e.getMessage());
        }
    }

    /** Raise an error when the helper closed its stdout while the task is still running. */
    private void checkUnexpectedExit(BooleanSupplier isAlive, Process p) throws Throwable {
        if (!isAlive.get()) {
            return; // task is stopping, helper exit is expected
        }
        Integer exitCode = null;
        if (p.waitFor(3, TimeUnit.SECONDS)) {
            exitCode = p.exitValue();
        }
        throw new IllegalStateException("obcdc-helper exited unexpectedly"
                + (exitCode == null ? "" : " (exit code " + exitCode + ")")
                + " while the task is still running; see preceding [obcdc-helper] log lines for the obcdc error");
    }

    @Override
    public synchronized void stop() {
        // Terminate the helper before closing pipes: closing a pipe can wait on a blocked reader.
        // Keep the identity check and cleanup under the same lock to protect subsequent sessions.
        try {
            stopHelper();
        } catch (RuntimeException failure) {
            retryCleanup();
            throw failure;
        }
        if (process != null) {
            return;
        }
        if (workDir != null) {
            try {
                deleteDirectory(workDir);
                workDir = null;
            } catch (IOException | RuntimeException e) {
                tapLogger.warn("Failed to remove obcdc helper directory {}; cleanup will retry: {}", workDir, e.getMessage());
                retryCleanup();
            }
        }
        if (workDir == null && cleanupRetry != null) {
            cleanupRetry.interrupt();
            cleanupRetry = null;
        }
    }

    private void stopHelper() {
        if (process != null) {
            process.destroy();
            try {
                if (!process.waitFor(30, TimeUnit.SECONDS)) {
                    tapLogger.warn("obcdc-helper did not exit within 30s, killing");
                    process.destroyForcibly();
                    process.waitFor(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                try {
                    process.destroyForcibly();
                    process.waitFor(5, TimeUnit.SECONDS);
                } catch (InterruptedException interruptedAgain) {
                    // Check liveness below before touching the directory.
                } finally {
                    Thread.currentThread().interrupt();
                }
            }
            if (process.isAlive()) {
                tapLogger.warn("obcdc-helper is still alive; retaining and retrying cleanup of {}", workDir);
                retryCleanup();
                return;
            }
            process = null;
        }
    }

    void deleteDirectory(File directory) throws IOException {
        // Do not follow the obcdc symlink: other readers own the shared runtime too.
        try (Stream<Path> paths = Files.walk(directory.toPath())) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
                Files.deleteIfExists(path);
            }
        } catch (java.nio.file.NoSuchFileException missing) {
            if (Files.exists(directory.toPath())) {
                throw missing;
            }
        }
    }

    /** Stop a silent helper even when the engine only changes its liveness flag. */
    private Thread watchCancellation(BooleanSupplier isAlive, Process helperProcess) {
        Thread watcher = new Thread(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        if (!isAlive.get()) {
                            synchronized (this) {
                                if (process == helperProcess) {
                                    stop();
                                }
                            }
                            return;
                        }
                    } catch (Exception failure) {
                        tapLogger.warn("Failed to observe obcdc-helper cancellation; will retry: {}", failure.getMessage());
                    }
                    Thread.sleep(100);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }, "OceanBaseNativeReader-Cancellation");
        watcher.setDaemon(true);
        watcher.start();
        return watcher;
    }

    /** Keep ownership after the connector drops its reader, until cleanup really completes. */
    private synchronized void retryCleanup() {
        if (cleanupRetry != null) {
            return;
        }
        Thread retry = new Thread(() -> {
            try {
                while (true) {
                    Thread.sleep(1000);
                    synchronized (this) {
                        if (cleanupRetry != Thread.currentThread()) {
                            return;
                        }
                        try {
                            stop();
                        } catch (RuntimeException failure) {
                            tapLogger.warn("Failed to clean up obcdc-helper; will retry: {}", failure.getMessage());
                        }
                    }
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                synchronized (this) {
                    if (cleanupRetry == Thread.currentThread()) {
                        cleanupRetry = null;
                    }
                }
            }
        }, "OceanBaseNativeReader-Cleanup");
        cleanupRetry = retry;
        retry.setDaemon(true);
        retry.start();
    }

    // Override the runtime template in the task file used for both init and reload.
    static void writeLogConfig(Writer writer, Boolean debug) throws IOException {
        writeConf(writer, "init_log_level", "ALL.*:INFO;PALF.*:WARN;SHARE.SCHEMA:INFO");
        writeConf(writer, "log_level", Boolean.TRUE.equals(debug)
                ? "ALL.*:WARN;STORAGE.TRANS:DEBUG;TLOG.*:INFO;TLOG.FETCHER:DEBUG"
                : "ALL.*:WARN;TLOG.*:INFO;TLOG.FETCHER:INFO;STORAGE.TRANS:WARN");
        writeConf(writer, "max_log_file_count", "10");
    }

    private static void writeConf(Writer writer, String key, String value) throws IOException {
        writer.write(key + "=" + (value == null ? "" : value) + "\n");
    }

    File extractHelper(File directory) throws IOException {
        File runtimeHome = OceanbaseCdcRuntime.prepare(OceanbaseNativeReader.class);
        Files.createSymbolicLink(new File(directory, "obcdc").toPath(), runtimeHome.toPath());
        String helperResource = OceanbaseCdcRuntime.resourcePath(HELPER_NAME);
        ClassLoader classLoader = OceanbaseNativeReader.class.getClassLoader();
        if (classLoader == null) {
            classLoader = ClassLoader.getSystemClassLoader();
        }
        InputStream in = classLoader.getResourceAsStream(helperResource.substring(1));
        if (in == null) {
            in = OceanbaseNativeReader.class.getResourceAsStream(helperResource);
        }
        if (in == null) {
            throw new IOException(helperResource + " not found in connector package");
        }
        File helper = new File(directory, HELPER_NAME);
        try (OutputStream out = new FileOutputStream(helper)) {
            byte[] buffer = new byte[8192];
            int n;
            while ((n = in.read(buffer)) != -1) {
                out.write(buffer, 0, n);
            }
        } finally {
            in.close();
        }
        if (!helper.setExecutable(true, true)) {
            throw new IOException("cannot make " + helper.getAbsolutePath() + " executable");
        }
        return helper;
    }

    /**
     * Blocking iterator over length-prefixed ReadLogPayload frames; ends when
     * the helper closes its stdout (process exit).
     */
    private static class FrameIterator implements Iterator<ReadLogPayload> {
        private final DataInputStream in;
        private final BooleanSupplier isAlive;
        private ReadLogPayload next;
        private boolean eof;

        FrameIterator(DataInputStream in) {
            this(in, () -> true);
        }

        FrameIterator(DataInputStream in, BooleanSupplier isAlive) {
            this.in = in;
            this.isAlive = isAlive;
        }

        @Override
        public boolean hasNext() {
            if (next != null) {
                return true;
            }
            if (eof) {
                return false;
            }
            try {
                int len = in.readInt();
                if (len < 0 || len > 256 * 1024 * 1024) {
                    throw new IOException("invalid frame length " + len + ", stream corrupted");
                }
                byte[] body = new byte[len];
                in.readFully(body);
                next = ReadLogPayload.parseFrom(body);
                return true;
            } catch (EOFException e) {
                eof = true;
                return false;
            } catch (IOException e) {
                eof = true;
                try {
                    if (!isAlive.get()) {
                        return false; // Process.destroy may close the pipe instead of delivering EOF.
                    }
                } catch (Exception failure) {
                    e.addSuppressed(failure);
                }
                throw new RuntimeException("failed to read frame from obcdc-helper", e);
            }
        }

        @Override
        public ReadLogPayload next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            ReadLogPayload payload = next;
            next = null;
            return payload;
        }
    }
}
