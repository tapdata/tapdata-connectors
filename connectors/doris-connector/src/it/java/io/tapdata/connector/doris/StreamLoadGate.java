package io.tapdata.connector.doris;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * A controllable first hop for Stream Load. Only emits redirects. Every load result and row
 * count must come from the real Doris endpoint, including when the target rejects a batch.
 */
final class StreamLoadGate implements AutoCloseable {
    private final HttpServer server;
    private final ExecutorService workers = Executors.newFixedThreadPool(10);
    private final Map<String, Integer> requests = new ConcurrentHashMap<>();
    private final CountDownLatch arrived = new CountDownLatch(1);
    private final CountDownLatch merged = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);
    private final String target;
    private final String blockedTable;
    private final int blockedRequest;
    private final List<Long> arrivals = new CopyOnWriteArrayList<>();
    private final List<byte[]> bodies = new CopyOnWriteArrayList<>();

    private volatile boolean capture;

    StreamLoadGate captureAttempts() {
        capture = true;
        return this;
    }

    long gapMillis(int index) {
        return TimeUnit.NANOSECONDS.toMillis(arrivals.get(index) - arrivals.get(index - 1));
    }

    byte[] body(int index) {
        return bodies.get(index);
    }

    StreamLoadGate(String endpoint, String blockedTable) throws IOException {
        this(endpoint, blockedTable, 1);
    }

    StreamLoadGate(String endpoint, String blockedTable, int blockedRequest) throws IOException {
        this.blockedRequest = blockedRequest;
        URI uri = URI.create(endpoint.startsWith("http://") ? endpoint : "http://" + endpoint);
        if (uri.getHost() == null || uri.getUserInfo() != null || uri.getPort() <= 0) {
            throw new IllegalArgumentException("dorisHttp must be an HTTP host:port");
        }
        this.target = "http://" + uri.getRawAuthority();
        this.blockedTable = blockedTable;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(workers);
        server.createContext("/api/", this::redirect);
        server.start();
    }

    String address() {
        return "127.0.0.1:" + server.getAddress().getPort();
    }

    int requests(String table) {
        return requests.getOrDefault(table, 0);
    }

    boolean awaitBlocked() throws InterruptedException {
        return arrived.await(capture ? 25 : 10, TimeUnit.SECONDS);
    }

    boolean awaitMerged() throws InterruptedException {
        return merged.await(20, TimeUnit.SECONDS);
    }

    void release() {
        resume.countDown();
    }

    private void redirect(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            String[] path = exchange.getRequestURI().getPath().split("/");
            if (!"PUT".equals(exchange.getRequestMethod()) || path.length != 5 || !"_stream_load".equals(path[4])) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            if (blockedRequest == 0 && path[3].equals(blockedTable)) {
                if (new ObjectMapper().readTree(in).size() > 1) merged.countDown();
            } else if (capture && path[3].equals(blockedTable)) {
                // Only the version-limit probes capture their tiny, synthetic request bodies.
                arrivals.add(System.nanoTime());
                bodies.add(org.apache.commons.io.IOUtils.toByteArray(in));
            } else {
                byte[] buf = new byte[8192];
                while (in.read(buf) != -1) { /* The connector must replay the PUT to Doris. */ }
            }
            int index = requests.merge(path[3], 1, Integer::sum);
            if (path[3].equals(blockedTable) && (blockedRequest == 0 || index == blockedRequest)) {
                arrived.countDown();
                if (!resume.await(45, TimeUnit.SECONDS)) {
                    exchange.sendResponseHeaders(504, -1);
                    return;
                }
            }
            exchange.getResponseHeaders().set("Location", target + exchange.getRequestURI().toASCIIString());
            exchange.sendResponseHeaders(307, -1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            exchange.close();
        }
    }

    @Override
    public void close() {
        server.stop(0);
        workers.shutdownNow();
    }
}
