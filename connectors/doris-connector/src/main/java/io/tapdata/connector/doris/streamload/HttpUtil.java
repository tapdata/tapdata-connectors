package io.tapdata.connector.doris.streamload;

import org.apache.http.*;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.conn.ssl.TrustAllStrategy;
import org.apache.http.impl.client.*;
import org.apache.http.protocol.HttpContext;
import org.apache.http.protocol.HttpRequestExecutor;
import org.apache.http.ssl.SSLContexts;
import org.apache.http.client.utils.URIBuilder;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;

public class HttpUtil {
    public static final int CONNECT_TIMEOUT = 5000;
    public static final int READ_TIMEOUT = 300000;
    public static final int EXPECT_CONTINUE_TIMEOUT = 30000;
    public static final int MAX_REDIRECTS = 5;
    public static final String TAG = HttpUtil.class.getSimpleName();

    private static HttpClientBuilder builder() {
        return HttpClients.custom()
                // Buffered writers share this client across all engine threads.
                .setMaxConnPerRoute(20)
                .disableAutomaticRetries()
                .setRequestExecutor(new HttpRequestExecutor(EXPECT_CONTINUE_TIMEOUT) {
                    @Override
                    protected HttpResponse doSendRequest(HttpRequest request, HttpClientConnection connection,
                                                         HttpContext context) throws java.io.IOException, HttpException {
                        // The request interceptor runs before connect; capture the actual peer here.
                        StreamLoadDiagnostics d = StreamLoadDiagnostics.get(context);
                        if (d != null) d.lastPeer = StreamLoadDiagnostics.peer(context);
                        return super.doSendRequest(request, connection, context);
                    }
                })
                .setDefaultRequestConfig(RequestConfig.custom()
                        .setConnectTimeout(CONNECT_TIMEOUT)
                        .setConnectionRequestTimeout(CONNECT_TIMEOUT)
                        .setSocketTimeout(READ_TIMEOUT)
                        .setMaxRedirects(MAX_REDIRECTS).build())
                .addInterceptorLast((HttpRequestInterceptor) (request, context) -> {
                    StreamLoadDiagnostics d = StreamLoadDiagnostics.get(context);
                    if (d != null) d.lastPeer = StreamLoadDiagnostics.peer(context);
                    if (d != null) d.requestStartedMs = d.elapsedMs();
                    if (d != null) d.hops.add("request@" + d.elapsedMs() + "ms target="
                            + StreamLoadDiagnostics.endpoint(String.valueOf(context.getAttribute("http.target_host")))
                            + " method=" + request.getRequestLine().getMethod());
                })
                .addInterceptorLast((HttpResponseInterceptor) (response, context) -> {
                    StreamLoadDiagnostics d = StreamLoadDiagnostics.get(context);
                    Header location = response.getFirstHeader("Location");
                    if (d != null) d.hops.add("response@" + d.elapsedMs() + "ms status="
                            + response.getStatusLine().getStatusCode() + " peer=" + StreamLoadDiagnostics.peer(context)
                            + " location=" + StreamLoadDiagnostics.endpoint(location == null ? null : location.getValue())
                            + " bodyWrites=" + d.bodyWrites + " bytesWritten=" + d.bytesWritten);
                })
                .setRedirectStrategy(new DefaultRedirectStrategy() {
                    @Override
                    public boolean isRedirected(HttpRequest request, HttpResponse response, HttpContext context) throws ProtocolException {
                        if (!"PUT".equalsIgnoreCase(request.getRequestLine().getMethod())) {
                            return super.isRedirected(request, response, context);
                        }
                        int code = response.getStatusLine().getStatusCode();
                        // Stream Load must never silently turn PUT into GET on a proxy's 301/302/303.
                        return code == 307 || code == 308;
                    }

                    @Override
                    public HttpUriRequest getRedirect(HttpRequest request, HttpResponse response, HttpContext context)
                            throws ProtocolException {
                        if (!"PUT".equalsIgnoreCase(request.getRequestLine().getMethod())) {
                            return super.getRedirect(request, response, context);
                        }
                        URI target = getLocationURI(request, response, context);
                        if (target.getHost() == null || target.getFragment() != null
                                || !("http".equalsIgnoreCase(target.getScheme()) || "https".equalsIgnoreCase(target.getScheme()))) {
                            throw new ProtocolException("Invalid Stream Load redirect target");
                        }
                        HttpHost source = (HttpHost) context.getAttribute("http.target_host");
                        if (source != null && "https".equalsIgnoreCase(source.getSchemeName())
                                && !"https".equalsIgnoreCase(target.getScheme())) {
                            throw new ProtocolException("Refusing HTTPS to HTTP Stream Load redirect");
                        }
                        URI destination = withoutEchoedCredentials(request, target);
                        return org.apache.http.client.methods.RequestBuilder.copy(request).setUri(destination).build();
                    }
                });
    }

    // Some Doris FEs echo Basic credentials in Location. Never let the URI
    // supply new credentials or propagate user-info to the BE request.
    private static URI withoutEchoedCredentials(HttpRequest request, URI target) throws ProtocolException {
        if (target.getRawUserInfo() == null) return target;
        Header auth = request.getFirstHeader(HttpHeaders.AUTHORIZATION);
        String expected = "Basic " + Base64.getEncoder().encodeToString(
                target.getUserInfo().getBytes(StandardCharsets.UTF_8));
        if (auth == null || auth.getValue() == null || !MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.US_ASCII), auth.getValue().getBytes(StandardCharsets.US_ASCII))) {
            throw new ProtocolException("Unexpected Stream Load redirect credentials");
        }
        try {
            return new URIBuilder(target).setUserInfo((String) null).build();
        } catch (URISyntaxException ignored) {
            throw new ProtocolException("Invalid Stream Load redirect target");
        }
    }

    public CloseableHttpClient getHttpClient() {
        return builder().build();
    }

    public static CloseableHttpClient generationHttpClient() {
        return withTls(builder()).build();
    }

    static CloseableHttpClient uploadClient(boolean https, int parallelism) {
        HttpClientBuilder client = builder().setMaxConnPerRoute(parallelism).setMaxConnTotal(2 * parallelism);
        return (https ? withTls(client) : client).build();
    }

    private static HttpClientBuilder withTls(HttpClientBuilder client) {
        try {
            // Preserve the existing TLS policy; both factory paths share redirect handling and timeouts.
            return client.setSSLContext(SSLContexts.custom().loadTrustMaterial(TrustAllStrategy.INSTANCE).build())
                    .setSSLHostnameVerifier(NoopHostnameVerifier.INSTANCE);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
