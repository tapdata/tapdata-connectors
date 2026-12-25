package io.tapdata.connector.paimon.metrics;

import io.tapdata.connector.paimon.config.PaimonConfig;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;
import java.util.regex.Pattern;

/** Resolve only routing options, after the service has applied storage overrides. */
public final class WarehouseIdentity {
    private static final Pattern CREDENTIAL =
            Pattern.compile(
                    "(?i)(?:token|access[_-]?token|access[_-]?key(?:id)?|secret[_-]?key|password|"
                            + "signature|sig|awsaccesskeyid|ossaccesskeyid|security-token|x-amz-[^=]*|x-oss-[^=]*)=.*");

    private WarehouseIdentity() {}

    public static String hash(PaimonConfig config, Options options, Configuration hadoop) {
        String warehouse = config.getFullWarehousePath();
        // Paimon accepts unescaped file names, including literal '#', '%' and '?'.
        boolean local = warehouse.regionMatches(true, 0, "file:", 0, 5);
        URI path = new Path(local ? warehouse : withoutCredentials(warehouse)).toUri();
        String scheme = path.getScheme().toLowerCase(Locale.ROOT);
        String authority =
                local && path.getRawAuthority() != null ? path.getRawAuthority() : authority(path);
        String target;
        switch (scheme) {
            case "s3a":
            case "s3n":
                String prefix = "fs.s3a.bucket." + authority + ".";
                String arn = hadoop.getTrimmed(prefix + "accesspoint.arn", "");
                boolean ssl =
                        hadoop.getBoolean(
                                prefix + "connection.ssl.enabled",
                                hadoop.getBoolean("fs.s3a.connection.ssl.enabled", true));
                target =
                        arn.isEmpty()
                                ? endpoint(
                                        hadoop.getTrimmed(
                                                prefix + "endpoint",
                                                hadoop.getTrimmed(
                                                        "fs.s3a.endpoint", config.getS3Endpoint())),
                                        ssl)
                                : arn;
                break;
            case "s3":
                target =
                        endpoint(
                                options.toMap().getOrDefault("s3.endpoint", config.getS3Endpoint()),
                                true);
                break;
            case "oss":
                target =
                        endpoint(
                                options.toMap()
                                        .getOrDefault(
                                                "fs.oss.endpoint",
                                                hadoop.getTrimmed(
                                                        "fs.oss.endpoint",
                                                        config.getOssEndpoint())),
                                true);
                break;
            case "hdfs":
                target = authority;
                break;
            default:
                target = "local";
        }
        String canonical =
                scheme + "|" + target + "|" + scheme + "://" + authority + path.getRawPath();
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256")
                            .digest(canonical.getBytes(StandardCharsets.UTF_8));
            StringBuilder hash = new StringBuilder(12);
            for (int i = 0; i < 6; i++) hash.append(String.format(Locale.ROOT, "%02x", digest[i]));
            return hash.toString();
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    private static String withoutCredentials(String warehouse) {
        int query = warehouse.indexOf('?');
        if (query < 0) return warehouse;
        int end = warehouse.indexOf('#', query);
        if (end < 0) end = warehouse.length();
        StringBuilder result = new StringBuilder(warehouse.substring(0, query));
        for (String part : warehouse.substring(query + 1, end).split("&", -1)) {
            if (!CREDENTIAL.matcher(part).matches()) {
                result.append(result.length() == query ? '?' : '&').append(part);
            }
        }
        return result.append(warehouse.substring(end)).toString();
    }

    private static String authority(URI uri) {
        String raw = uri.getRawAuthority();
        return raw == null ? "" : raw.substring(raw.lastIndexOf('@') + 1).toLowerCase(Locale.ROOT);
    }

    private static String endpoint(String value, boolean ssl) {
        if (value == null || value.trim().isEmpty()) return "";
        String text = value.trim();
        URI uri = URI.create(text.contains("://") ? text : (ssl ? "https://" : "http://") + text);
        return uri.getScheme().toLowerCase(Locale.ROOT)
                + "://"
                + authority(uri)
                + ("/".equals(uri.getRawPath()) ? "" : uri.getRawPath());
    }
}
