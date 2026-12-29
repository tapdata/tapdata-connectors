package io.tapdata.connector.paimon.metrics;

import io.tapdata.connector.paimon.config.PaimonConfig;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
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
        URI path;
        try {
            path = new Path(local ? warehouse : withoutCredentials(warehouse)).toUri();
        } catch (IllegalArgumentException invalid) {
            return sha256Hex12("fallback|" + withoutCredentialsAndUserInfo(warehouse));
        }
        String rawScheme = path.getScheme();
        String scheme = rawScheme == null ? "file" : rawScheme.toLowerCase(Locale.ROOT);
        String authority =
                local && path.getRawAuthority() != null ? path.getRawAuthority() : authority(path);
        String rawPath = path.getRawPath() == null ? "" : path.getRawPath();
        Map<String, String> optionsMap =
                options == null ? Collections.<String, String>emptyMap() : options.toMap();
        Configuration effectiveHadoop = hadoop == null ? new Configuration(false) : hadoop;
        String target;
        switch (scheme) {
            case "s3a":
            case "s3n":
                String prefix = "fs.s3a.bucket." + authority + ".";
                String arn = effectiveHadoop.getTrimmed(prefix + "accesspoint.arn", "");
                boolean ssl =
                        effectiveHadoop.getBoolean(
                                prefix + "connection.ssl.enabled",
                                effectiveHadoop.getBoolean("fs.s3a.connection.ssl.enabled", true));
                target =
                        arn.isEmpty()
                                ? endpoint(
                                        effectiveHadoop.getTrimmed(
                                                prefix + "endpoint",
                                                effectiveHadoop.getTrimmed(
                                                        "fs.s3a.endpoint", config.getS3Endpoint())),
                                        ssl)
                                : arn;
                break;
            case "s3":
                boolean s3Ssl =
                        optionBoolean(
                                optionsMap,
                                effectiveHadoop.getBoolean("fs.s3a.connection.ssl.enabled", true),
                                "s3.ssl-enabled",
                                "s3.ssl.enabled");
                target =
                        endpoint(
                                optionsMap.getOrDefault(
                                        "s3.endpoint",
                                        effectiveHadoop.getTrimmed(
                                                "fs.s3a.endpoint", config.getS3Endpoint())),
                                s3Ssl);
                break;
            case "oss":
                boolean ossSsl =
                        optionBoolean(
                                optionsMap,
                                effectiveHadoop.getBoolean(
                                        "fs.oss.ssl.enabled",
                                        effectiveHadoop.getBoolean(
                                                "fs.oss.connection.ssl.enabled", true)),
                                "fs.oss.ssl.enabled",
                                "fs.oss.connection.ssl.enabled");
                target =
                        endpoint(
                                optionsMap.getOrDefault(
                                        "fs.oss.endpoint",
                                        effectiveHadoop.getTrimmed(
                                                "fs.oss.endpoint", config.getOssEndpoint())),
                                ossSsl);
                break;
            case "hdfs":
                target = authority;
                break;
            default:
                target = "local";
        }
        return sha256Hex12(scheme + "|" + target + "|" + scheme + "://" + authority + rawPath);
    }

    private static String sha256Hex12(String canonical) {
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

    private static boolean optionBoolean(
            Map<String, String> options, boolean fallback, String... keys) {
        for (String key : keys) {
            String value = options.get(key);
            if (value != null) {
                String trimmed = value.trim();
                if ("true".equalsIgnoreCase(trimmed)) return true;
                if ("false".equalsIgnoreCase(trimmed)) return false;
            }
        }
        return fallback;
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

    private static String withoutCredentialsAndUserInfo(String raw) {
        String text = raw.trim();
        int schemeEnd = text.indexOf("://");
        if (schemeEnd >= 0) {
            int authorityStart = schemeEnd + 3;
            int authorityEnd = findAuthorityEnd(text, authorityStart);
            String authority = stripAuthorityUserInfo(text.substring(authorityStart, authorityEnd));
            return text.substring(0, schemeEnd).toLowerCase(Locale.ROOT)
                    + "://"
                    + authority
                    + withoutCredentials(text.substring(authorityEnd));
        }
        return withoutCredentials(text);
    }

    private static String authority(URI uri) {
        String raw = uri.getRawAuthority();
        return raw == null ? "" : stripAuthorityUserInfo(raw);
    }

    private static String endpoint(String value, boolean ssl) {
        if (value == null || value.trim().isEmpty()) return "";
        String text = value.trim();
        String candidate = text.contains("://") ? text : (ssl ? "https://" : "http://") + text;
        try {
            URI uri = URI.create(candidate);
            String scheme = uri.getScheme();
            String auth = authority(uri);
            if (scheme != null && !auth.isEmpty()) {
                return scheme.toLowerCase(Locale.ROOT)
                        + "://"
                        + auth
                        + stripTrailingSlashes(uri.getRawPath());
            }
        } catch (IllegalArgumentException ignored) {
            // Fall through to deterministic sanitized fallback.
        }
        return fallbackEndpoint(text, ssl);
    }

    private static String fallbackEndpoint(String text, boolean ssl) {
        String scheme;
        String rest;
        int schemeEnd = text.indexOf("://");
        if (schemeEnd > 0) {
            scheme = text.substring(0, schemeEnd).toLowerCase(Locale.ROOT);
            rest = text.substring(schemeEnd + 3);
        } else if (schemeEnd == 0) {
            scheme = ssl ? "https" : "http";
            rest = text.substring(3);
        } else {
            scheme = ssl ? "https" : "http";
            rest = text;
        }
        int authorityEnd = findAuthorityEnd(rest, 0);
        String authority = stripAuthorityUserInfo(rest.substring(0, authorityEnd));
        String tail = rest.substring(authorityEnd);
        int suffixStart = tail.length();
        for (int i = 0; i < tail.length(); i++) {
            char c = tail.charAt(i);
            if (c == '?' || c == '#') {
                suffixStart = i;
                break;
            }
        }
        String pathPart = stripTrailingSlashes(tail.substring(0, suffixStart));
        String queryAndFrag = withoutCredentials(tail.substring(suffixStart));
        return scheme + "://" + authority + pathPart + queryAndFrag;
    }

    private static int findAuthorityEnd(String text, int start) {
        for (int i = start, len = text.length(); i < len; i++) {
            char c = text.charAt(i);
            if (c == '/' || c == '?' || c == '#') return i;
        }
        return text.length();
    }

    private static String stripAuthorityUserInfo(String authority) {
        if (authority.indexOf(',') < 0) {
            return authority.substring(authority.lastIndexOf('@') + 1).toLowerCase(Locale.ROOT);
        }
        String[] parts = authority.split(",", -1);
        StringBuilder result = new StringBuilder(authority.length());
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) result.append(',');
            String part = parts[i].trim();
            result.append(part.substring(part.lastIndexOf('@') + 1).toLowerCase(Locale.ROOT));
        }
        return result.toString();
    }

    private static String stripTrailingSlashes(String rawPath) {
        if (rawPath == null || rawPath.isEmpty()) return "";
        int end = rawPath.length();
        while (end > 0 && rawPath.charAt(end - 1) == '/') {
            end--;
        }
        return end == rawPath.length() ? rawPath : rawPath.substring(0, end);
    }
}
