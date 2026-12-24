package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.streamload.exception.DorisRetryableException;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Only a pre-transaction rejection with both byte counts can be split safely. */
final class DorisRequestLimit extends DorisRetryableException {
    private static final Pattern LEGACY = Pattern.compile(
            "exceed the max size \\[(\\d{1,18})] +of json type data +data \\[ (\\d{1,18}) ]");
    private static final Pattern LIMIT = Pattern.compile(
            "body size (\\d{1,18}) exceed BE's conf `streaming_load_(?:json_)?max_mb` (\\d{1,18})\\.");
    private static final Pattern READABLE = Pattern.compile(
            "body size (\\d{1,18}) bytes [^\\n]{1,48} exceeds the limit of (\\d{1,18}) bytes [^\\n]{1,48} "
                    + "set by BE's conf streaming_load_(?:json_)?max_mb\\.");

    final long sent;
    final long limit;

    private DorisRequestLimit(String message, long sent, long limit) {
        super(message);
        this.sent = sent;
        this.limit = limit;
    }

    static void check(String message) throws DorisRequestLimit {
        if (message == null) return;
        Matcher legacy = LEGACY.matcher(message);
        if (legacy.find()) {
            throw new DorisRequestLimit(message, Long.parseLong(legacy.group(2)), Long.parseLong(legacy.group(1)));
        }
        Matcher match = LIMIT.matcher(message);
        if (match.find() || (match = READABLE.matcher(message)).find()) {
            throw new DorisRequestLimit(message, Long.parseLong(match.group(1)), Long.parseLong(match.group(2)));
        }
    }
}
