package io.tapdata.connector.paimon.metrics;

import org.apache.paimon.table.BucketMode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

public final class PaimonMetricDescriptor {
    private static final Pattern NAME = Pattern.compile("paimon_connector_[a-z][a-z0-9_]*");
    private final String name;
    private final PaimonMetricType type;
    private final String groupName;
    private final Map<String, String> labels;
    private final String help;

    public PaimonMetricDescriptor(
            String name,
            PaimonMetricType type,
            String group,
            Map<String, String> labels,
            String help) {
        if (!NAME.matcher(name).matches()
                || (type == PaimonMetricType.COUNTER && !name.endsWith("_total"))
                || (type == PaimonMetricType.HISTOGRAM && !name.endsWith("_seconds"))
                || !isGroup(group)
                || help.trim().isEmpty()
                || help.length() > 200
                || !labels.containsKey("warehouse")) {
            throw new IllegalArgumentException("Invalid metric descriptor");
        }
        labels.forEach(PaimonMetricDescriptor::checkLabel);
        this.name = name;
        this.type = Objects.requireNonNull(type);
        groupName = group;
        this.labels = Collections.unmodifiableMap(new LinkedHashMap<>(labels));
        this.help = help;
    }

    static boolean isGroup(String group) {
        if (group == null) return false;
        switch (group) {
            case "compaction":
            case "writerBuffer":
            case "commit":
            case "scan":
            case "connectorWrite":
            case "connectorService":
                return true;
            default:
                return false;
        }
    }

    private static void checkLabel(String key, String value) {
        if (value == null || value.trim().isEmpty())
            throw new IllegalArgumentException("Empty label");
        switch (key) {
            case "warehouse":
                if (MetricScopeId.isHex12(value)) return;
                break;
            case "table":
                return;
            case "bucket_mode":
                BucketMode.valueOf(value);
                return;
            case "operation":
                if ("insert".equals(value) || "update".equals(value) || "delete".equals(value)) {
                    return;
                }
                break;
            case "trigger":
                CommitTrigger.valueOf(value);
                return;
            case "result":
                if ("success".equals(value)
                        || "failed".equals(value)
                        || "publish_failed".equals(value)) {
                    return;
                }
                break;
            case "alert_code":
                AlertCode.valueOf(value);
                return;
            case "severity":
                AlertSeverity.valueOf(value);
                return;
            default:
                break;
        }
        throw new IllegalArgumentException("Unsupported metric label");
    }

    public String name() {
        return name;
    }

    public PaimonMetricType type() {
        return type;
    }

    public String groupName() {
        return groupName;
    }

    public Map<String, String> labels() {
        return labels;
    }

    public String help() {
        return help;
    }
}
