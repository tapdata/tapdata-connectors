package io.tapdata.connector.iceberg.commit;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.entity.utils.cache.KVMap;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Persists stable commitUser, per-table nextSeq, per-table pending commit file manifests, and
 * per-lane V1 committed offsets in Tapdata's {@link KVMap} stateMap.
 *
 * <p>Validates state schema version ({@value #STATE_VERSION}), commitUser immutability,
 * non-decreasing commit sequence numbers, and read-after-write integrity. Any violation throws
 * {@link IcebergErrorCode#ICEBERG_STATE_CORRUPTED}.
 */
public class CommitStateStore {

    public static final int STATE_VERSION = 1;
    public static final String KEY_COMMIT_USER = "iceberg.commit-user";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final KVMap<Object> stateMap;
    private String boundCommitUser;

    public CommitStateStore(KVMap<Object> stateMap) {
        this.stateMap = Objects.requireNonNull(stateMap, "stateMap");
    }

    public synchronized String commitUser() {
        Object existing = stateMap.get(KEY_COMMIT_USER);
        if (existing == null) {
            if (boundCommitUser != null) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                        "Commit user disappeared from stateMap; expected " + boundCommitUser);
            }
            String generated = "tapdata-iceberg-" + UUID.randomUUID();
            String payload = encodeCommitUser(generated);
            Object prior = stateMap.putIfAbsent(KEY_COMMIT_USER, payload);
            Object effective = prior != null ? prior : stateMap.get(KEY_COMMIT_USER);
            String resolved = decodeCommitUser(effective);
            if (prior == null && !generated.equals(resolved)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                        "Read-after-write mismatch for commitUser: expected "
                                + generated
                                + ", got "
                                + resolved);
            }
            boundCommitUser = resolved;
            return boundCommitUser;
        }

        String resolved = decodeCommitUser(existing);
        if (boundCommitUser != null && !boundCommitUser.equals(resolved)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Commit user changed unexpectedly: expected "
                            + boundCommitUser
                            + ", found "
                            + resolved);
        }
        boundCommitUser = resolved;
        return boundCommitUser;
    }

    public synchronized long nextSeq(TableIdentifier table) {
        ensureCommitUserUnchanged();
        Object raw = stateMap.get(seqKey(table));
        if (raw == null) {
            return 1L;
        }
        return decodeNextSeq(raw);
    }

    public synchronized void markCommitted(TableIdentifier table, long committedSeq) {
        if (committedSeq < 1L) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "committedSeq must be >= 1, got: " + committedSeq);
        }
        ensureCommitUserUnchanged();
        long currentNext = nextSeq(table);
        long newNext = committedSeq + 1L;
        if (newNext < currentNext) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Commit sequence regression for table "
                            + table
                            + ": current nextSeq="
                            + currentNext
                            + ", attempted newNext="
                            + newNext);
        }
        writeAndVerifySeq(table, newNext);
    }

    public synchronized void syncNextSeq(TableIdentifier table, long startingSeq) {
        if (startingSeq < 1L) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "startingSeq must be >= 1, got: " + startingSeq);
        }
        ensureCommitUserUnchanged();
        long currentNext = nextSeq(table);
        if (startingSeq < currentNext) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Cannot move nextSeq backwards for table "
                            + table
                            + ": current="
                            + currentNext
                            + ", startingSeq="
                            + startingSeq);
        }
        if (startingSeq > currentNext || stateMap.get(seqKey(table)) == null) {
            writeAndVerifySeq(table, startingSeq);
        }
    }

    public synchronized PendingCommitFiles pendingFiles(TableIdentifier table) {
        ensureCommitUserUnchanged();
        Object raw = stateMap.get(pendingKey(table));
        if (raw == null) {
            return null;
        }
        return decodePending(raw);
    }

    public synchronized void savePending(TableIdentifier table, long seq, List<String> filePaths) {
        if (seq < 1L) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Pending commit seq must be >= 1, got: " + seq);
        }
        ensureCommitUserUnchanged();
        String key = pendingKey(table);
        String payload = encodePending(seq, filePaths);
        stateMap.put(key, payload);
        PendingCommitFiles readBack = decodePending(stateMap.get(key));
        List<String> expected = filePaths == null ? List.of() : filePaths;
        if (readBack.getSeq() != seq || !readBack.getFiles().equals(expected)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Read-after-write mismatch for pending commit files of table " + table);
        }
    }

    public synchronized void clearPending(TableIdentifier table) {
        ensureCommitUserUnchanged();
        stateMap.remove(pendingKey(table));
    }

    public synchronized Object committedOffset(String sourceLane) {
        ensureCommitUserUnchanged();
        Object raw = stateMap.get(laneOffsetKey(sourceLane));
        if (raw == null) {
            return null;
        }
        return decodeLaneOffset(raw);
    }

    public synchronized void markOffsetCommitted(String sourceLane, Object offset) {
        if (sourceLane == null || sourceLane.trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED, "sourceLane cannot be blank");
        }
        ensureCommitUserUnchanged();
        String key = laneOffsetKey(sourceLane);
        String payload = encodeLaneOffset(offset);
        stateMap.put(key, payload);
        Object readBack = decodeLaneOffset(stateMap.get(key));
        if (!Objects.equals(readBack, offset == null ? null : offset.toString())) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Read-after-write mismatch for committed offset of lane " + sourceLane);
        }
    }

    public synchronized void clearTableState(TableIdentifier table) {
        ensureCommitUserUnchanged();
        stateMap.remove(seqKey(table));
        stateMap.remove(pendingKey(table));
    }

    private void ensureCommitUserUnchanged() {
        if (boundCommitUser == null) {
            commitUser();
            return;
        }
        Object current = stateMap.get(KEY_COMMIT_USER);
        if (current == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Commit user missing from stateMap; expected " + boundCommitUser);
        }
        String resolved = decodeCommitUser(current);
        if (!boundCommitUser.equals(resolved)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Commit user mutated in stateMap: expected "
                            + boundCommitUser
                            + ", found "
                            + resolved);
        }
    }

    private void writeAndVerifySeq(TableIdentifier table, long nextSeq) {
        String key = seqKey(table);
        String payload = encodeNextSeq(nextSeq);
        stateMap.put(key, payload);
        long readBack = decodeNextSeq(stateMap.get(key));
        if (readBack != nextSeq) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Read-after-write mismatch for table "
                            + table
                            + ": expected nextSeq="
                            + nextSeq
                            + ", got="
                            + readBack);
        }
    }

    public static String seqKey(TableIdentifier table) {
        return tablePrefix(table) + ".seq";
    }

    public static String pendingKey(TableIdentifier table) {
        return tablePrefix(table) + ".pending";
    }

    // TableIdentifier.toString() drops component boundaries. Keep unambiguous legacy keys.
    // https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/api/src/main/java/org/apache/iceberg/catalog/TableIdentifier.java#L84-L108
    private static String tablePrefix(TableIdentifier table) {
        String[] levels = table.namespace().levels();
        if (levels.length == 1 && !levels[0].isEmpty()
                && !levels[0].contains(".") && !table.name().contains(".")) {
            return "iceberg.table." + levels[0] + "." + table.name();
        }
        StringBuilder key = new StringBuilder("iceberg.table-v2.");
        for (String level : levels) {
            key.append(level.length()).append(':').append(level);
        }
        return key.append(table.name().length()).append(':').append(table.name()).toString();
    }

    public static String laneOffsetKey(String sourceLane) {
        return "iceberg.lane." + sourceLane + ".offset";
    }

    private static String encodeCommitUser(String commitUser) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("version", STATE_VERSION);
        m.put("commitUser", commitUser);
        return toJson(m);
    }

    private static String decodeCommitUser(Object raw) {
        Map<String, Object> m = parseStateObject(raw, KEY_COMMIT_USER);
        Object val = m.get("commitUser");
        if (!(val instanceof String) || ((String) val).trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Invalid commitUser field in stateMap: " + raw);
        }
        return (String) val;
    }

    private static String encodeNextSeq(long nextSeq) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("version", STATE_VERSION);
        m.put("nextSeq", nextSeq);
        return toJson(m);
    }

    private static long decodeNextSeq(Object raw) {
        Map<String, Object> m = parseStateObject(raw, "nextSeq");
        Object val = m.get("nextSeq");
        if (!(val instanceof Number)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Invalid nextSeq field in stateMap: " + raw);
        }
        long seq = ((Number) val).longValue();
        if (seq < 1L) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Invalid nextSeq value (<1) in stateMap: " + seq);
        }
        return seq;
    }

    private static String encodePending(long seq, List<String> files) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("version", STATE_VERSION);
        m.put("seq", seq);
        m.put("files", files == null ? List.of() : new ArrayList<>(files));
        return toJson(m);
    }

    private static PendingCommitFiles decodePending(Object raw) {
        Map<String, Object> m = parseStateObject(raw, "pending");
        Object seqObj = m.get("seq");
        if (!(seqObj instanceof Number)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Invalid pending.seq in stateMap: " + raw);
        }
        long seq = ((Number) seqObj).longValue();
        Object filesObj = m.get("files");
        if (!(filesObj instanceof List)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Invalid pending.files in stateMap: " + raw);
        }
        List<String> files = new ArrayList<>();
        for (Object item : (List<?>) filesObj) {
            if (!(item instanceof String)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                        "Non-string file entry in pending.files: " + item);
            }
            files.add((String) item);
        }
        return new PendingCommitFiles(seq, files);
    }

    private static String encodeLaneOffset(Object offset) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("version", STATE_VERSION);
        m.put("offset", offset == null ? null : offset.toString());
        return toJson(m);
    }

    private static String decodeLaneOffset(Object raw) {
        Map<String, Object> m = parseStateObject(raw, "offset");
        Object val = m.get("offset");
        return val == null ? null : val.toString();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseStateObject(Object raw, String label) {
        if (raw == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED, "Missing state payload for " + label);
        }
        Map<String, Object> parsed;
        if (raw instanceof Map) {
            parsed = (Map<String, Object>) raw;
        } else if (raw instanceof String) {
            try {
                parsed = JSON.readValue((String) raw, MAP_TYPE);
            } catch (Exception e) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                        "Corrupted JSON state for " + label,
                        e);
            }
        } else {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Unexpected state payload type for " + label + ": " + raw.getClass().getName());
        }
        Object ver = parsed.get("version");
        if (!(ver instanceof Number) || ((Number) ver).intValue() != STATE_VERSION) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED,
                    "Unsupported state version for " + label + ": " + ver);
        }
        return parsed;
    }

    private static String toJson(Map<String, Object> map) {
        try {
            return JSON.writeValueAsString(map);
        } catch (Exception e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_STATE_CORRUPTED, "Failed to serialize state JSON", e);
        }
    }
}
