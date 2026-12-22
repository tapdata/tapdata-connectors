package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.bean.DorisConfig;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import lombok.EqualsAndHashCode;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Snapshot the write contract before buffering rows. TapTable and its fields are mutable. */
@EqualsAndHashCode
final class DorisWriteSchema {
    final String tableId;
    private final String model;
    private final List<String> primaryKeys;
    // Both serializers iterate in field order. Map equality would ignore CSV column order.
    private final List<String> names;
    private final List<String> dataTypes;
    private final List<Byte> tapTypes;

    DorisWriteSchema(TapTable table, DorisConfig config) {
        tableId = table.getId();
        model = config.getUniqueKeyType(tableId);
        Collection<String> keys = table.primaryKeys(true);
        primaryKeys = keys == null ? Collections.emptyList() : new ArrayList<>(keys);
        Map<String, TapField> fields = table.getNameFieldMap();
        names = new ArrayList<>(fields.size());
        dataTypes = new ArrayList<>(fields.size());
        tapTypes = new ArrayList<>(fields.size());
        fields.forEach((name, field) -> {
            names.add(name);
            dataTypes.add(field == null ? null : field.getDataType());
            tapTypes.add(field == null || field.getTapType() == null ? null : field.getTapType().getType());
        });
    }

    boolean aggregate() {
        return DorisTableType.Aggregate.name().equals(model);
    }

    boolean partialUpdate() {
        return DorisTableType.Unique.name().equals(model) && !primaryKeys.isEmpty();
    }

    List<String> keys() {
        return Collections.unmodifiableList(primaryKeys);
    }

    String typeOf(String key) {
        int index = names.indexOf(key);
        return index < 0 ? null : dataTypes.get(index);
    }

    List<String> loadColumns(Set<String> columns) {
        List<String> result = new ArrayList<>();
        for (String name : names) {
            if (aggregate() || columns.contains(name)) result.add("`" + name + "`");
        }
        result.add(Constants.DORIS_DELETE_SIGN);
        return result;
    }
}
