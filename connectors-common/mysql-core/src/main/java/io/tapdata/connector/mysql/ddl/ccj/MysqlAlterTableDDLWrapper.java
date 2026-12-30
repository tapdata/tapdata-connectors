package io.tapdata.connector.mysql.ddl.ccj;

import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.pdk.apis.entity.Capability;
import net.sf.jsqlparser.statement.alter.Alter;
import net.sf.jsqlparser.statement.alter.AlterExpression;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** The statement regex identifies candidate DDL. Dispatch each parsed clause in source order. */
public class MysqlAlterTableDDLWrapper extends MysqlDDLWrapper {
    @Override
    public List<Capability> getCapabilities() {
        List<Capability> capabilities = new ArrayList<>();
        capabilities.addAll(new MysqlAddColumnDDLWrapper().getCapabilities());
        capabilities.addAll(new MysqlAlterColumnNameDDLWrapper().getCapabilities());
        capabilities.addAll(new MysqlAlterColumnAttrsDDLWrapper().getCapabilities());
        capabilities.addAll(new MysqlDropColumnDDLWrapper().getCapabilities());
        return capabilities;
    }

    @Override
    public void wrap(Alter ddl, KVReadOnlyMap<TapTable> tables, Consumer<TapDDLEvent> consumer) throws Throwable {
        verifyAlter(ddl);
        if (ddl.getAlterExpressions() == null) {
            return;
        }
        for (AlterExpression expression : ddl.getAlterExpressions()) {
            Alter clause = new Alter();
            clause.setTable(ddl.getTable());
            clause.addAlterExpression(expression);
            for (MysqlDDLWrapper wrapper : wrappers(expression)) {
                wrapper.init(ccjddlWrapperConfig);
                wrapper.wrap(clause, tables, consumer);
            }
        }
    }

    private MysqlDDLWrapper[] wrappers(AlterExpression expression) {
        switch (expression.getOperation()) {
            case ADD:
                return new MysqlDDLWrapper[]{new MysqlAddColumnDDLWrapper()};
            case CHANGE:
                return new MysqlDDLWrapper[]{new MysqlAlterColumnNameDDLWrapper(), new MysqlAlterColumnAttrsDDLWrapper()};
            case MODIFY:
                return new MysqlDDLWrapper[]{new MysqlAlterColumnAttrsDDLWrapper()};
            case RENAME:
                return new MysqlDDLWrapper[]{new MysqlAlterColumnNameDDLWrapper()};
            case DROP:
                if (expression.getColumnName() != null) {
                    return new MysqlDDLWrapper[]{new MysqlDropColumnDDLWrapper()};
                }
                break;
            default:
                break;
        }
        return new MysqlDDLWrapper[0];
    }
}
