package io.tapdata.connector.mysql;

import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.partition.TapPartitionFilter;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * @author samuel
 * @Description
 * @create 2022-12-22 16:13
 **/
public class MysqlMakerTest {
	@Test
	public void selectSqlTest() throws Throwable {
		TapPartitionFilter tapPartitionFilter = TapPartitionFilter.create()
				.leftBoundary(QueryOperator.gt("id", 1))
				.rightBoundary(QueryOperator.lte("id", null))
				.match("gender", "m");
		DataMap connConfig = DataMap.create();
		connConfig.put("database", "test");
		TapConnectorContext tapConnectorContext = new TapConnectorContext(new TapNodeSpecification(), connConfig, DataMap.create(), new TapLog());
		TapTable tapTable = new TapTable("USERS");
		MysqlMaker mysqlMaker = new MysqlMaker();
		String sql = mysqlMaker.selectSql(tapConnectorContext, tapTable, tapPartitionFilter);
		Assertions.assertEquals("SELECT * FROM `test`.`USERS` WHERE `id`>1 AND `id`<=null AND `gender`<=>'m'", sql);
	}

    @Test
    void mariaDbMonitorGrantSatisfiesReplicationClient() {
        String grants = "GRANT REPLICATION SLAVE, BINLOG MONITOR ON *.* TO user";
        Assertions.assertTrue(java.util.Arrays.stream(MysqlConnectionTest.CdcPrivilege.REPLICATION_CLIENT
                .getPrivileges().split("[|]")).anyMatch(grants::contains));
    }

    @Test
    void preservesDifferentColumnCollations() throws Throwable {
        DataMap config = DataMap.create();
        config.put("database", "test");
        TapConnectorContext context = new TapConnectorContext(new TapNodeSpecification(), config, DataMap.create(), new TapLog());
        TapTable table = new TapTable("t");
        table.setTableAttr(new java.util.HashMap<>());
        for (String charset : new String[]{"latin1", "utf8mb4"}) {
            table.add(new io.tapdata.entity.schema.TapField(charset, "varchar(20)"));
            table.getTableAttr().put("mysql.collation." + charset, charset + "_bin");
        }
        io.tapdata.entity.event.ddl.table.TapCreateTableEvent event = new io.tapdata.entity.event.ddl.table.TapCreateTableEvent();
        event.setTable(table);
        String ddl = new MysqlMaker().createTable(context, event, "8.0.35")[0];
        for (String charset : new String[]{"latin1", "utf8mb4"}) {
            Assertions.assertTrue(ddl.contains("CHARACTER SET " + charset + " COLLATE " + charset + "_bin"), ddl);
        }
    }

}
