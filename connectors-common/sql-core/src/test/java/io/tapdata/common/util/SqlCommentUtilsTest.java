package io.tapdata.common.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SqlCommentUtilsTest {
    @Test
    void preservesOffsetsAndQuotedIdentifiers() {
        assertEquals("[a--b] #x   \r\n    y", SqlCommentUtils.removeComments("[a--b] #x--x\r\n/**/y"));
    }

    @Test
    void respectsMysqlQuotesAndDashRules() {
        String sql = "1--2, `#x`, 'it''s /*x*/', \"a\\\"#b\"";
        assertEquals(sql + "  \n    ", SqlCommentUtils.removeMysqlComments(sql + "#x\n-- x"));
    }

    @Test
    void rejectsOnlyUnquotedExecutableComments() {
        assertEquals("'/*!x*/'", SqlCommentUtils.removeMysqlComments("'/*!x*/'"));
        assertThrows(IllegalArgumentException.class, () -> SqlCommentUtils.removeMysqlComments("/*!50000 ALTER */"));
    }
}
