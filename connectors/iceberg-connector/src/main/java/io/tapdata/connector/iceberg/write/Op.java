package io.tapdata.connector.iceberg.write;

public enum Op {
    INSERT("I"),
    UPDATE("U"),
    DELETE("D");

    private final String code;

    Op(String code) {
        this.code = code;
    }

    public String code() {
        return code;
    }
}
