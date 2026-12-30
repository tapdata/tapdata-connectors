package io.tapdata.connector.iceberg.catalog;

import org.apache.iceberg.CachingCatalog;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;

import java.io.Closeable;
import java.io.IOException;
import java.util.Objects;

/**
 * Wraps a {@link CachingCatalog} view alongside the underlying raw {@link SupportsNamespaces} and
 * {@link Closeable} handles.
 *
 * <p>In Apache Iceberg 1.12.0, {@link CachingCatalog} implements neither {@link SupportsNamespaces}
 * nor {@link Closeable}, so keeping the raw handle avoids {@link ClassCastException} and resource
 * leaks (e.g., Hive Metastore Thrift clients).
 */
public final class CatalogHandle implements Closeable {

    private final Catalog cachedCatalog;
    private final SupportsNamespaces namespaces;
    private final Closeable closeable;

    public CatalogHandle(Catalog cachedCatalog, SupportsNamespaces namespaces, Closeable closeable) {
        this.cachedCatalog = Objects.requireNonNull(cachedCatalog, "cachedCatalog");
        this.namespaces = namespaces;
        this.closeable = closeable;
    }

    public static <C extends Catalog & SupportsNamespaces> CatalogHandle wrap(C rawCatalog) {
        Objects.requireNonNull(rawCatalog, "rawCatalog");
        Catalog cached = CachingCatalog.wrap(rawCatalog);
        Closeable closeable = rawCatalog instanceof Closeable ? (Closeable) rawCatalog : null;
        return new CatalogHandle(cached, rawCatalog, closeable);
    }

    public Catalog catalog() {
        return cachedCatalog;
    }

    public SupportsNamespaces namespaces() {
        return namespaces;
    }

    @Override
    public void close() throws IOException {
        if (closeable != null) {
            closeable.close();
        }
    }
}
