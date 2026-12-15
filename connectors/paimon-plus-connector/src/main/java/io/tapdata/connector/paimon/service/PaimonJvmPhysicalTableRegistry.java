package io.tapdata.connector.paimon.service;

import javax.management.Descriptor;
import javax.management.InstanceAlreadyExistsException;
import javax.management.InstanceNotFoundException;
import javax.management.MBeanInfo;
import javax.management.MBeanServer;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;
import javax.management.modelmbean.DescriptorSupport;
import javax.management.modelmbean.ModelMBeanInfoSupport;
import javax.management.modelmbean.RequiredModelMBean;

import java.lang.management.ManagementFactory;
import java.util.AbstractMap;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;

/**
 * Process-lifetime JVM-wide physical Paimon table owner registry shared across all isolated
 * connector ClassLoaders WITHOUT touching {@link System#getProperties()}.
 *
 * <p>Backed by the immutable JDK {@link ManagementFactory#getPlatformMBeanServer()} using only
 * JDK platform classes ({@link RequiredModelMBean}, {@link ModelMBeanInfoSupport},
 * {@link DescriptorSupport}, {@link ObjectName}, and {@link String}). Therefore:
 * <ul>
 *   <li>Cannot be bypassed or wiped by {@link System#setProperties(java.util.Properties)}.</li>
 *   <li>Never breaks {@link java.util.Properties#store} with non-String values.</li>
 *   <li>Never retains references to any connector ClassLoader or plugin class.</li>
 *   <li>Atomically enforces single-writer ownership per physical table hash across isolated
 *       {@code DependencyURLClassLoader} instances in the same JVM.</li>
 * </ul>
 *
 * <p>Entries outlive the connector ClassLoader: an entry left by a retained or unclean stop only
 * disappears when that stop releases it. Recovery without an engine restart is to unregister the
 * MBean {@code io.tapdata.connector.paimon.owners.v1:type=PhysicalTableOwner,hash="<hash>"} through
 * JMX once the previous writer process or thread is confirmed to have exited. The ownership
 * conflict message names the current owner and the hash.
 */
final class PaimonJvmPhysicalTableRegistry {

    private static final String DOMAIN = "io.tapdata.connector.paimon.owners.v1";
    private static final String LOCK_PREFIX = "io.tapdata.connector.paimon.owners.v1.lock.";
    private static final String OWNER_FIELD = "owner";
    private static final int MAX_REGISTRATION_ATTEMPTS = 3;
    private static final ConcurrentMap<String, String> VIEW = new MBeanOwnerMap();

    private PaimonJvmPhysicalTableRegistry() {
    }

    static ConcurrentMap<String, String> activeOwners() {
        return VIEW;
    }

    private static Object lockFor(String hash) {
        return (LOCK_PREFIX + hash).intern();
    }

    private static ObjectName objectName(String hash) {
        try {
            return new ObjectName(DOMAIN + ":type=PhysicalTableOwner,hash=" + ObjectName.quote(hash));
        } catch (MalformedObjectNameException invalid) {
            throw new IllegalArgumentException("Invalid physical table hash: " + hash, invalid);
        }
    }

    private static MBeanServer server() {
        return ManagementFactory.getPlatformMBeanServer();
    }

    private static String readOwner(MBeanServer server, ObjectName name) {
        try {
            MBeanInfo info = server.getMBeanInfo(name);
            Descriptor descriptor = info.getDescriptor();
            Object value = descriptor.getFieldValue(OWNER_FIELD);
            return value instanceof String ? (String) value : null;
        } catch (InstanceNotFoundException absent) {
            return null;
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot inspect Paimon physical table owner MBean " + name, failure);
        }
    }

    private static RequiredModelMBean newOwnerMBean(String owner) {
        try {
            Descriptor descriptor = new DescriptorSupport(
                    "name=" + RequiredModelMBean.class.getName(),
                    "descriptorType=mbean",
                    OWNER_FIELD + "=" + owner);
            ModelMBeanInfoSupport info = new ModelMBeanInfoSupport(
                    RequiredModelMBean.class.getName(),
                    "Tapdata Paimon physical table owner token",
                    null, null, null, null, descriptor);
            return new RequiredModelMBean(info);
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot create Paimon physical table owner MBean", failure);
        }
    }

    private static final class MBeanOwnerMap extends AbstractMap<String, String>
            implements ConcurrentMap<String, String> {

        @Override
        public String get(Object key) {
            if (!(key instanceof String)) {
                return null;
            }
            return readOwner(server(), objectName((String) key));
        }

        @Override
        public String putIfAbsent(String key, String value) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
            ObjectName name = objectName(key);
            MBeanServer server = server();
            synchronized (lockFor(key)) {
                try {
                    for (int attempt = 0; ; attempt++) {
                        String existing = readOwner(server, name);
                        if (existing != null) {
                            return existing;
                        }
                        try {
                            server.registerMBean(newOwnerMBean(value), name);
                            return null;
                        } catch (InstanceAlreadyExistsException raced) {
                            // Reporting the caller's own token here would let it proceed as the
                            // owner of a table it does not hold.
                            if (attempt >= MAX_REGISTRATION_ATTEMPTS - 1) {
                                throw new IllegalStateException(
                                        "Another MBean keeps the Paimon physical table owner name " + name, raced);
                            }
                        }
                    }
                } catch (IllegalStateException failure) {
                    throw failure;
                } catch (Exception failure) {
                    throw new IllegalStateException("Cannot register Paimon physical table owner " + key, failure);
                }
            }
        }

        @Override
        public boolean remove(Object key, Object value) {
            if (!(key instanceof String) || !(value instanceof String)) {
                return false;
            }
            String hash = (String) key;
            ObjectName name = objectName(hash);
            MBeanServer server = server();
            synchronized (lockFor(hash)) {
                String existing = readOwner(server, name);
                if (!value.equals(existing)) {
                    return false;
                }
                try {
                    server.unregisterMBean(name);
                    return true;
                } catch (InstanceNotFoundException alreadyRemoved) {
                    return false;
                } catch (Exception failure) {
                    throw new IllegalStateException("Cannot unregister Paimon physical table owner " + hash, failure);
                }
            }
        }

        @Override
        public String remove(Object key) {
            if (!(key instanceof String)) {
                return null;
            }
            String hash = (String) key;
            ObjectName name = objectName(hash);
            MBeanServer server = server();
            synchronized (lockFor(hash)) {
                String existing = readOwner(server, name);
                if (existing == null) {
                    return null;
                }
                try {
                    server.unregisterMBean(name);
                } catch (InstanceNotFoundException ignored) {
                    return null;
                } catch (Exception failure) {
                    throw new IllegalStateException("Cannot unregister Paimon physical table owner " + hash, failure);
                }
                return existing;
            }
        }

        @Override
        public boolean replace(String key, String oldValue, String newValue) {
            throw new UnsupportedOperationException("Physical table owner token cannot be replaced in-place");
        }

        @Override
        public String replace(String key, String value) {
            throw new UnsupportedOperationException("Physical table owner token cannot be replaced in-place");
        }

        @Override
        public Set<Entry<String, String>> entrySet() {
            MBeanServer server = server();
            try {
                Set<ObjectName> names = server.queryNames(new ObjectName(DOMAIN + ":type=PhysicalTableOwner,*"), null);
                Set<Entry<String, String>> entries = new LinkedHashSet<>(names.size());
                for (ObjectName name : names) {
                    String quotedHash = name.getKeyProperty("hash");
                    if (quotedHash == null) {
                        continue;
                    }
                    String hash = ObjectName.unquote(quotedHash);
                    String owner = readOwner(server, name);
                    if (owner != null) {
                        entries.add(new SimpleImmutableEntry<>(hash, owner));
                    }
                }
                return Collections.unmodifiableSet(entries);
            } catch (Exception failure) {
                throw new IllegalStateException("Cannot list Paimon physical table owners", failure);
            }
        }
    }
}
