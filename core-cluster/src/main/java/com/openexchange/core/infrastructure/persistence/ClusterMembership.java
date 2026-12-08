// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * The one reader of a member's boot settings: {@code CLUSTER_NODE} (or {@code -Dnode.id}),
 * {@code CLUSTER_ADDRESSES} (or {@code -Dcluster.addresses}), {@code CLUSTER_PORT_BASE} (or {@code -Dport.base}),
 * {@code CLUSTER_PORT_STRIDE} (or {@code -Dcluster.port.stride}) and {@code BASE_DIR}. Strict: a missing value, a value
 * the environment and the system property both give differently, a node id that is not a non-negative integer, an
 * empty host entry, a node id that names no host, a port base outside 1..{@value #PORT_BASE_MAX}, a stride outside
 * 0..{@value #PORT_STRIDE_MAX} and a state directory that is not an absolute path are refused; nothing is defaulted. The
 * launcher reads it once and hands the result on; nothing else in the member reads these settings. Belongs in
 * cluster-kit (the ME reads the same settings); it moves there with the next kit release that carries it.
 */
public final class ClusterMembership {

    public static final String NODE_ENV = "CLUSTER_NODE";
    public static final String NODE_PROPERTY = "node.id";
    public static final String ADDRESSES_ENV = "CLUSTER_ADDRESSES";
    public static final String ADDRESSES_PROPERTY = "cluster.addresses";
    public static final String PORT_BASE_ENV = "CLUSTER_PORT_BASE";
    public static final String PORT_BASE_PROPERTY = "port.base";
    public static final String BASE_DIR_ENV = "BASE_DIR";
    public static final String PORT_STRIDE_ENV = "CLUSTER_PORT_STRIDE";
    public static final String PORT_STRIDE_PROPERTY = "cluster.port.stride";
    /** The highest port stride. */
    public static final int PORT_STRIDE_MAX = 10_000;
    /** The highest port base: base + the node endpoint offset (6) still fits 65535. */
    public static final int PORT_BASE_MAX = 65_529;
    public static final String REPLICA_SLOT_ENV = "CLUSTER_REPLICA_SLOT";
    /** The highest replica slot. */
    public static final int REPLICA_SLOT_MAX = 1000;

    /**
     * A refused membership setting: exit 78 ({@code EngineLifecycle.EXIT_CONFIG}), which the units never restart (a
     * restart cannot fix a setting). An {@link IllegalArgumentException}, so a caller that refuses any bad setting the
     * same way (the replica's boot guard) still does.
     */
    public static final class Refused extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        Refused(final String text) {
            super(text);
        }

        public int exitCode() {
            return com.openexchange.cluster.EngineLifecycle.EXIT_CONFIG;
        }

        /** The one line a refused member prints. */
        public String line() {
            return "[CLUSTER-MEMBERSHIP] REFUSED " + getMessage();
        }
    }

    private final int nodeId;
    private final List<String> hosts;
    private final int portBase;
    private final int portStride;
    private final File baseDir;

    private ClusterMembership(final int nodeId, final List<String> hosts, final int portBase, final int portStride,
                              final File baseDir) {
        this.nodeId = nodeId;
        this.hosts = hosts;
        this.portBase = portBase;
        this.portStride = portStride;
        this.baseDir = baseDir;
    }

    /** The production source: the process environment and the system properties. */
    public static ClusterMembership fromEnvironment() {
        return from(System::getenv, System::getProperty);
    }

    /** {@code env} and {@code properties} return the raw value of a name, or null when it is unset. */
    public static ClusterMembership from(final UnaryOperator<String> env, final UnaryOperator<String> properties) {
        final List<String> hosts = parseHosts(one(env, properties, ADDRESSES_ENV, ADDRESSES_PROPERTY));
        final String node = one(env, properties, NODE_ENV, NODE_PROPERTY);
        if (node == null) {
            throw new Refused(NODE_ENV + " is required (this member's id)");
        }
        final int id;
        try {
            id = Integer.parseInt(node);
        } catch (final NumberFormatException e) {
            throw new Refused(NODE_ENV + " '" + node + "' is not a member id (a non-negative integer)");
        }
        if (id < 0) {
            throw new Refused(NODE_ENV + " '" + node + "' is not a member id (a non-negative integer)");
        }
        if (id >= hosts.size()) {
            throw new Refused(NODE_ENV + " " + id + " names no member: " + ADDRESSES_ENV + " lists "
                    + hosts.size() + (hosts.size() == 1 ? " host" : " hosts"));
        }
        return new ClusterMembership(id, hosts, parsePortBase(one(env, properties, PORT_BASE_ENV, PORT_BASE_PROPERTY)),
                parsePortStride(one(env, properties, PORT_STRIDE_ENV, PORT_STRIDE_PROPERTY)),
                parseBaseDir(trimmed(env.apply(BASE_DIR_ENV))));
    }

    /**
     * A {@code CLUSTER_PORT_BASE} value: required, an integer in 1..{@value #PORT_BASE_MAX}. Shared with the replica,
     * which reads the same setting.
     */
    public static int parsePortBase(final String raw) {
        final String value = trimmed(raw);
        if (value == null) {
            throw new Refused(PORT_BASE_ENV + " is required (the first port of the member's port block)");
        }
        final int base;
        try {
            base = Integer.parseInt(value);
        } catch (final NumberFormatException e) {
            throw new Refused(PORT_BASE_ENV + " '" + value + "' is not a port base (an integer in 1.."
                    + PORT_BASE_MAX + ")");
        }
        if (base < 1 || base > PORT_BASE_MAX) {
            throw new Refused(PORT_BASE_ENV + " '" + value + "' is not a port base (an integer in 1.."
                    + PORT_BASE_MAX + ")");
        }
        return base;
    }

    /**
     * A {@code CLUSTER_PORT_STRIDE} value: required, an integer in 0..{@value #PORT_STRIDE_MAX} ({@code 0} when every
     * member has a host of its own, {@code 100} when several share one). cluster-kit's port arithmetic reads the same
     * setting; requiring it here means no member falls back to the kit's default. Shared with the replica.
     */
    public static int parsePortStride(final String raw) {
        final String value = trimmed(raw);
        if (value == null) {
            throw new Refused(PORT_STRIDE_ENV + " is required (0 when each member has its own host, 100 when they"
                    + " share one)");
        }
        final int stride;
        try {
            stride = Integer.parseInt(value);
        } catch (final NumberFormatException e) {
            throw new Refused(PORT_STRIDE_ENV + "=" + value + ": not an integer");
        }
        if (stride < 0 || stride > PORT_STRIDE_MAX) {
            throw new Refused(PORT_STRIDE_ENV + " '" + value + "' is not a port stride (an integer in 0.."
                    + PORT_STRIDE_MAX + ")");
        }
        return stride;
    }

    /**
     * A {@code BASE_DIR} value: required and absolute. A relative path would resolve against whatever directory the
     * process was started in, which is a default by another name. Shared with the replica.
     */
    public static File parseBaseDir(final String raw) {
        final String value = trimmed(raw);
        if (value == null) {
            throw new Refused(BASE_DIR_ENV + " is required (the state directory, on disk)");
        }
        final File dir = new File(value);
        if (!dir.isAbsolute()) {
            throw new Refused(BASE_DIR_ENV + " '" + value + "' is not an absolute path");
        }
        return dir;
    }

    /**
     * The replica's {@code CLUSTER_REPLICA_SLOT}: required, an integer in 0..{@value #REPLICA_SLOT_MAX}. The slot places
     * the replica's ports in the port block the way {@code CLUSTER_NODE} places a member's.
     */
    public static int parseReplicaSlot(final String value) {
        final String v = trimmed(value);
        if (v == null) {
            throw new Refused(REPLICA_SLOT_ENV + " is required (the replica's slot in the port block)");
        }
        final int slot;
        try {
            slot = Integer.parseInt(v);
        } catch (final NumberFormatException e) {
            throw new Refused(REPLICA_SLOT_ENV + " '" + v + "' is not a replica slot (an integer in 0.."
                    + REPLICA_SLOT_MAX + ")");
        }
        if (slot < 0 || slot > REPLICA_SLOT_MAX) {
            throw new Refused(REPLICA_SLOT_ENV + " '" + v + "' is not a replica slot (an integer in 0.."
                    + REPLICA_SLOT_MAX + ")");
        }
        return slot;
    }

    /**
     * The member hosts of a {@code CLUSTER_ADDRESSES} value, in member-id order: required, comma-separated, no empty
     * entry. Shared with the replica, which reads the same setting.
     */
    public static List<String> parseHosts(final String value) {
        if (value == null || value.isBlank()) {
            throw new Refused(ADDRESSES_ENV + " is required (one host per member)");
        }
        final List<String> out = new ArrayList<>();
        for (final String h : value.split(",", -1)) {
            if (h.isBlank()) {
                throw new Refused(ADDRESSES_ENV + " has an empty entry: '" + value + "'");
            }
            out.add(h.trim());
        }
        return List.copyOf(out);
    }

    /** The value given by the environment or the property (blank is unset); both set and different is refused. */
    private static String one(final UnaryOperator<String> env, final UnaryOperator<String> properties,
                              final String envName, final String propertyName) {
        return agreed(envName, env.apply(envName), propertyName, properties.apply(propertyName));
    }

    /**
     * The one check of a setting that has an environment name and a {@code -D} property (members and the replica):
     * blank is unset; both set and different is refused; otherwise the one that is set (trimmed), or null.
     */
    public static String agreed(final String envName, final String envValue, final String propertyName,
                                final String propertyValue) {
        final String e = trimmed(envValue);
        final String p = trimmed(propertyValue);
        if (e != null && p != null && !e.equals(p)) {
            throw new Refused(envName + "='" + e + "' and -D" + propertyName + "='" + p
                    + "' disagree; set one");
        }
        return e != null ? e : p;
    }

    private static String trimmed(final String v) {
        return v == null || v.isBlank() ? null : v.trim();
    }

    public int nodeId() {
        return nodeId;
    }

    /** The member hosts, in member-id order (immutable). */
    public List<String> hosts() {
        return hosts;
    }

    /** {@code CLUSTER_PORT_BASE}: the first port of the member's port block. */
    public int portBase() {
        return portBase;
    }

    /** {@code CLUSTER_PORT_STRIDE}: the port distance between two members' blocks. */
    public int portStride() {
        return portStride;
    }

    /** {@code BASE_DIR}: the member's state directory (absolute). */
    public File baseDir() {
        return baseDir;
    }
}
