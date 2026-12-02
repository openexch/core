// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * The one reader of a member's cluster identity: {@code CLUSTER_NODE} (or {@code -Dnode.id}) and
 * {@code CLUSTER_ADDRESSES} (or {@code -Dcluster.addresses}). Strict: a missing value, a value the environment and the
 * system property both give differently, a node id that is not a non-negative integer, an empty host entry and a node
 * id that names no host are refused; nothing is defaulted. The launcher reads it once and hands the result on; nothing
 * else in the member reads these settings. Belongs in cluster-kit (the ME reads the same pair); it moves there with the
 * next kit release that carries it.
 */
public final class ClusterMembership {

    public static final String NODE_ENV = "CLUSTER_NODE";
    public static final String NODE_PROPERTY = "node.id";
    public static final String ADDRESSES_ENV = "CLUSTER_ADDRESSES";
    public static final String ADDRESSES_PROPERTY = "cluster.addresses";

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

    private ClusterMembership(final int nodeId, final List<String> hosts) {
        this.nodeId = nodeId;
        this.hosts = hosts;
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
        return new ClusterMembership(id, hosts);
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
        final String e = trimmed(env.apply(envName));
        final String p = trimmed(properties.apply(propertyName));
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
}
