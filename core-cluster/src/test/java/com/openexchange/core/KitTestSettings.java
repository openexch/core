// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * The settings cluster-kit requires and gives no default (cluster-kit README, "Configuration pointers"), at the deploy
 * values of deploy/env/cluster.env.example. A child process of a test gets them as environment ({@link #MEMBER},
 * {@link #PROCESS}, {@link #REPLICA}); the in-JVM members of the cluster tests read them as system properties, set by
 * the surefire configuration of the root pom at the same values ({@code KitTestSettingsTest} keeps the two equal). A
 * test that changes one of them for a while puts it back with {@link #restore}, never {@code System.clearProperty}: a
 * cleared setting is an unset one, which the kit refuses.
 */
public final class KitTestSettings {

    /** Every process ({@code EngineLifecycle.install}): the member, the replica, the projector. */
    public static final Map<String, String> PROCESS = map(
            "ENGINE_SHUTDOWN_TIMEOUT_MS", "4000",
            "ENGINE_FATAL_EXIT_GRACE_MS", "5000",
            "TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS", "30000");

    /** The replica: {@link #PROCESS} and the embedded driver's client timeouts. */
    public static final Map<String, String> REPLICA = map(PROCESS,
            "TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "5000",
            "TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS", "10000");

    /**
     * A member ({@code EngineLifecycle.installMember} and the journal retention): {@link #REPLICA} and the watchdog
     * bounds, the rejoin probe, the retention floor and both journals' retention settings. {@code CLUSTER_PORT_STRIDE}
     * is not here: every rig sets its own.
     */
    public static final Map<String, String> MEMBER = map(REPLICA,
            "ENGINE_QUORUM_WAIT_MS", "120000",
            "ENGINE_REJOIN_WAIT_MS", "60000",
            "ENGINE_REJOIN_PEER_WINDOW_MS", "10000",
            "ENGINE_LEADER_ELECT_WAIT_MS", "300000",
            "ENGINE_REJOIN_PROBE_TERM_LENGTH", "65536",
            "ENGINE_REJOIN_PROBE_STREAM_ID", "4306",
            "ENGINE_CATCHUP_REFUSALS", "3",
            "ENGINE_CATCHUP_REFUSAL_WAIT_MS", "30000",
            "RETENTION_FLOOR", "apply",
            "RETENTION_MEMBER_WAIT_MS", "1800000",
            "RETENTION_MEMBER_WAIT_BYTES", "2147483648",
            "RETENTION_RECHECK_MAX_MS", "60000",
            "RETENTION_PROBE_TIMEOUT_MS", "5000",
            "RETENTION_OFFBOX", "off",
            "RETENTION_OFFBOX_ALARM_BYTES", "2147483648",
            "RETENTION_OFFBOX_STALE_MS", "3600000",
            "RETENTION_OFFBOX_MAX_HOLD_BYTES", "4294967296",
            "JOURNAL_RETENTION_MONEY", "off",
            "JOURNAL_RETENTION_ORDER", "off",
            "JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "money-projector",
            "JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "oe-projector",
            "JOURNAL_RETENTION_POLL_MS", "60000",
            "JOURNAL_RETENTION_PASS_TIMEOUT_MS", "10000",
            "JOURNAL_RETENTION_ALARM_BYTES", "2147483648",
            "JOURNAL_RETENTION_STALE_MS", "3600000",
            // the core's own required setting
            "CORE_MAX_CLIENT_SESSIONS", "100",
            // not kit settings: the member's key table and its own REPLICA credential, which a member requires
            // (ClusterConfig); in-JVM members read both from TestAuth.memberEnv(), never from a system property
            "CORE_AUTH_KEYS", com.openexchange.core.cluster.TestAuth.KEYS,
            "CORE_AUTH_CREDENTIAL", com.openexchange.core.cluster.TestAuth.MEMBER_CREDENTIAL);

    /** The entries of {@link #MEMBER} that are the member's auth, not kit settings (no surefire property). */
    public static final java.util.Set<String> MEMBER_AUTH = java.util.Set.of("CORE_AUTH_KEYS", "CORE_AUTH_CREDENTIAL");

    /** The system property the in-JVM members read for {@code env}: lower case, {@code _} as {@code .}. */
    public static String property(final String env) {
        return env.toLowerCase(Locale.ROOT).replace('_', '.');
    }

    /**
     * Puts the system property {@code property} back to its test value: the {@link #MEMBER} value when it is one of
     * them ({@code cluster.port.stride}: 0, the surefire value), otherwise it is cleared.
     */
    public static void restore(final String property) {
        if ("cluster.port.stride".equals(property)) {
            System.setProperty(property, "0");
            return;
        }
        for (final Map.Entry<String, String> e : MEMBER.entrySet()) {
            if (!MEMBER_AUTH.contains(e.getKey()) && property(e.getKey()).equals(property)) {
                System.setProperty(property, e.getValue());
                return;
            }
        }
        System.clearProperty(property);
    }

    private static Map<String, String> map(final String... pairs) {
        return map(Map.of(), pairs);
    }

    private static Map<String, String> map(final Map<String, String> base, final String... pairs) {
        final Map<String, String> m = new LinkedHashMap<>(base);
        for (int i = 0; i < pairs.length; i += 2) {
            m.put(pairs[i], pairs[i + 1]);
        }
        return Collections.unmodifiableMap(m);
    }

    private KitTestSettings() {
    }
}
