// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.core.application.engine.config.BehaviourTable;
import com.openexchange.core.config.PackageDescription;
import com.openexchange.core.infrastructure.status.ConfigStatusJson;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The interfaces {@code core-cluster.jar} (the member and the replica) provides to the other repositories, and the
 * environment settings it accepts. {@code java -cp core-cluster.jar com.openexchange.core.CoreInterfaces} prints them
 * as one JSON line ({@link PackageDescription#json}); the package manifest is written from that line.
 *
 * <p>Every version is the one the code speaks: the schema version of the generated codecs, the highest behaviour version
 * the jar runs, the format of the config status file. The six interfaces below with no version constant elsewhere in
 * this repository are declared here; {@code CoreInterfacesTest} ties each to what it names (the kit's session hello, the
 * pinned Aeron release and its codec schemas, the consensus module classes, the metric names other repositories read, the price of a MARKET create, the
 * bound of the egress queues).</p>
 */
public final class CoreInterfaces {

    /**
     * The cluster and archive authentication the members serve (the kit's OE-AUTH2 session challenge and OE-ARCH2
     * archive challenge): the version byte of the session hello a client sends.
     */
    public static final int CLUSTER_AUTH = 2;

    /**
     * The Aeron cluster and archive protocol the member speaks with the other repositories' clients (Aeron 1.54.3, the
     * client, archive and stream layout they connect to). Bump it when an Aeron upgrade or a change of that layout
     * breaks the wire with a client built for the previous one.
     */
    public static final int AERON_PROTOCOL = 1;

    /**
     * The node HTTP surface other repositories read: {@code /health}, the {@code /ready} tokens and the
     * {@code /metrics} names. Bump it when a token or a metric another repository reads changes meaning or goes away.
     */
    public static final int ENGINE_HTTP = 1;

    /**
     * Every MARKET create the core sends carries in {@code price} the worst price it may trade at. The matching engine
     * must keep to it ({@code market-worst-price-bound}, required in {@code interfaces.json}): one that does not trades
     * beyond it, and the core refuses that trade and halts settlement.
     */
    public static final int MARKET_WORST_PRICE_SENT = 1;

    /**
     * The egress queues of all sessions together have one bound: {@code core.egress.total.capacity.bytes}, served as
     * {@code core_egress_held_limit_bytes}. Whoever sets the memory limit of a member counts on it; without the bound the
     * queues may take several times as much. Bump it when that setting or what it bounds changes meaning.
     */
    public static final int EGRESS_TOTAL_BOUND = 1;

    /**
     * The rule by which the members of this cluster count each other's log positions as committed: 1 (also a build that
     * does not name it) is the official Aeron 1.54.3, 2 is com.openexchange:aeron-all 1.54.3-oe.1. Members of two numbers
     * must never run in one cluster. Raise it with every consensus change that must not mix, together with the classes
     * of the new number in {@code .github/scripts/member-aeron.sha256}: the build fails when the two do not agree.
     */
    public static final int CLUSTER_CONSENSUS = 2;

    private static final String CONFIG_STATUS_PREFIX = "oe-config-status/";

    private CoreInterfaces() {
    }

    /** Interface name to the version this jar provides. */
    public static Map<String, Integer> provides() {
        final TreeMap<String, Integer> p = new TreeMap<>();
        p.put("money-wire", com.openexchange.core.infrastructure.generated.MessageHeaderDecoder.SCHEMA_VERSION);
        p.put("order-journal",
                com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderDecoder.SCHEMA_VERSION);
        p.put("cluster-auth", CLUSTER_AUTH);
        p.put("core-behaviour", BehaviourTable.CURRENT.newest().behaviour());
        p.put("aeron-protocol", AERON_PROTOCOL);
        p.put("cluster-consensus", CLUSTER_CONSENSUS);
        p.put("config-status", configStatusVersion());
        p.put("engine-http", ENGINE_HTTP);
        p.put("market-worst-price-sent", MARKET_WORST_PRICE_SENT);
        p.put("egress-total-bound", EGRESS_TOTAL_BOUND);
        return p;
    }

    /** The environment variables the strict settings reader accepts: the accepted names under the owned prefixes. */
    public static List<String> settings() {
        final TreeSet<String> names = new TreeSet<>();
        for (final String name : CoreSettingNames.accepted()) {
            for (final String prefix : CoreSettingNames.ENV_PREFIXES) {
                if (name.startsWith(prefix)) {
                    names.add(name);
                }
            }
        }
        return List.copyOf(names);
    }

    /** N of the {@code oe-config-status/N} format this jar writes. */
    static int configStatusVersion() {
        if (!ConfigStatusJson.FORMAT.startsWith(CONFIG_STATUS_PREFIX)) {
            throw new IllegalStateException("config status format " + ConfigStatusJson.FORMAT + " is not "
                    + CONFIG_STATUS_PREFIX + "<n>");
        }
        return Integer.parseInt(ConfigStatusJson.FORMAT.substring(CONFIG_STATUS_PREFIX.length()));
    }

    public static void main(final String[] args) {
        System.out.println(PackageDescription.json(provides(), settings()));
    }
}
