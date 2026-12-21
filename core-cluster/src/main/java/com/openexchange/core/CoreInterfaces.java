// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.config.PackageDescription;
import com.openexchange.core.infrastructure.status.ConfigStatusJson;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The interfaces {@code core-cluster.jar} (the member and the replica) provides to the other repositories, and the
 * environment settings it accepts. {@code java -cp core-cluster.jar com.openexchange.core.CoreInterfaces} prints them
 * as one JSON line ({@link PackageDescription#json}); the package manifest is written from that line.
 *
 * <p>Every version is the one the code speaks: the schema version of the generated codecs, the hello the cluster
 * authentication sends, the highest behaviour version the jar runs, the format of the config status file. The two
 * interfaces below with no version elsewhere in the code are declared here.</p>
 */
public final class CoreInterfaces {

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

    private static final String CONFIG_STATUS_PREFIX = "oe-config-status/";

    private CoreInterfaces() {
    }

    /** Interface name to the version this jar provides. */
    public static Map<String, Integer> provides() {
        final TreeMap<String, Integer> p = new TreeMap<>();
        p.put("money-wire", com.openexchange.core.infrastructure.generated.MessageHeaderDecoder.SCHEMA_VERSION);
        p.put("order-journal",
                com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderDecoder.SCHEMA_VERSION);
        p.put("cluster-auth", clusterAuthVersion());
        p.put("core-behaviour", Arrays.stream(CoreConfigStateMachine.SUPPORTED_BEHAVIOR_VERSIONS).max().orElseThrow());
        p.put("aeron-protocol", AERON_PROTOCOL);
        p.put("config-status", configStatusVersion());
        p.put("engine-http", ENGINE_HTTP);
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

    /** The version byte of the session hello the kit's cluster authentication sends (OE-AUTH2 and OE-ARCH2). */
    static int clusterAuthVersion() {
        final byte[] hello = new ClusterCredentials(ClusterSessionClass.TOOL, 1, new byte[ClusterCredentials.SECRET_LENGTH])
                .sessionSupplier().encodedCredentials();
        return hello[0];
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
