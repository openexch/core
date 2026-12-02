// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import org.junit.After;
import org.junit.Test;

import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The cluster time unit read by the production member process ({@code com.openexchange.core.Main}), on an embedded
 * and on an external driver. {@code CLUSTER_TIME_UNIT} has no default: absent, empty, any spelling but exactly
 * {@code us}, {@code ms} itself (cluster time is microseconds in this build), or Aeron's own
 * {@code -Daeron.cluster.clock} stops the member with exit 78 and one {@code [CLUSTER-TIME] REFUSED} line naming the
 * variable and the value, before any Aeron component and before any archive file is written. The same member
 * directory then boots with {@code us}, and the member binds the unit its log reports (the first term event).
 */
public class ClusterTimeUnitBootExternalDriverProcessTest {

    private static final String UNIT = "CLUSTER_TIME_UNIT";

    private final ShadowRestoreExternalDriverProcessTest procs = new ShadowRestoreExternalDriverProcessTest();
    private int port = 26_700;

    @After
    public void cleanUp() throws Exception {
        procs.cleanUp();
    }

    private static Map<String, String> env(final String unit) {
        final Map<String, String> env = new HashMap<>();
        env.put("SNAPSHOT_MODE", "off");
        env.put(UNIT, unit); // null: the child runs without the variable
        return env;
    }

    private Node node(final String name, final boolean embedded) throws Exception {
        port += 20;
        return procs.new Node(name + (embedded ? "-embedded-" : "-external-"), port, 0, 1, embedded);
    }

    /** Starts {@code n} with {@code unit} and the JVM args; asserts exit 78 and the named refusal text. */
    private static void assertRefused(final Node n, final String unit, final List<String> jvmArgs,
                                      final String text) throws Exception {
        n.startEngine(env(unit), jvmArgs);
        final String what = (n.embedded ? "embedded " : "external ") + UNIT + "=" + (unit == null ? "<absent>"
                : "'" + unit + "'") + " " + jvmArgs;
        assertTrue(what + ": exited", n.engine.waitFor(60, TimeUnit.SECONDS));
        final String log = n.log();
        assertEquals(what + " exit: " + log, 78, n.engine.exitValue());
        assertTrue(what + " names the variable and the value: " + log, log.contains("[CLUSTER-TIME] REFUSED " + text));
        assertFalse(what + " refused before any Aeron component: " + log, log.contains("Core node 0 starting"));
        assertFalse(what + ": no archive file written", Files.exists(n.base.resolve("state")
                .resolve(ClusterConfig.ARCHIVE_SUB_DIR).resolve("oe-archive-format")));
    }

    /** The refused member's directory boots with {@code us}: ready, and bound from the log's first term event. */
    private static void assertBootsWithUs(final Node n) throws Exception {
        if (!n.embedded && n.driver == null) {
            n.startDriver();
        }
        n.startEngine(env("us"), List.of());
        n.awaitReady(120_000);
        final String log = n.log();
        assertTrue("bound from the log, not from the setting: " + log,
                log.contains("[CLUSTER-TIME] bound MICROSECONDS from the term "));
        assertFalse("no halt: " + log, log.contains("FATAL [CLUSTER-TIME]"));
        n.engine.destroyForcibly();
        n.engine.waitFor(20, TimeUnit.SECONDS);
    }

    @Test(timeout = 900_000)
    public void everyMissingOrMisspelledUnitRefusesTheStartAndTheSameDirectoryThenBootsEmbedded() throws Exception {
        final Node n = node("cluster-time-unit", true);
        assertRefused(n, null, List.of(), UNIT + " is not set (nor -Dcluster.time.unit): set it to us; it has no"
                + " default");
        for (final String bad : new String[]{"", "US", " us", "us ", "micros", "ns", "1000"}) {
            assertRefused(n, bad, List.of(), UNIT + "='" + bad
                    + "' is not a cluster time unit: expected exactly us (lowercase, no whitespace)");
        }
        assertRefused(n, "ms", List.of(), UNIT + "=ms is not supported by this build: cluster time is microseconds;"
                + " set " + UNIT + "=us");
        // Aeron's own clock property would make the configured unit a lie: refused even with a valid unit
        assertRefused(n, "us", List.of("-Daeron.cluster.clock=io.aeron.cluster.MillisecondClusterClock"),
                "-Daeron.cluster.clock='io.aeron.cluster.MillisecondClusterClock' is set");
        assertBootsWithUs(n);
    }

    @Test(timeout = 900_000)
    public void theExternalDriverModeRefusesAtTheSamePointAndTheSameDirectoryThenBoots() throws Exception {
        final Node n = node("cluster-time-unit", false);
        assertRefused(n, null, List.of(), UNIT + " is not set (nor -Dcluster.time.unit): set it to us; it has no"
                + " default");
        assertRefused(n, "US", List.of(), UNIT + "='US' is not a cluster time unit: expected exactly us (lowercase, no"
                + " whitespace)");
        assertRefused(n, "ms", List.of(), UNIT + "=ms is not supported by this build: cluster time is microseconds;"
                + " set " + UNIT + "=us");
        assertRefused(n, "us", List.of("-Daeron.cluster.clock=io.aeron.cluster.NanosecondClusterClock"),
                "-Daeron.cluster.clock='io.aeron.cluster.NanosecondClusterClock' is set");
        assertBootsWithUs(n);
    }
}
