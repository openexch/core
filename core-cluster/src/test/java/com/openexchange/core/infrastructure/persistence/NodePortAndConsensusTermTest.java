// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.ClusterPorts;
import org.junit.After;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Where a member's probe listens and what term its consensus channel takes, as {@code ClusterConfig.create} wires
 * them: the probe on the member ports' rule (the same port on every host at the default stride), an override that
 * disagrees refused before any Aeron component exists, and the consensus channel on
 * {@code TRANSPORT_CONSENSUS_TERM_LENGTH} instead of the driver's 16m.
 */
public class NodePortAndConsensusTermTest {

    static {
        // ClusterConfig.create reads the key table and the member's REPLICA credential (required)
    }

    /** A state directory the configuration names; these tests never launch anything in it. */
    private static final java.io.File CONFIG_ONLY_DIR =
            new java.io.File(System.getProperty("java.io.tmpdir"), "core-config-test");

    private static final List<String> HOSTS = List.of("localhost", "localhost", "localhost");

    @After
    public void tearDown() {
        com.openexchange.core.KitTestSettings.restore("cluster.port.stride");
        System.clearProperty("core.node.port");
        System.clearProperty("transport.consensus.term.length");
        ClusterPorts.resetStrideForTest();
    }

    /** One member per host (stride 0): members 0 and 2 serve the probe on the same port. The old rule gave 9700/9702. */
    @Test
    public void membersZeroAndTwoShareTheProbePortAtTheDefaultStride() {
        assertEquals(0, ClusterPorts.stride());
        assertEquals(9306, ClusterConfig.nodeEndpointPort(0, 9300));
        assertEquals(ClusterConfig.nodeEndpointPort(0, 9300), ClusterConfig.nodeEndpointPort(2, 9300));
        final CoreClusteredService two = new CoreClusteredService();
        ClusterConfig.create(com.openexchange.core.cluster.TestAuth.memberEnv(), 2, HOSTS, 9300, CONFIG_ONLY_DIR, two);
        assertEquals("the port create hands the service", 9306, two.nodeEndpointPort());
    }

    /** create hands the service its member id with the port: the service reports it and never reads CLUSTER_NODE. */
    @Test
    public void createHandsTheServiceItsMemberId() {
        final CoreClusteredService s = new CoreClusteredService();
        ClusterConfig.create(com.openexchange.core.cluster.TestAuth.memberEnv(), 2, HOSTS, 9300, CONFIG_ONLY_DIR, s);
        assertEquals("core_member_id is the id create was given", 2, s.memberId());
    }

    /** Co-located members (stride 100) get distinct probe ports, one stride apart, from create. */
    @Test
    public void aSharedHostStrideGivesEachMemberItsOwnProbePort() {
        System.setProperty("cluster.port.stride", "100");
        ClusterPorts.resetStrideForTest();
        for (int id = 0; id < 3; id++) {
            final CoreClusteredService s = new CoreClusteredService();
            ClusterConfig.create(com.openexchange.core.cluster.TestAuth.memberEnv(), id, HOSTS, 9300, CONFIG_ONLY_DIR, s);
            assertEquals(9306 + id * 100, s.nodeEndpointPort());
        }
    }

    /** An agreeing override is accepted; one that disagrees refuses the boot in create, naming both ports. */
    @Test
    public void aConflictingOverrideRefusesTheBoot() {
        System.setProperty("cluster.port.stride", "100");
        ClusterPorts.resetStrideForTest();
        System.setProperty("core.node.port", "9406");
        final CoreClusteredService ok = new CoreClusteredService();
        ClusterConfig.create(com.openexchange.core.cluster.TestAuth.memberEnv(), 1, HOSTS, 9300, CONFIG_ONLY_DIR, ok);
        assertEquals(9406, ok.nodeEndpointPort());

        System.setProperty("core.node.port", "9701");
        try {
            ClusterConfig.create(com.openexchange.core.cluster.TestAuth.memberEnv(), 1, HOSTS, 9300, CONFIG_ONLY_DIR, new CoreClusteredService());
            fail("a disagreeing CORE_NODE_PORT must refuse the boot");
        } catch (final IllegalArgumentException expected) {
            assertEquals("CORE_NODE_PORT=9701 disagrees with the node endpoint port 9406 (port base 9300 + node 1 x stride"
                    + " 100 + 6); unset it, or fix the port base or CLUSTER_PORT_STRIDE", expected.getMessage());
        }
    }

    /** The consensus channel names its term: 1m by default, the setting when set, a bad value refused. */
    @Test
    public void theConsensusChannelTakesTheConfiguredTerm() {
        assertEquals("aeron:udp?term-length=1m", ClusterConfig.create(com.openexchange.core.cluster.TestAuth.memberEnv(), 0, HOSTS, 9300, CONFIG_ONLY_DIR, new CoreClusteredService())
                .consensusModuleContext().consensusChannel());
        System.setProperty("transport.consensus.term.length", "4m");
        assertEquals("aeron:udp?term-length=4m", ClusterConfig.create(com.openexchange.core.cluster.TestAuth.memberEnv(), 0, HOSTS, 9300, CONFIG_ONLY_DIR, new CoreClusteredService())
                .consensusModuleContext().consensusChannel());
        System.setProperty("transport.consensus.term.length", "16mb");
        try {
            ClusterConfig.create(com.openexchange.core.cluster.TestAuth.memberEnv(), 0, HOSTS, 9300, CONFIG_ONLY_DIR, new CoreClusteredService());
            fail("an unparsable term must refuse the boot");
        } catch (final IllegalArgumentException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().startsWith("TRANSPORT_CONSENSUS_TERM_LENGTH '16mb'"));
        }
    }

    private ClusterConfig withThreading(final String value) {
        final var env = com.openexchange.core.cluster.TestAuth.memberEnv();
        return ClusterConfig.create(key -> key.equals("TRANSPORT_DRIVER_THREADING") ? value : env.apply(key),
                0, HOSTS, 9300, CONFIG_ONLY_DIR, new CoreClusteredService());
    }

    @Test
    public void sharedNetworkUsesSharedArchiveAndConflictingSettingsAreRefused() {
        final String property = "transport.driver.threading";
        final String previous = System.getProperty(property);
        try {
            System.setProperty(property, "shared_network");
            final ClusterConfig cfg = withThreading(null);
            assertEquals("SHARED_NETWORK", cfg.mediaDriverContext().threadingMode().name());
            assertEquals("SHARED", cfg.archiveContext().threadingMode().name());
            org.junit.Assert.assertThrows(IllegalArgumentException.class, () -> withThreading("shared"));
            System.clearProperty(property);
            org.junit.Assert.assertThrows(IllegalArgumentException.class, () -> withThreading("invalid"));
        } finally {
            if (previous == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previous);
            }
        }
    }
}
