// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/** The strict reader of CLUSTER_NODE and CLUSTER_ADDRESSES: no default, no silent pick between env and property. */
public class ClusterMembershipTest {

    private static ClusterMembership read(final Map<String, String> env, final Map<String, String> props) {
        return ClusterMembership.from(env::get, props::get);
    }

    private static Map<String, String> map(final String... kv) {
        final Map<String, String> m = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    private static String refusal(final Map<String, String> env, final Map<String, String> props) {
        try {
            read(env, props);
        } catch (final IllegalArgumentException e) {
            return e.getMessage();
        }
        fail("expected a refusal");
        return null;
    }

    @Test
    public void theEnvironmentGivesTheIdAndTheHosts() {
        final ClusterMembership m = read(map("CLUSTER_NODE", "1", "CLUSTER_ADDRESSES", "10.0.0.1, 10.0.0.2,10.0.0.3"), map());
        assertEquals(1, m.nodeId());
        assertEquals(List.of("10.0.0.1", "10.0.0.2", "10.0.0.3"), m.hosts());
    }

    @Test
    public void thePropertiesAloneAreAccepted() {
        final ClusterMembership m = read(map(), map("node.id", "0", "cluster.addresses", "localhost"));
        assertEquals(0, m.nodeId());
        assertEquals(List.of("localhost"), m.hosts());
    }

    @Test
    public void anAgreeingEnvAndPropertyAreAccepted() {
        assertEquals(2, read(map("CLUSTER_NODE", "2", "CLUSTER_ADDRESSES", "a,b,c"), map("node.id", " 2 ")).nodeId());
    }

    @Test
    public void aMissingNodeIsRefusedNotDefaulted() {
        assertEquals("CLUSTER_NODE is required (this member's id)", refusal(map("CLUSTER_ADDRESSES", "localhost"), map()));
        assertEquals("CLUSTER_NODE is required (this member's id)",
                refusal(map("CLUSTER_ADDRESSES", "localhost", "CLUSTER_NODE", " "), map()));
    }

    @Test
    public void missingAddressesAreRefusedNotDefaulted() {
        assertEquals("CLUSTER_ADDRESSES is required (one host per member)", refusal(map("CLUSTER_NODE", "0"), map()));
    }

    @Test
    public void anEnvAndPropertyThatDisagreeAreRefused() {
        assertEquals("CLUSTER_NODE='0' and -Dnode.id='1' disagree; set one",
                refusal(map("CLUSTER_NODE", "0", "CLUSTER_ADDRESSES", "a,b"), map("node.id", "1")));
        assertEquals("CLUSTER_ADDRESSES='a,b' and -Dcluster.addresses='a,c' disagree; set one",
                refusal(map("CLUSTER_NODE", "0", "CLUSTER_ADDRESSES", "a,b"), map("cluster.addresses", "a,c")));
    }

    @Test
    public void aNodeThatIsNotAMemberIdIsRefused() {
        assertEquals("CLUSTER_NODE 'x' is not a member id (a non-negative integer)",
                refusal(map("CLUSTER_NODE", "x", "CLUSTER_ADDRESSES", "a"), map()));
        assertEquals("CLUSTER_NODE '-1' is not a member id (a non-negative integer)",
                refusal(map("CLUSTER_NODE", "-1", "CLUSTER_ADDRESSES", "a"), map()));
        assertEquals("CLUSTER_NODE 3 names no member: CLUSTER_ADDRESSES lists 3 hosts",
                refusal(map("CLUSTER_NODE", "3", "CLUSTER_ADDRESSES", "a,b,c"), map()));
        assertEquals("CLUSTER_NODE 1 names no member: CLUSTER_ADDRESSES lists 1 host",
                refusal(map("CLUSTER_NODE", "1", "CLUSTER_ADDRESSES", "a"), map()));
    }

    @Test
    public void anEmptyHostEntryIsRefused() {
        assertEquals("CLUSTER_ADDRESSES has an empty entry: 'a,,c'",
                refusal(map("CLUSTER_NODE", "0", "CLUSTER_ADDRESSES", "a,,c"), map()));
    }
}
