// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;

public class BridgeConfigTest {

    private static final String STRIDE = "cluster.port.stride";
    private final String strideBefore = System.getProperty(STRIDE);

    /** The build runs every test with a stride of 0 (members on several hosts); this one is about members on one host. */
    @Before
    public void membersOnOneHost() {
        System.setProperty(STRIDE, "100");
    }

    @After
    public void putTheStrideBack() {
        if (strideBefore == null) {
            System.clearProperty(STRIDE);
        } else {
            System.setProperty(STRIDE, strideBefore);
        }
    }

    /** Member n listens for clients at base + 100 n + 2; a space after a comma in the address list is dropped. */
    @Test
    public void theIngressEndpointsNameEveryMemberWithItsClientPort() {
        final BridgeConfig config = new BridgeConfig(List.of("10.0.0.1", " 10.0.0.2", "10.0.0.3"), 9300,
                "127.0.0.1:9394", "127.0.0.1");
        assertEquals("0=10.0.0.1:9302,1=10.0.0.2:9402,2=10.0.0.3:9502", config.ingressEndpoints());
    }
}
