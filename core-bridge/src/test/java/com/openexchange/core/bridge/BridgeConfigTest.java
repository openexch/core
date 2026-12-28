// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

public class BridgeConfigTest {

    /**
     * Member n listens for clients at base + 100 n + 2; a space after a comma in the address list is dropped. In a JVM of its
     * own: this one is about members on one host, the build runs every test with a stride of 0 (members on several hosts),
     * and a process reads its stride once.
     */
    @Test
    public void theIngressEndpointsNameEveryMemberWithItsClientPort() throws Exception {
        final ProcessBuilder builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Dcluster.port.stride=100", "-cp", System.getProperty("java.class.path"), OnOneHost.class.getName())
                .redirectErrorStream(true);
        builder.environment().remove("CLUSTER_PORT_STRIDE");
        final Process p = builder.start();
        try {
            final String said = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertTrue("the child JVM did not end", p.waitFor(60, TimeUnit.SECONDS));
            assertEquals(said, 0, p.exitValue());
            assertEquals("0=10.0.0.1:9302,1=10.0.0.2:9402,2=10.0.0.3:9502", said.strip());
        } finally {
            p.destroyForcibly();
        }
    }

    /** Prints the endpoints of three members. */
    public static final class OnOneHost {

        private OnOneHost() {
        }

        public static void main(final String[] args) {
            System.out.println(new BridgeConfig(List.of("10.0.0.1", " 10.0.0.2", "10.0.0.3"), 9300, "127.0.0.1:9394", "127.0.0.1")
                    .ingressEndpoints());
        }
    }
}
