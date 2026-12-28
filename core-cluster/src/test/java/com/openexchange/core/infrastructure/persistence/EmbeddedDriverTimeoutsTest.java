// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/**
 * The embedded driver's client liveness and publication unblock timeouts are required settings, no default
 * ({@code TRANSPORT_DRIVER_CLIENT_LIVENESS_MS}, {@code TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS}): the boot guard parses
 * and range-checks them before any driver starts, and refuses an unblock timeout at or below the liveness (Aeron's own
 * rule, which would otherwise fail later inside the driver launch).
 */
public class EmbeddedDriverTimeoutsTest {

    /** The embedded driver's two client timeouts at their test values (required, no default), then {@code pairs}. */
    private static Function<String, String> env(final String... pairs) {
        final Map<String, String> m = new HashMap<>();
        m.put("TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "5000");
        m.put("TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS", "10000");
        for (int i = 0; i < pairs.length; i += 2) {
            m.put(pairs[i], pairs[i + 1]);
        }
        return m::get;
    }

    /** A kernel that grants every buffer in full. */
    private record FakeKernel(long rmemMax, long wmemMax) implements com.openexchange.cluster.SocketBufferProbe.Kernel {
        @Override
        public long grantedRcvbuf(final long requested) {
            return Math.min(requested, rmemMax);
        }

        @Override
        public long grantedSndbuf(final long requested) {
            return Math.min(requested, wmemMax);
        }

        @Override
        public String sysctl(final String name) {
            return Long.toString(com.openexchange.cluster.SocketBufferProbe.RMEM_MAX.equals(name) ? rmemMax : wmemMax);
        }
    }

    private static String refusal(final Function<String, String> env) {
        return assertThrows(StandbySnapshotBootGuard.Refused.class,
                () -> StubModeBootGuard.enforceTransport(env, new FakeKernel(1L << 30, 1L << 30))).getMessage();
    }

    /** The consensus term is parsed under the same guard: a bad value exits with the guard prefix before any driver. */
    @Test
    public void theBootGuardRefusesABadConsensusTerm() {
        assertEquals("CORE BOOT GUARD: TRANSPORT_CONSENSUS_TERM_LENGTH 'one' is not a size (expected <n>, <n>k, <n>m or"
                + " <n>g)", refusal(env("TRANSPORT_CONSENSUS_TERM_LENGTH", "one")));
        assertEquals("CORE BOOT GUARD: TRANSPORT_CONSENSUS_TERM_LENGTH 32k outside [64k, 1g]",
                refusal(env("TRANSPORT_CONSENSUS_TERM_LENGTH", "32k")));
    }

    @Test
    public void theBootGuardRefusesAClientLivenessOutsideItsRange() {
        assertEquals("CORE BOOT GUARD: TRANSPORT_DRIVER_CLIENT_LIVENESS_MS must be 1000..600000 ms: 500",
                refusal(env("TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "500")));
        assertEquals("CORE BOOT GUARD: TRANSPORT_DRIVER_CLIENT_LIVENESS_MS is not an integer: 5s",
                refusal(env("TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "5s")));
    }

    @Test
    public void theBootGuardRefusesAnUnblockTimeoutNotAboveTheClientLiveness() {
        assertEquals("CORE BOOT GUARD: TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS 10000 must exceed"
                        + " TRANSPORT_DRIVER_CLIENT_LIVENESS_MS 12000 (Aeron refuses the driver otherwise)",
                refusal(env("TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "12000")));
        assertEquals("CORE BOOT GUARD: TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS must be 2000..1200000 ms: 1200001",
                refusal(env("TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS", "1200001")));
    }

    @Test
    public void anUnsetTimeoutIsRefused() {
        final Map<String, String> m = new HashMap<>();
        m.put("TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS", "10000");
        assertEquals("CORE BOOT GUARD: TRANSPORT_DRIVER_CLIENT_LIVENESS_MS is required: 1000..600000 ms",
                refusal(m::get));
        m.clear();
        m.put("TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "5000");
        assertEquals("CORE BOOT GUARD: TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS is required: 2000..1200000 ms",
                refusal(m::get));
        final StubModeBootGuard.Transport t = StubModeBootGuard.enforceTransport(env(), new FakeKernel(1L << 30, 1L << 30));
        assertEquals(new com.openexchange.core.infrastructure.TransportConfig.DriverTimeouts(5_000, 10_000),
                t.driverTimeouts());
    }

    @Test
    public void theSettingsReachTheEmbeddedDriverContext() {
        final StubModeBootGuard.Transport t = StubModeBootGuard.enforceTransport(env(
                "TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "15000", "TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS", "20000"),
                new FakeKernel(1L << 30, 1L << 30));
        final io.aeron.driver.MediaDriver.Context context = AeronCluster.embeddedDriverTimeouts(
                new io.aeron.driver.MediaDriver.Context(), t.driverTimeouts());
        assertEquals(15_000_000_000L, context.clientLivenessTimeoutNs());
        assertEquals(20_000_000_000L, context.publicationUnblockTimeoutNs());
        // at the limits
        assertEquals(1_000L, com.openexchange.core.infrastructure.TransportConfig.DriverTimeouts.parse(env(
                "TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "1000")).clientLivenessMs());
        assertEquals(600_000L, com.openexchange.core.infrastructure.TransportConfig.DriverTimeouts.parse(env(
                "TRANSPORT_DRIVER_CLIENT_LIVENESS_MS", "600000", "TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS",
                "1200000")).clientLivenessMs());
    }

    /** The untethered lines of the driver.properties that an external media driver is started with. */
    private static final String EXTERNAL_DRIVER = """
            aeron.untethered.window.limit.timeout=100ms
            aeron.untethered.resting.timeout=100ms
            """;

    /** The embedded and the external driver treat a slow untethered reader alike. */
    @Test
    public void theEmbeddedDriverLetsAnUntetheredReaderGoAsSoonAsAnExternalOne() throws Exception {
        final java.util.Properties external = new java.util.Properties();
        external.load(new java.io.StringReader(EXTERNAL_DRIVER));
        final java.util.List<String> host = java.util.List.of("localhost");
        final io.aeron.driver.MediaDriver.Context embedded = ClusterConfig.create(
                com.openexchange.core.cluster.TestAuth.memberEnv(), 0, host, host, 9000,
                new java.io.File(System.getProperty("java.io.tmpdir"), "embedded-driver-timeouts"), null).mediaDriverContext();
        assertEquals(nanos(external, "aeron.untethered.window.limit.timeout"), embedded.untetheredWindowLimitTimeoutNs());
        assertEquals(nanos(external, "aeron.untethered.resting.timeout"), embedded.untetheredRestingTimeoutNs());
    }

    private static long nanos(final java.util.Properties properties, final String name) {
        return org.agrona.SystemUtil.parseDuration(name, properties.getProperty(name));
    }
}
