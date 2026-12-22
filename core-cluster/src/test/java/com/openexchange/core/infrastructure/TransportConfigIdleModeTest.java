// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.BusySpinIdleStrategy;
import org.agrona.concurrent.SleepingMillisIdleStrategy;
import org.junit.After;
import org.junit.Assume;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@code TRANSPORT_IDLE_MODE}, {@code TRANSPORT_DRIVER_MODE} and {@code AERON_DIR}: required, no default; the
 * environment value and the property both set and different are refused with the setting named. Each mode picks its
 * strategy, an unknown one refuses.
 */
public class TransportConfigIdleModeTest {

    private static final String PROP = "transport.idle.mode";

    @After
    public void clear() {
        System.clearProperty(PROP);
    }

    private static String refused(final org.junit.function.ThrowingRunnable read) {
        return assertThrows(IllegalArgumentException.class, read).getMessage();
    }

    @Test
    public void eachModePicksItsStrategy() {
        Assume.assumeTrue("TRANSPORT_IDLE_MODE set in the environment wins over the property",
                System.getenv("TRANSPORT_IDLE_MODE") == null);
        System.setProperty(PROP, "backoff");
        assertEquals(TransportConfig.IdleMode.BACKOFF, TransportConfig.idleMode());
        assertTrue(TransportConfig.idleStrategySupplier().get() instanceof BackoffIdleStrategy);

        System.setProperty(PROP, "busy_spin");
        assertTrue(TransportConfig.idleStrategySupplier().get() instanceof BusySpinIdleStrategy);

        System.setProperty(PROP, "sleep");
        assertEquals(TransportConfig.IdleMode.SLEEP, TransportConfig.idleMode());
        assertTrue(TransportConfig.idleStrategySupplier().get() instanceof SleepingMillisIdleStrategy);
    }

    @Test
    public void theIdleModeIsRequiredAndAgreed() {
        assertEquals("TRANSPORT_IDLE_MODE is required (busy_spin|backoff|sleep)",
                refused(() -> TransportConfig.idleMode(null, null)));
        assertEquals("TRANSPORT_IDLE_MODE is required (busy_spin|backoff|sleep)",
                refused(() -> TransportConfig.idleMode(" ", "")));
        assertEquals(TransportConfig.IdleMode.SLEEP, TransportConfig.idleMode(null, "sleep"));
        assertEquals(TransportConfig.IdleMode.BUSY_SPIN, TransportConfig.idleMode("busy_spin", " busy_spin "));
        assertEquals("TRANSPORT_IDLE_MODE='backoff' and -Dtransport.idle.mode='sleep' disagree; set one",
                refused(() -> TransportConfig.idleMode("backoff", "sleep")));
        assertTrue(refused(() -> TransportConfig.idleMode("yield", null))
                .contains("(expected busy_spin|backoff|sleep)"));
    }

    @Test
    public void theDriverModeIsRequiredAndAgreed() {
        assertEquals("TRANSPORT_DRIVER_MODE is required (external|embedded)",
                refused(() -> TransportConfig.driverMode(null, null)));
        assertEquals(TransportConfig.DriverMode.EXTERNAL, TransportConfig.driverMode("external", null));
        assertEquals(TransportConfig.DriverMode.EMBEDDED, TransportConfig.driverMode(null, "Embedded"));
        assertEquals(TransportConfig.DriverMode.EMBEDDED, TransportConfig.driverMode("embedded", "embedded"));
        assertEquals("TRANSPORT_DRIVER_MODE='embedded' and -Dtransport.driver.mode='external' disagree; set one",
                refused(() -> TransportConfig.driverMode("embedded", "external")));
        assertEquals("Invalid TRANSPORT_DRIVER_MODE/transport.driver.mode 'shared' (expected external|embedded)",
                refused(() -> TransportConfig.driverMode("shared", null)));
    }

    @Test
    public void theDriverDirectoryIsRequiredAndAgreed() {
        assertEquals("AERON_DIR is required (the media driver directory)",
                refused(() -> TransportConfig.aeronDir(null, null)));
        assertEquals("/dev/shm/aeron-core", TransportConfig.aeronDir(" /dev/shm/aeron-core ", null));
        assertEquals("/dev/shm/aeron-core", TransportConfig.aeronDir(null, "/dev/shm/aeron-core"));
        assertEquals("AERON_DIR='/dev/shm/a' and -Daeron.driver.dir='/dev/shm/b' disagree; set one",
                refused(() -> TransportConfig.aeronDir("/dev/shm/a", "/dev/shm/b")));
    }
}
