// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.time.ClusterTimeUnitSetting;
import com.openexchange.core.infrastructure.generated.SessionClass;
import io.aeron.cluster.codecs.CloseReason;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * R1.6 on the core service: the member halts FATAL (the exit-1 seam, once), names the reason and applies nothing more
 * when the cluster time unit is missing or wrong: any entry kind before the bind (session open, close, message,
 * timer), a later term event of another unit than the configured or the bound one, a term event of a unit that is not
 * a cluster time unit, and a snapshot of another unit than the configured one (through {@code onStart}). Every halt
 * leaves the {@code cluster-time-unit} readiness reason, also after the callback latch; the unit that was bound stays
 * bound.
 */
public class ClusterTimeHaltTest {

    private static final String BEFORE_BIND = " before the cluster time unit was bound (no snapshot and no term event)";

    /** {@code CLUSTER_TIME_UNIT=ms}, as ClusterConfig parses it. */
    private static ClusterTimeUnitSetting configuredMs() {
        return ClusterTimeUnitSetting.from(k -> ClusterTimeUnitSetting.ENV.equals(k) ? "ms" : null, k -> null);
    }

    /** An unbound service on the stub cluster; {@code configured} null = no ClusterConfig cross-check. */
    private static final class Node {
        final ServiceEgressRig rig = new ServiceEgressRig(false);
        final AtomicInteger failFast = new AtomicInteger();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();

        Node(final ClusterTimeUnitSetting configured) {
            rig.service.failFast = failFast::incrementAndGet;
            // past onStart: the readiness reports its reasons from here on (before, every reason reads "starting")
            ((NodeReadiness) ApplierParityRig.read(rig.service, CoreClusteredService.class, "readiness")).started();
            if (configured != null) {
                rig.service.clusterTimeUnit(configured);
            }
        }

        void term(final long term, final TimeUnit unit) {
            rig.service.onNewLeadershipTermEvent(term, rig.position, rig.now, 0, 0, 7, unit, 0);
        }

        /** Runs {@code r} with stderr captured; returns the halt it threw. */
        IllegalStateException halt(final Runnable r) {
            final PrintStream prior = System.err;
            System.setErr(new PrintStream(err, true, StandardCharsets.UTF_8));
            try {
                return assertThrows(IllegalStateException.class, r::run);
            } finally {
                System.setErr(prior);
            }
        }

        String readiness() {
            final NodeReadiness r = (NodeReadiness) ApplierParityRig.read(rig.service, CoreClusteredService.class,
                    "readiness");
            assertFalse("a halted member is not ready", r.ready());
            return r.describe();
        }

        /** The halt latched: one FATAL seam run and line, the named reason, and the next entry is refused. */
        void assertHalted(final String what, final IllegalStateException halt) {
            assertEquals(what + ": the FATAL seam ran once", 1, failFast.get());
            final String stderr = err.toString(StandardCharsets.UTF_8);
            assertTrue(what + ": the FATAL line: " + stderr, stderr.contains("FATAL " + halt.getMessage()));
            assertTrue(what + ": readiness names the reason: " + readiness(), readiness().contains("cluster-time-unit"));
            final long accounts = rig.engine().accountCount();
            final IllegalStateException next = assertThrows(IllegalStateException.class,
                    () -> rig.service.onTimerEvent(CoreLogApplier.SWEEP_TIMER_BASE, rig.now));
            assertTrue(next.getMessage(), next.getMessage().contains("Application callback already failed"));
            assertEquals(what + ": nothing applied after the halt", accounts, rig.engine().accountCount());
            assertEquals(what + ": still one FATAL seam run", 1, failFast.get());
            assertTrue(what + ": the reason survives the latch: " + readiness(), readiness().contains("cluster-time-unit"));
        }
    }

    @Test
    public void aSessionOpenBeforeTheBindHalts() {
        final Node n = new Node(configuredMs());
        final IllegalStateException e = n.halt(() -> n.rig.open(5, SessionClass.ADMIN));
        assertEquals("[CLUSTER-TIME] session open" + BEFORE_BIND, e.getMessage());
        assertNull("nothing bound", n.rig.service.clusterTime());
        n.assertHalted("session open before the bind", e);
    }

    @Test
    public void aSessionMessageBeforeTheBindHalts() {
        final Node n = new Node(configuredMs());
        final ServiceEgressRig.RecSession s = new ServiceEgressRig.RecSession(5, new byte[0]);
        final IllegalStateException e = n.halt(() -> n.rig.send(s, n.rig.enc.register(1, SessionClass.ADMIN)));
        assertEquals("[CLUSTER-TIME] session message" + BEFORE_BIND, e.getMessage());
        n.assertHalted("session message before the bind", e);
    }

    @Test
    public void aSessionCloseBeforeTheBindHalts() {
        final Node n = new Node(configuredMs());
        final ServiceEgressRig.RecSession s = new ServiceEgressRig.RecSession(5, new byte[0]);
        final IllegalStateException e = n.halt(() -> n.rig.service.onSessionClose(s, n.rig.now, CloseReason.CLIENT_ACTION));
        assertEquals("[CLUSTER-TIME] session close" + BEFORE_BIND, e.getMessage());
        n.assertHalted("session close before the bind", e);
    }

    @Test
    public void aTimerBeforeTheBindHalts() {
        final Node n = new Node(configuredMs());
        final IllegalStateException e = n.halt(() -> n.rig.service.onTimerEvent(CoreLogApplier.SWEEP_TIMER_BASE, n.rig.now));
        assertEquals("[CLUSTER-TIME] timer event" + BEFORE_BIND, e.getMessage());
        n.assertHalted("timer before the bind", e);
    }

    @Test
    public void theFirstTermEventBindsAndALaterOneOfAnotherUnitHaltsAgainstTheConfiguredUnit() {
        final Node n = new Node(configuredMs());
        n.term(1, TimeUnit.MILLISECONDS);
        assertEquals("term 1 event", n.rig.service.clusterTimeSource());
        assertEquals(TimeUnit.MILLISECONDS, n.rig.service.clusterTime().unit());
        n.rig.open(5, SessionClass.ADMIN); // applied after the bind
        assertEquals(0, n.failFast.get());
        final IllegalStateException e = n.halt(() -> n.term(2, TimeUnit.MICROSECONDS));
        assertEquals("[CLUSTER-TIME] log unit MICROSECONDS != configured MILLISECONDS (CLUSTER_TIME_UNIT=ms) (term 2"
                + " event)", e.getMessage());
        assertEquals("the bound unit is kept", TimeUnit.MILLISECONDS, n.rig.service.clusterTime().unit());
        n.assertHalted("term event of another unit than the configured one", e);
    }

    @Test
    public void aLaterTermEventOfAnotherUnitHaltsAgainstTheBoundUnit() {
        final Node n = new Node(null); // no configured unit: the bound one is the reference
        n.term(1, TimeUnit.MILLISECONDS);
        final IllegalStateException e = n.halt(() -> n.term(2, TimeUnit.MICROSECONDS));
        assertEquals("[CLUSTER-TIME] log unit MICROSECONDS != bound MILLISECONDS (term 2 event)", e.getMessage());
        n.assertHalted("term event against the bound unit", e);
    }

    @Test
    public void aTermEventOfAUnitThatIsNotAClusterTimeUnitHalts() {
        final Node n = new Node(null);
        final IllegalStateException e = n.halt(() -> n.term(1, TimeUnit.NANOSECONDS));
        assertEquals("[CLUSTER-TIME] cluster time unit NANOSECONDS is not supported: only MILLISECONDS or"
                + " MICROSECONDS (term 1 event)", e.getMessage());
        assertNull("nothing bound", n.rig.service.clusterTime());
        n.assertHalted("a nanosecond term event", e);
    }

    @Test
    public void aSnapshotOfAnotherUnitThanTheConfiguredOneHaltsInOnStartBeforeTheImageIsRead() throws Exception {
        final Node n = new Node(configuredMs());
        n.rig.cluster.unit = TimeUnit.MICROSECONDS; // the container read MICROSECONDS from the snapshot
        // a non-null image that is never read: the bind comes before the image is polled
        final io.aeron.Image image = (io.aeron.Image) unsafe().allocateInstance(io.aeron.Image.class);
        final IllegalStateException e = n.halt(() -> n.rig.service.onStart(n.rig.cluster, image));
        assertEquals("[CLUSTER-TIME] log unit MICROSECONDS != configured MILLISECONDS (CLUSTER_TIME_UNIT=ms)"
                + " (snapshot)", e.getMessage());
        assertNull("nothing bound", n.rig.service.clusterTime());
        assertEquals(1, n.failFast.get());
        assertEquals("nothing restored", 0, n.rig.engine().accountCount());
    }

    /** Control of the row above: the same onStart with the configured unit binds from the snapshot and reads it. */
    @Test
    public void aSnapshotOfTheConfiguredUnitBindsFromTheSnapshot() throws Exception {
        final Node n = new Node(configuredMs());
        final io.aeron.Image image = (io.aeron.Image) unsafe().allocateInstance(io.aeron.Image.class);
        // past the bind the uninitialised image is polled and throws: the bind itself succeeded
        assertThrows(RuntimeException.class, () -> n.rig.service.onStart(n.rig.cluster, image));
        assertEquals("snapshot", n.rig.service.clusterTimeSource());
        assertEquals(TimeUnit.MILLISECONDS, n.rig.service.clusterTime().unit());
    }

    private static sun.misc.Unsafe unsafe() throws ReflectiveOperationException {
        final java.lang.reflect.Field f = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
        f.setAccessible(true);
        return (sun.misc.Unsafe) f.get(null);
    }
}
