// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.member.MemberProbe;
import com.openexchange.cluster.member.ShadowRestore;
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
 * timer), a bind with no configured unit, a later term event of another unit than the configured one, a term event
 * of a unit that is not a cluster time unit, a snapshot of another unit than the configured one (through
 * {@code onStart}), a shadow tail's term event of another unit, and a snapshot image whose unit byte is not the bound
 * unit. Every halt leaves the {@code cluster-time-unit} readiness reason, also after the callback latch; the unit that
 * was bound stays bound.
 */
public class ClusterTimeHaltTest {

    private static final String BEFORE_BIND = " before the cluster time unit was bound (no snapshot and no term event)";

    /** {@code CLUSTER_TIME_UNIT=us}, as ClusterConfig parses it. */
    private static ClusterTimeUnitSetting configured() {
        return com.openexchange.core.TestClusterTime.configured();
    }

    /** An unbound service on the stub cluster; {@code configured} null = built without ClusterConfig. */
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
        final Node n = new Node(configured());
        final IllegalStateException e = n.halt(() -> n.rig.open(5, SessionClass.ADMIN));
        assertEquals("[CLUSTER-TIME] session open" + BEFORE_BIND, e.getMessage());
        assertNull("nothing bound", n.rig.service.clusterTime());
        n.assertHalted("session open before the bind", e);
    }

    @Test
    public void aSessionMessageBeforeTheBindHalts() {
        final Node n = new Node(configured());
        final ServiceEgressRig.RecSession s = new ServiceEgressRig.RecSession(5, new byte[0]);
        final IllegalStateException e = n.halt(() -> n.rig.send(s, n.rig.enc.register(1, SessionClass.ADMIN)));
        assertEquals("[CLUSTER-TIME] session message" + BEFORE_BIND, e.getMessage());
        n.assertHalted("session message before the bind", e);
    }

    @Test
    public void aSessionCloseBeforeTheBindHalts() {
        final Node n = new Node(configured());
        final ServiceEgressRig.RecSession s = new ServiceEgressRig.RecSession(5, new byte[0]);
        final IllegalStateException e = n.halt(() -> n.rig.service.onSessionClose(s, n.rig.now, CloseReason.CLIENT_ACTION));
        assertEquals("[CLUSTER-TIME] session close" + BEFORE_BIND, e.getMessage());
        n.assertHalted("session close before the bind", e);
    }

    @Test
    public void aTimerBeforeTheBindHalts() {
        final Node n = new Node(configured());
        final IllegalStateException e = n.halt(() -> n.rig.service.onTimerEvent(CoreLogApplier.SWEEP_TIMER_BASE, n.rig.now));
        assertEquals("[CLUSTER-TIME] timer event" + BEFORE_BIND, e.getMessage());
        n.assertHalted("timer before the bind", e);
    }

    @Test
    public void theFirstTermEventBindsAndALaterOneOfAnotherUnitHaltsAgainstTheConfiguredUnit() {
        final Node n = new Node(configured());
        n.term(1, TimeUnit.MICROSECONDS);
        assertEquals("term 1 event", n.rig.service.clusterTimeSource());
        assertEquals(TimeUnit.MICROSECONDS, n.rig.service.clusterTime().unit());
        n.rig.open(5, SessionClass.ADMIN); // applied after the bind
        assertEquals(0, n.failFast.get());
        final IllegalStateException e = n.halt(() -> n.term(2, TimeUnit.MILLISECONDS));
        assertEquals("[CLUSTER-TIME] log unit MILLISECONDS != configured MICROSECONDS (CLUSTER_TIME_UNIT=us) (term 2"
                + " event)", e.getMessage());
        assertEquals("the bound unit is kept", TimeUnit.MICROSECONDS, n.rig.service.clusterTime().unit());
        n.assertHalted("term event of another unit than the configured one", e);
    }

    /** A service nobody configured (no ClusterConfig) binds nothing: even the one unit this build runs halts. */
    @Test
    public void aBindWithNoConfiguredUnitHalts() {
        final Node n = new Node(null);
        final IllegalStateException e = n.halt(() -> n.term(1, TimeUnit.MICROSECONDS));
        assertEquals("[CLUSTER-TIME] log unit MICROSECONDS reported with no configured unit (CLUSTER_TIME_UNIT was"
                + " never applied to this service) (term 1 event)", e.getMessage());
        assertNull("nothing bound", n.rig.service.clusterTime());
        n.assertHalted("a bind with no configured unit", e);
    }

    @Test
    public void aTermEventOfAUnitThatIsNotAClusterTimeUnitHalts() {
        final Node n = new Node(configured());
        final IllegalStateException e = n.halt(() -> n.term(1, TimeUnit.NANOSECONDS));
        assertEquals("[CLUSTER-TIME] log unit NANOSECONDS != configured MICROSECONDS (CLUSTER_TIME_UNIT=us) (term 1"
                + " event)", e.getMessage());
        assertNull("nothing bound", n.rig.service.clusterTime());
        n.assertHalted("a nanosecond term event", e);
    }

    @Test
    public void aSnapshotOfAnotherUnitThanTheConfiguredOneHaltsInOnStartBeforeTheImageIsRead() throws Exception {
        final Node n = new Node(configured());
        n.rig.cluster.unit = TimeUnit.MILLISECONDS; // the container read MILLISECONDS from the snapshot
        // a non-null image that is never read: the bind comes before the image is polled
        final io.aeron.Image image = (io.aeron.Image) unsafe().allocateInstance(io.aeron.Image.class);
        n.rig.cluster.aeron = (io.aeron.Aeron) unsafe().allocateInstance(io.aeron.Aeron.class); // no invoker
        final IllegalStateException e = n.halt(() -> n.rig.service.onStart(n.rig.cluster, image));
        assertEquals("[CLUSTER-TIME] log unit MILLISECONDS != configured MICROSECONDS (CLUSTER_TIME_UNIT=us)"
                + " (snapshot)", e.getMessage());
        assertNull("nothing bound", n.rig.service.clusterTime());
        assertEquals(1, n.failFast.get());
        assertEquals("nothing restored", 0, n.rig.engine().accountCount());
    }

    /** Control of the row above: the same onStart with the configured unit binds from the snapshot and reads it. */
    @Test
    public void aSnapshotOfTheConfiguredUnitBindsFromTheSnapshot() throws Exception {
        final Node n = new Node(configured());
        final io.aeron.Image image = (io.aeron.Image) unsafe().allocateInstance(io.aeron.Image.class);
        n.rig.cluster.aeron = (io.aeron.Aeron) unsafe().allocateInstance(io.aeron.Aeron.class); // no invoker
        // past the bind the uninitialised image is polled and throws: the bind itself succeeded
        assertThrows(RuntimeException.class, () -> n.rig.service.onStart(n.rig.cluster, image));
        assertEquals("snapshot", n.rig.service.clusterTimeSource());
        assertEquals(TimeUnit.MICROSECONDS, n.rig.service.clusterTime().unit());
    }

    /**
     * A member restored from a stub replays the log tail from its shadow through {@code ShadowRestore}'s listener. A
     * term event in that tail whose unit is not the configured one halts the member by name ({@code cluster-time-unit},
     * the FATAL seam once), through the reader's stop and the restore's failure path, and is never counted as a failed
     * apply ({@code application-callback-failed}). The term event of the configured unit passes (the control).
     */
    @Test
    public void aShadowTailTermEventOfAnotherUnitHaltsByNameNotAsAFailedCallback() {
        final Node n = new Node(configured());
        n.term(1, TimeUnit.MICROSECONDS); // what the snapshot bind does before a stub restore replays its tail
        final CoreLogApplier applier = (CoreLogApplier) ApplierParityRig.read(n.rig.service, CoreClusteredService.class,
                "applier");
        final ShadowRestore restore = new ShadowRestore(
                new ShadowRestore.Inputs(new java.io.File("."), new io.aeron.archive.client.AeronArchive.Context(), 0, 0),
                CoreMemberShadowEngine.INSTANCE, new CoreRestorableEngine(applier,
                version -> NoopCoreEventSink.INSTANCE, OrderJournalRestoreRule.withoutJournal(),
                CoreRestorableEngine.MoneyJournalCheck.NOT_JOURNALED,
                ServiceProbe.noJournals(), () -> { }),
                SnapshotModeSettings.defaults(), new SnapshotModeCounters(),
                new com.openexchange.cluster.shadow.ShadowCounters(), new com.openexchange.cluster.shadow.ShadowVerdicts(),
                ShadowFaults.testing(), term -> { }, text -> { },
                ShadowRestore.StartupPull.disabled())
                .clusterTimeUnit(n.rig.service::bindClusterTime);
        final long[] term = {1};
        final com.openexchange.cluster.log.ClusterLogListener tail = MemberProbe.tailListener(restore, term, new long[]{0});
        final int appVersion = CoreMemberCompat.own().appVersion();
        tail.onNewLeadershipTermEvent(2, n.rig.position, n.rig.now, 0, 0, 7, TimeUnit.MICROSECONDS, appVersion);
        assertEquals("the configured unit passes", 2, term[0]);
        assertEquals(0, n.failFast.get());

        final IllegalStateException e = n.halt(() -> {
            final RuntimeException thrown;
            try {
                tail.onNewLeadershipTermEvent(3, n.rig.position, n.rig.now, 0, 0, 7, TimeUnit.MILLISECONDS, appVersion);
                throw new AssertionError("the term event of another unit passed");
            } catch (final RuntimeException failure) {
                thrown = failure;
            }
            // as the kit reader stops on a listener failure, and the tail and the service's restore handle the stop
            final RuntimeException stopped = MemberProbe.tailStopped(restore, new com.openexchange.cluster.log
                    .ClusterLogReaderStoppedException(new com.openexchange.cluster.log.ReaderStop(
                    com.openexchange.cluster.log.ReaderStop.Reason.LISTENER_FAILED, n.rig.position, -1, thrown)));
            throw n.rig.service.restoreFailed(stopped, 4_096);
        });
        assertTrue("a cluster time halt, not a restore halt: " + e, e instanceof ClusterTimeHalt);
        assertEquals("[CLUSTER-TIME] log unit MILLISECONDS != configured MICROSECONDS (CLUSTER_TIME_UNIT=us) (shadow"
                + " tail term 3 event)", e.getMessage());
        assertEquals("the bound unit is kept", TimeUnit.MICROSECONDS, n.rig.service.clusterTime().unit());
        n.assertHalted("a shadow tail term event of another unit", e);
    }

    /**
     * A snapshot image whose unit byte is not the bound unit (a shadow image or a full image of another unit, which
     * Aeron's own snapshot marker does not cover) is refused before any state is applied and halts the member by name.
     * Control: the same image restores into an engine bound to its unit.
     */
    @Test
    public void anImageOfAnotherUnitIsRefusedByNameBeforeAnyStateIsApplied() {
        final com.openexchange.core.application.engine.CoreEngine ms = new com.openexchange.core.application.engine
                .CoreEngine(com.openexchange.cluster.time.ClusterTime.of(TimeUnit.MILLISECONDS));
        ms.setEventSink(NoopCoreEventSink.INSTANCE);
        com.openexchange.core.determinism.V3Genesis.boot(ms, 1_000L);
        ms.applyCommand(com.openexchange.core.application.engine.CoreEngine.CMD_DEPOSIT, deposit(), 2_000L);
        final org.agrona.ExpandableArrayBuffer image = new org.agrona.ExpandableArrayBuffer(4_096);
        final int length = CoreLogApplier.encode(ms, image, new com.openexchange.cluster.SnapshotEnvelope());

        final CoreLogApplier same = new CoreLogApplier(() -> { });
        same.bindClusterTime(TimeUnit.MILLISECONDS, "test");
        same.restore(image, length);
        assertEquals("control: the image restores into an engine of its unit", 1, same.engine().accountCount());

        final Node n = new Node(configured());
        n.rig.service.bindClusterTime(TimeUnit.MICROSECONDS, "snapshot"); // what onStart does before the image is read
        final IllegalStateException e = n.halt(() -> n.rig.service.restoreFromImage(image, length));
        assertEquals("[CLUSTER-TIME] snapshot image unit MILLISECONDS != bound MICROSECONDS", e.getMessage());
        assertEquals("nothing restored", 0, n.rig.engine().accountCount());
        assertTrue("no CoreConfig restored", !n.rig.engine().configured());
        n.assertHalted("an image of another unit", e);
    }

    private static com.openexchange.core.domain.commands.DepositCommand deposit() {
        final com.openexchange.core.domain.commands.DepositCommand d = new com.openexchange.core.domain.commands
                .DepositCommand();
        d.setUserId(7);
        d.setAssetId(0);
        d.setAmount(100);
        return d;
    }

    private static sun.misc.Unsafe unsafe() throws ReflectiveOperationException {
        final java.lang.reflect.Field f = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
        f.setAccessible(true);
        return (sun.misc.Unsafe) f.get(null);
    }
}
