// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.generated.SessionClass;
import io.aeron.cluster.NanosecondClusterClock;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The cluster time unit from the log on a real three-member cluster ({@code CLUSTER_TIME_UNIT=us} from the test
 * environment, as every member reads it in {@code ClusterConfig}).
 * <ul>
 *   <li>Members bind the unit the log reports: from the first term event on a fresh member, from the snapshot on a
 *       member restarted onto one; every later term event re-checks it. "Bound" is the unit read back from the
 *       service, never "config parsed".</li>
 *   <li>A log of another unit (a nanosecond consensus clock under {@code CLUSTER_TIME_UNIT=us}) halts every member
 *       FATAL with the {@code [CLUSTER-TIME]} text at the first term event, and nothing is applied.</li>
 * </ul>
 * * The process rows (absent, misspelled, {@code ms}, {@code -Daeron.cluster.clock}: exit 78, on an embedded and an
 * external driver) are {@link ClusterTimeUnitBootExternalDriverProcessTest}.
 */
public class ClusterTimeUnitBootClusterTest {

    private static final int PORT_BASE = 45_100;

    private static void awaitBound(final ShadowClusterRig rig, final ShadowClusterRig.Member m) {
        rig.await(() -> m.service.clusterTimeSource() != null, 30_000,
                () -> "member " + m.id + " did not bind the cluster time unit; halts " + m.halts);
    }

    private static void assertBound(final ShadowClusterRig.Member m, final String source) {
        assertEquals("member " + m.id + " source", source, m.service.clusterTimeSource().replaceAll("[0-9]+", "N"));
        assertEquals("member " + m.id + " binds the unit the log reports", TimeUnit.MICROSECONDS,
                m.service.clusterTime().unit());
        assertEquals("member " + m.id + " never halted", "[]", m.halts.toString());
    }

    @Test(timeout = 600_000)
    public void membersBindTheLogsUnitAcrossTermsAndARestartFromASnapshot() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "ctu-bind")) {
            rig.bootAll();
            final ShadowClusterRig.Member leader = rig.awaitLeader(null);
            for (final ShadowClusterRig.Member m : rig.members) {
                awaitBound(rig, m);
                assertBound(m, "term N event");
            }
            final ShadowClusterRig.Client admin = rig.connect(SessionClass.ADMIN, leader);
            rig.adopt(admin);
            rig.snapshotAll();
            rig.forgetAll();
            // a new term: the leader stops; the others re-check the unit at the new term event
            rig.kill(leader);
            final ShadowClusterRig.Member next = rig.awaitLeader(leader);
            assertTrue("a new leader", next != leader);
            // the old leader restarts on its directories: it binds from the snapshot it loads, then follows
            rig.restart(leader);
            awaitBound(rig, leader);
            assertBound(leader, "snapshot");
            rig.awaitReady(leader, 120_000);
            for (final ShadowClusterRig.Member m : rig.members) {
                assertEquals("member " + m.id + " never halted", "[]", m.halts.toString());
                assertEquals(TimeUnit.MICROSECONDS, m.service.clusterTime().unit());
                assertTrue("member " + m.id + " applied the genesis", m.service.engine().configured());
            }
        }
    }

    @Test(timeout = 600_000)
    public void aLogOfAnotherUnitHaltsEveryMemberByName() throws Exception {
        final PrintStream prior = System.err;
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        System.setErr(new PrintStream(new Tee(prior, err), true, StandardCharsets.UTF_8));
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE + 400, "ctu-nanos")) {
            for (final ShadowClusterRig.Member m : rig.members) {
                // a consensus module stamping nanoseconds under CLUSTER_TIME_UNIT=us (the property is refused at boot,
                // so the context is set directly: the shape of a member built with another clock)
                m.afterConfig = mm -> mm.cfg.consensusModuleContext().clusterClock(new NanosecondClusterClock());
            }
            rig.bootAll();
            for (final ShadowClusterRig.Member m : rig.members) {
                rig.await(() -> !m.halts.isEmpty(), 60_000, () -> "member " + m.id + " did not halt; bound "
                        + m.service.clusterTimeSource());
            }
            final String text = err.toString(StandardCharsets.UTF_8);
            for (final ShadowClusterRig.Member m : rig.members) {
                assertNull("member " + m.id + " bound nothing", m.service.clusterTime());
                assertEquals("member " + m.id + " applied nothing", 0, m.service.engine().accountCount());
                assertTrue("member " + m.id + " ran the FATAL seam: " + m.halts, m.halts.size() >= 1);
            }
            assertTrue("the halt names both units: " + text, text.contains("FATAL [CLUSTER-TIME] log unit NANOSECONDS"
                    + " != configured MICROSECONDS (CLUSTER_TIME_UNIT=us) (term "));
        } finally {
            System.setErr(prior);
        }
    }

    /** Writes to two streams. */
    private static final class Tee extends OutputStream {
        private final OutputStream a;
        private final OutputStream b;

        Tee(final OutputStream a, final OutputStream b) {
            this.a = a;
            this.b = b;
        }

        @Override
        public void write(final int c) throws java.io.IOException {
            a.write(c);
            synchronized (b) {
                b.write(c);
            }
        }

        @Override
        public void write(final byte[] buf, final int off, final int len) throws java.io.IOException {
            a.write(buf, off, len);
            synchronized (b) {
                b.write(buf, off, len);
            }
        }
    }
}
