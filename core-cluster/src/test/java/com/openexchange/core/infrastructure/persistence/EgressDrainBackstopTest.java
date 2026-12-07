// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.publisher.SessionEgressQueue;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredServiceContainer;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.NoOpIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The egress drain backstop is armed only while some session queue still holds frames after a drain, and the liveness
 * tick is armed always. An idle leader schedules liveness ticks only; a back-pressured consumer arms the backstop from
 * whichever callback drained it (a timer, a session open, a session close), the backstop re-arms itself while the
 * consumer stays blocked, and once the consumer frees up with no further ingress the next backstop fire, at most
 * {@code EGRESS_DRAIN_BACKSTOP_MS} later, delivers the frame and ends the chain.
 */
public class EgressDrainBackstopTest {

    private static final long TERM = 3;
    private static final long DRAIN_ID = CoreLogApplier.EGRESS_DRAIN_TIMER_BASE + TERM * CoreLogApplier.TIMER_ID_TERM_STRIDE;
    private static final long LIVENESS_ID = CoreLogApplier.LIVENESS_TIMER_BASE + TERM * CoreLogApplier.TIMER_ID_TERM_STRIDE;
    private static final long BACKSTOP_US = TimeUnit.MILLISECONDS.toMicros(CoreClusteredService.EGRESS_DRAIN_BACKSTOP_MS);
    private static final long LIVENESS_US = TimeUnit.MILLISECONDS.toMicros(CoreClusteredService.LIVENESS_TICK_MS);

    /** A consumer that back-pressures every offer while {@code blocked}, and counts what it accepted. */
    private static final class Consumer7 implements ClientSession {
        boolean blocked;
        int accepted;

        public long id() { return 7; }
        public int responseStreamId() { return 102; }
        public String responseChannel() { return "aeron:udp?endpoint=stub:1"; }
        public byte[] encodedPrincipal() { return new byte[0]; }
        public void close() { }
        public boolean isClosing() { return false; }
        public long offer(final DirectBuffer b, final int o, final int l) {
            if (blocked) {
                return Publication.BACK_PRESSURED;
            }
            accepted++;
            return 1;
        }
        public long offer(final io.aeron.DirectBufferVector[] v) { return offer(null, 0, 0); }
        public long tryClaim(final int l, final io.aeron.logbuffer.BufferClaim c) { return Publication.BACK_PRESSURED; }
    }

    /** A session that only closes (an unknown id to the applier: its close is a full no-op there). */
    private static final class Other implements ClientSession {
        public long id() { return 99; }
        public int responseStreamId() { return 102; }
        public String responseChannel() { return "aeron:udp?endpoint=stub:2"; }
        public byte[] encodedPrincipal() { return new byte[0]; }
        public void close() { }
        public boolean isClosing() { return false; }
        public long offer(final DirectBuffer b, final int o, final int l) { return 1; }
        public long offer(final io.aeron.DirectBufferVector[] v) { return 1; }
        public long tryClaim(final int l, final io.aeron.logbuffer.BufferClaim c) { return 1; }
    }

    private static final class StubCluster implements Cluster {
        long time = 1_000_000L;
        final Consumer7 consumer = new Consumer7();
        final List<ClientSession> sessions = List.of(consumer);
        final List<long[]> scheduled = new ArrayList<>();

        public Role role() { return Role.LEADER; }
        public long logPosition() { return 42; }
        public int memberId() { return 1; }
        public Aeron aeron() { throw new UnsupportedOperationException(); }
        public ClusteredServiceContainer.Context context() { throw new UnsupportedOperationException(); }
        public ClientSession getClientSession(final long id) { throw new UnsupportedOperationException(); }
        public Collection<ClientSession> clientSessions() { return sessions; }
        public void forEachClientSession(final Consumer<? super ClientSession> action) { sessions.forEach(action); }
        public boolean closeClientSession(final long id) { throw new UnsupportedOperationException(); }
        public long time() { return time; }
        public TimeUnit timeUnit() { return TimeUnit.MICROSECONDS; }
        public boolean scheduleTimer(final long correlationId, final long deadline) {
            scheduled.add(new long[] {correlationId, deadline});
            return true;
        }
        public boolean cancelTimer(final long correlationId) { throw new UnsupportedOperationException(); }
        public IdleStrategy idleStrategy() { return NoOpIdleStrategy.INSTANCE; }
        public long offer(final DirectBuffer b, final int o, final int l) { throw new UnsupportedOperationException(); }
        public long offer(final io.aeron.DirectBufferVector[] v) { throw new UnsupportedOperationException(); }
        public long tryClaim(final int l, final io.aeron.logbuffer.BufferClaim c) { throw new UnsupportedOperationException(); }

        /** The ids scheduled since {@code from}, with their deadlines relative to {@code base}. */
        List<String> since(final int from, final long base) {
            final List<String> out = new ArrayList<>();
            for (final long[] s : scheduled.subList(from, scheduled.size())) {
                out.add((s[0] == DRAIN_ID ? "drain" : s[0] == LIVENESS_ID ? "liveness" : Long.toString(s[0]))
                        + "+" + (s[1] - base));
            }
            return out;
        }
    }

    private static Field field(final String name) throws Exception {
        final Field f = CoreClusteredService.class.getDeclaredField(name);
        f.setAccessible(true);
        return f;
    }

    private static CoreClusteredService leader(final StubCluster cluster) throws Exception {
        final CoreClusteredService service = leaderBeforeTermEvent(cluster);
        service.onNewLeadershipTermEvent(TERM, 4_096, cluster.time, 0, 1, 7, TimeUnit.MICROSECONDS, 0);
        return service;
    }

    private static CoreClusteredService leaderBeforeTermEvent(final StubCluster cluster) throws Exception {
        final CoreClusteredService service = new CoreClusteredService();
        service.clusterTimeUnit(com.openexchange.core.TestClusterTime.configured());
        service.bindClusterTime(TimeUnit.MICROSECONDS, "stub cluster");
        field("cluster").set(service, cluster);
        field("isLeader").set(service, true);
        field("idleStrategy").set(service, cluster.idleStrategy());
        service.engine().setEventSink(new SnapshotEnvelopeAdoptionTest.NoopSink());
        return service;
    }

    private static SessionEgressQueue queue(final CoreClusteredService service) throws Exception {
        final SessionEgressQueue[] queues = (SessionEgressQueue[]) field("egressQueues").get(service);
        assertEquals(1, queues.length);
        return queues[0];
    }

    private static void enqueueOneFrame(final SessionEgressQueue q) {
        assertTrue(q.append(new UnsafeBuffer(new byte[64]), 0, 64));
    }

    @Test
    public void theTermEventAloneArmsTheLivenessTick() throws Exception {
        final StubCluster cluster = new StubCluster();
        final CoreClusteredService service = leaderBeforeTermEvent(cluster);
        final long t0 = cluster.time;
        service.onNewLeadershipTermEvent(TERM, 4_096, cluster.time, 0, 1, 7, TimeUnit.MICROSECONDS, 0);
        assertEquals("a quiet new leader ticks without any session callback", List.of("liveness+" + LIVENESS_US),
                cluster.since(0, t0));
    }

    @Test
    public void aSweepThatLeavesEgressPendingArmsTheBackstop() throws Exception {
        final StubCluster cluster = new StubCluster();
        final CoreClusteredService service = leader(cluster);
        // a deadline far ahead: the sweep fires, pops nothing, and re-arms itself
        service.engine().deadlines().add(cluster.time + TimeUnit.SECONDS.toMicros(60), 1,
                com.openexchange.core.application.engine.time.DeadlineIndex.KIND_GTD);
        service.onTimerEvent(LIVENESS_ID, cluster.time); // builds the session queue (nothing pending yet)
        final SessionEgressQueue q = queue(service);
        cluster.consumer.blocked = true;
        enqueueOneFrame(q);

        final long sweepId = CoreLogApplier.SWEEP_TIMER_BASE + TERM * CoreLogApplier.TIMER_ID_TERM_STRIDE;
        final int mark = cluster.scheduled.size();
        service.onTimerEvent(sweepId, cluster.time);
        final List<String> armed = cluster.since(mark, cluster.time);
        assertTrue("the sweep drained into back-pressure and armed the backstop: " + armed,
                armed.contains("drain+" + BACKSTOP_US));
        assertEquals(1, service.sweepTimerFires());
    }

    @Test
    public void anIdleLeaderSchedulesTheLivenessTickOnly() throws Exception {
        final StubCluster cluster = new StubCluster();
        final CoreClusteredService service = leader(cluster);
        final long t0 = cluster.time;
        service.onSessionOpen(null, cluster.time);
        for (int i = 0; i < 20; i++) {
            cluster.time += LIVENESS_US;
            service.onTimerEvent(LIVENESS_ID, cluster.time);
        }
        assertEquals(20, service.livenessTimerFires());
        assertEquals(0, service.drainTimerFires());
        for (final long[] s : cluster.scheduled) {
            assertEquals("only liveness ids on an idle leader: " + cluster.since(0, t0), LIVENESS_ID, s[0]);
        }
        assertEquals("one arm at the term event, one per fire", 21, cluster.scheduled.size());
        final long[] last = cluster.scheduled.get(cluster.scheduled.size() - 1);
        assertEquals("the tick is LIVENESS_TICK_MS ahead", cluster.time + LIVENESS_US, last[1]);
    }

    @Test
    public void aConsumerThatUnblocksWithNoFurtherIngressIsDrainedByTheNextBackstop() throws Exception {
        final StubCluster cluster = new StubCluster();
        final CoreClusteredService service = leader(cluster);
        service.onTimerEvent(LIVENESS_ID, cluster.time); // builds the session's queue; nothing pending
        final SessionEgressQueue q = queue(service);
        cluster.consumer.blocked = true;
        enqueueOneFrame(q);

        // A callback drains, the consumer back-pressures: the backstop is armed BACKSTOP ahead.
        int mark = cluster.scheduled.size();
        long base = cluster.time;
        service.onTimerEvent(LIVENESS_ID, cluster.time);
        assertEquals(List.of("drain+" + BACKSTOP_US, "liveness+" + LIVENESS_US), cluster.since(mark, base));
        assertFalse(q.isEmpty());

        // Still blocked: the backstop re-arms itself, nothing else is scheduled.
        for (int i = 0; i < 5; i++) {
            cluster.time += BACKSTOP_US;
            mark = cluster.scheduled.size();
            service.onTimerEvent(DRAIN_ID, cluster.time);
            assertEquals(List.of("drain+" + BACKSTOP_US), cluster.since(mark, cluster.time));
        }
        assertEquals(0, cluster.consumer.accepted);

        // The consumer frees up; no ingress follows. The backstop already armed fires at most BACKSTOP later and
        // delivers; with nothing pending it does not re-arm.
        cluster.consumer.blocked = false;
        cluster.time += BACKSTOP_US;
        mark = cluster.scheduled.size();
        service.onTimerEvent(DRAIN_ID, cluster.time);
        assertEquals("the frame left at the first backstop after the unblock", 1, cluster.consumer.accepted);
        assertTrue(q.isEmpty());
        assertEquals("nothing pending: the chain ends", List.of(), cluster.since(mark, cluster.time));
        assertEquals(6, service.drainTimerFires());

        // A later liveness tick arms the liveness tick only.
        cluster.time += LIVENESS_US;
        mark = cluster.scheduled.size();
        service.onTimerEvent(LIVENESS_ID, cluster.time);
        assertEquals(List.of("liveness+" + LIVENESS_US), cluster.since(mark, cluster.time));
    }

    @Test
    public void aSessionOpenOrCloseThatLeavesEgressPendingArmsTheBackstop() throws Exception {
        final StubCluster cluster = new StubCluster();
        final CoreClusteredService service = leader(cluster);
        service.onTimerEvent(LIVENESS_ID, cluster.time);
        final SessionEgressQueue q = queue(service);
        cluster.consumer.blocked = true;
        enqueueOneFrame(q);

        int mark = cluster.scheduled.size();
        service.onSessionOpen(null, cluster.time);
        assertEquals("session open drained into back-pressure", List.of("drain+" + BACKSTOP_US),
                cluster.since(mark, cluster.time));

        // The backstop fires (still blocked, re-arms); then a role change clears every flag and empties the queues.
        cluster.time += BACKSTOP_US;
        service.onTimerEvent(DRAIN_ID, cluster.time);
        service.onRoleChange(Cluster.Role.LEADER);
        assertTrue("a role change empties the queues", q.isEmpty());
        enqueueOneFrame(queue(service));

        mark = cluster.scheduled.size();
        service.onSessionClose(new Other(), cluster.time, CloseReason.CLIENT_ACTION);
        assertEquals("a session close drained into back-pressure; the cleared liveness flag re-arms too",
                List.of("drain+" + BACKSTOP_US, "liveness+" + LIVENESS_US), cluster.since(mark, cluster.time));
    }
}
