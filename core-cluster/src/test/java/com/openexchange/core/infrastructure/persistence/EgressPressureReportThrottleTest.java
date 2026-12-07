// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.publisher.SessionEgressQueue;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredServiceContainer;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.NoOpIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * The egress pressure report is throttled to one line per second of cluster time. While a queue is pending the drain
 * backstop fires every {@code EGRESS_DRAIN_BACKSTOP_MS} of cluster time and hands the report its timestamp, so the interval has to be in the
 * bound cluster unit: compared raw against a millisecond constant at microseconds, the one-second throttle became one
 * millisecond and a back-pressured session printed a line on every drain.
 */
public class EgressPressureReportThrottleTest {

    /** A session whose every offer is back-pressured, so a queued frame stays pending. */
    private static final class BackPressuredSession implements ClientSession {
        public long id() { return 7; }
        public int responseStreamId() { return 102; }
        public String responseChannel() { return "aeron:udp?endpoint=stub:1"; }
        public byte[] encodedPrincipal() { return new byte[0]; }
        public void close() { }
        public boolean isClosing() { return false; }
        public long offer(final DirectBuffer b, final int o, final int l) { return Publication.BACK_PRESSURED; }
        public long offer(final io.aeron.DirectBufferVector[] v) { return Publication.BACK_PRESSURED; }
        public long tryClaim(final int l, final io.aeron.logbuffer.BufferClaim c) { return Publication.BACK_PRESSURED; }
    }

    private static final class StubCluster implements Cluster {
        long time = 1_000_000L;
        final List<ClientSession> sessions = List.of(new BackPressuredSession());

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
        public boolean scheduleTimer(final long correlationId, final long deadline) { return true; }
        public boolean cancelTimer(final long correlationId) { throw new UnsupportedOperationException(); }
        public IdleStrategy idleStrategy() { return NoOpIdleStrategy.INSTANCE; }
        public long offer(final DirectBuffer b, final int o, final int l) { throw new UnsupportedOperationException(); }
        public long offer(final io.aeron.DirectBufferVector[] v) { throw new UnsupportedOperationException(); }
        public long tryClaim(final int l, final io.aeron.logbuffer.BufferClaim c) { throw new UnsupportedOperationException(); }
    }

    private static Field field(final String name) throws Exception {
        final Field f = CoreClusteredService.class.getDeclaredField(name);
        f.setAccessible(true);
        return f;
    }

    @Test
    public void aPendingQueueIsReportedAtMostOncePerSecondOfClusterTime() throws Exception {
        final StubCluster cluster = new StubCluster();
        final CoreClusteredService service = new CoreClusteredService();
        service.clusterTimeUnit(com.openexchange.core.TestClusterTime.configured());
        service.bindClusterTime(TimeUnit.MICROSECONDS, "stub cluster");
        field("cluster").set(service, cluster);
        field("isLeader").set(service, true);
        field("idleStrategy").set(service, cluster.idleStrategy());
        service.engine().setEventSink(new SnapshotEnvelopeAdoptionTest.NoopSink());

        final long drainTimer = CoreLogApplier.EGRESS_DRAIN_TIMER_BASE;
        final long stepUs = TimeUnit.MILLISECONDS.toMicros(10); // the drain backstop's period
        final long spanUs = TimeUnit.SECONDS.toMicros(3);

        final PrintStream err = System.err;
        final ByteArrayOutputStream captured = new ByteArrayOutputStream();
        int drains = 0;
        try {
            System.setErr(new PrintStream(captured, true, StandardCharsets.UTF_8));
            service.onTimerEvent(drainTimer, cluster.time); // builds the session's queue (nothing pending yet)
            final SessionEgressQueue[] queues = (SessionEgressQueue[])field("egressQueues").get(service);
            assertEquals(1, queues.length);
            queues[0].append(new UnsafeBuffer(new byte[64]), 0, 64);
            final long start = cluster.time;
            while (cluster.time - start <= spanUs) {
                service.onTimerEvent(drainTimer, cluster.time);
                drains++;
                cluster.time += stepUs;
            }
            assertFalse("the back-pressured frame is still pending", queues[0].isEmpty());
        } finally {
            System.setErr(err);
        }
        final long reports = captured.toString(StandardCharsets.UTF_8).lines()
                .filter(l -> l.startsWith("EGRESS PRESSURE:")).count();
        System.out.println("egress pressure reports over 3 s of cluster time (" + drains + " drains): " + reports);
        assertEquals("one report per second of cluster time: at 0, 1, 2 and 3 s", 4, reports);
    }
}
