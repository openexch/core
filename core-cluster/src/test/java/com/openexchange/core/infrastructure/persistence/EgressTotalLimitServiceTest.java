// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.OrderEventDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import com.openexchange.core.infrastructure.publisher.EgressMemories;
import com.openexchange.core.infrastructure.publisher.EgressMemory;
import com.openexchange.core.infrastructure.publisher.SessionEgressQueue;
import java.util.ArrayList;
import java.util.List;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** The bound for the queues of all sessions together, on the service with real queues. */
public class EgressTotalLimitServiceTest {

    private static final int SEGMENT = EgressMemory.SEGMENT;
    private static final long USERS = 40;
    private static final long LIVENESS = CoreClusteredService.LIVENESS_TIMER_ID;
    private long created;

    @Before
    public void small() {
        limits(8 * SEGMENT, 12 * SEGMENT);
    }

    @After
    public void clear() {
        System.clearProperty(EgressMemory.SESSION_SETTING);
        System.clearProperty(EgressMemory.TOTAL_SETTING);
    }

    private static void limits(final long session, final long total) {
        System.setProperty(EgressMemory.SESSION_SETTING, Long.toString(session));
        System.setProperty(EgressMemory.TOTAL_SETTING, Long.toString(total));
    }

    private static ServiceEgressRig rig() {
        final ServiceEgressRig r = new ServiceEgressRig();
        r.quiet(() -> { // a match engine with room for all the unanswered orders of these tests
            V3Genesis.adopt(r.engine(), r.now);
            assertTrue(r.engine().onMeEngineConfig(1L, 1L, V3Genesis.GENESIS_ID, V3Genesis.ME_CONFIG_VERSION,
                    V3Genesis.ME_BEHAVIOR, 1_000_000L, V3Genesis.ME_MAX_WIRE, ConfigDecision.FRESH, r.now, id -> { }));
            V3Genesis.boundUsersAndOrders(r.engine(), V3Genesis.USERS, V3Genesis.openOrders(1_000_000L));
            r.engine().applyOrderEntryGate(1, OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.ADMIN, r.now);
        });
        for (long u = 1; u <= USERS; u++) {
            final DepositCommand d = PendingReplyContiguityTest.deposit(u);
            d.setAmount(1L << 50);
            r.quiet(() -> r.engine().applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now));
        }
        return r;
    }

    private static SessionEgressQueue queue(final ServiceEgressRig r, final ServiceEgressRig.RecSession s) {
        for (final SessionEgressQueue q : (SessionEgressQueue[]) ApplierParityRig.read(r.service, CoreClusteredService.class,
                "egressQueues")) {
            if (q.sessionId() == s.id) {
                return q;
            }
        }
        throw new AssertionError("no queue of " + s.id);
    }

    private static byte[] image(final ServiceEgressRig r) {
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(r.engine(), b, 0);
        final byte[] out = new byte[length];
        b.getBytes(0, out);
        return out;
    }

    /** {@code n} creates of one user after the other: every gateway hears of each. */
    private void traffic(final ServiceEgressRig r, final ServiceEgressRig.RecSession from, final int n) {
        for (int i = 0; i < n; i++) {
            r.now += 100_000; // under the rate limits
            r.create(from, 1 + created++ % USERS);
        }
    }

    /** Six slow sessions that began one after the other: they go in the order of what they hold, and the healthy ones stay. */
    @Test
    public void theSessionThatHoldsMostGoesFirstAndAHealthyOneIsNeverTouched() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession healthy = r.registered(90, SessionClass.GATEWAY);
        final ServiceEgressRig.RecSession other = r.registered(89, SessionClass.GATEWAY);
        final List<ServiceEgressRig.RecSession> slow = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            final ServiceEgressRig.RecSession s = r.registered(91 + i, SessionClass.GATEWAY);
            slow.add(s);
            s.accepts = 0;
            traffic(r, healthy, 100); // the earlier one holds more
        }
        final List<Long> closed = new ArrayList<>();
        for (int i = 0; i < 40_000 && closed.size() < 4; i++) {
            final long[] before = slow.stream().mapToLong(s -> queue(r, s).heldBytes()).toArray();
            final long most = java.util.Arrays.stream(before).max().getAsLong();
            traffic(r, healthy, 1);
            long all = 0;
            for (final ServiceEgressRig.RecSession s : slow) {
                all += queue(r, s).heldBytes();
                if (s.closed && !closed.contains(s.id)) {
                    closed.add(s.id);
                    assertEquals("it held most", most, before[slow.indexOf(s)]);
                    assertEquals("its memory is back", 0L, queue(r, s).heldBytes());
                }
            }
            assertTrue("within the bound: " + all, all <= 12L * SEGMENT);
            assertEquals(closed.size(), r.series("core_egress_total_limit_closes_total"));
        }
        assertEquals("the longest queue first", List.of(91L, 92L, 93L, 94L), closed);
        assertEquals("the one counter counts them too", 4L, r.series("core_resumable_sessions_closed_total"));
        assertFalse(healthy.closed || other.closed);
        assertEquals("and heard everything", healthy.closes + other.closes, 0);
        assertEquals(0L, queue(r, other).heldBytes());
        assertEquals(12L * SEGMENT, r.series("core_egress_held_limit_bytes"));
        final int before = other.delivered.size();
        traffic(r, healthy, 1);
        assertTrue(other.delivered.size() > before);
    }

    /** The bound of one session alone: its own reason, not the counter of the total. */
    @Test
    public void aSessionAtItsOwnBoundIsClosedForItself() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession healthy = r.registered(90, SessionClass.GATEWAY);
        final ServiceEgressRig.RecSession slow = r.registered(91, SessionClass.GATEWAY);
        slow.accepts = 0;
        for (int i = 0; i < 40_000 && !slow.closed; i++) {
            traffic(r, healthy, 1);
        }
        assertTrue(slow.closed);
        assertEquals(1L, r.series("core_resumable_sessions_closed_total"));
        assertEquals(0L, r.series("core_egress_total_limit_closes_total"));
        assertFalse(healthy.closed);
        slow.accepts = Integer.MAX_VALUE;
        final int before = slow.delivered.size();
        traffic(r, healthy, 5);
        assertEquals("a frame after the lost ones would hide the hole", before, slow.delivered.size());
    }

    /** What a consumer took is given back, so the next slow one finds the room, however often. */
    @Test
    public void theRoomIsThereAgainAfterEveryDrain() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession healthy = r.registered(90, SessionClass.GATEWAY);
        final ServiceEgressRig.RecSession slow = r.registered(91, SessionClass.GATEWAY);
        for (int round = 0; round < 5; round++) {
            slow.accepts = 0;
            for (int i = 0; i < 40_000 && queue(r, slow).heldBytes() < 6L * SEGMENT; i++) {
                traffic(r, healthy, 1);
            }
            assertEquals(6L * SEGMENT, queue(r, slow).heldBytes());
            slow.accepts = Integer.MAX_VALUE;
            traffic(r, healthy, 1);
            assertEquals(0L, queue(r, slow).heldBytes());
        }
        assertFalse(slow.closed);
        r.containerClose(slow);
        assertEquals(0L, r.series("core_resumable_sessions_closed_total"));
    }

    /** Every way a queue ends or is emptied without a drain gives its memory back, and the gauge says so. */
    @Test
    public void everyWayAQueueEndsGivesItsMemoryBack() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession healthy = r.registered(90, SessionClass.GATEWAY);
        for (int i = 0; i < 4; i++) {
            r.registered(91 + i, SessionClass.GATEWAY).accepts = 0;
        }
        for (int i = 0; i < 40_000 && held(r) < 8L * SEGMENT; i++) {
            traffic(r, healthy, 1);
        }
        assertEquals("two segments each", 8L * SEGMENT, held(r));

        r.containerClose(r.sessions.get(91L));
        assertEquals("the session closed", 6L * SEGMENT, held(r));

        r.sessions.remove(92L); // gone without onSessionClose
        traffic(r, healthy, 1);
        assertEquals("the session vanished", 4L * SEGMENT, held(r));

        final ServiceEgressRig.RecSession again = new ServiceEgressRig.RecSession(93, r.sessions.get(93L).principal);
        r.sessions.put(93L, again); // another object, the same id
        r.open(95, SessionClass.GATEWAY);
        traffic(r, healthy, 1);
        assertEquals("the session was replaced", 2L * SEGMENT, held(r));
        assertFalse(again.closed);

        r.service.onRoleChange(io.aeron.cluster.service.Cluster.Role.FOLLOWER);
        assertEquals("the member leads no more", 0L, held(r));
        assertEquals(0L, r.series("core_resumable_sessions_closed_total"));
    }

    /** core_egress_held_bytes as the scrape after the next liveness timer reads it. */
    private static long held(final ServiceEgressRig r) {
        r.service.onTimerEvent(LIVENESS, r.now);
        return r.series("core_egress_held_bytes");
    }

    /** What one command that fires {@code n} stops queues: an event for every gateway and a dispatch for the forwarder each. */
    private static void oneCommand(final ServiceEgressRig r, final int n) throws ReflectiveOperationException {
        final java.lang.reflect.Method emit = CoreClusteredService.class.getDeclaredMethod("enqueueEgress",
                org.agrona.MutableDirectBuffer.class, int.class, int.class, int.class, CoreEventPublisher.Routing.class);
        emit.setAccessible(true);
        final UnsafeBuffer event = new UnsafeBuffer(new byte[MessageHeaderDecoder.ENCODED_LENGTH + OrderEventDecoder.BLOCK_LENGTH]);
        final UnsafeBuffer dispatch = new UnsafeBuffer(new byte[MessageHeaderDecoder.ENCODED_LENGTH + MeDispatchDecoder.BLOCK_LENGTH]);
        for (int i = 0; i < n; i++) {
            emit.invoke(r.service, event, 0, event.capacity(), CoreEventPublisher.CH_ORDERS, CoreEventPublisher.Routing.BROADCAST);
            emit.invoke(r.service, dispatch, 0, dispatch.capacity(), CoreEventPublisher.CH_DISPATCH,
                    CoreEventPublisher.Routing.BROADCAST);
        }
    }

    /** What the README says of the default bounds: 200,000 events in one command, nothing drains in it. */
    @Test
    public void oneCommandWith200000EventsFitsFiveGatewaysAndTheForwarder() throws Exception {
        limits(64L << 20, 256L << 20);
        for (final int gateways : new int[] {5, 6}) {
            final ServiceEgressRig r = rig();
            final List<ServiceEgressRig.RecSession> all = new ArrayList<>();
            for (int i = 0; i < gateways; i++) {
                all.add(r.registered(90 + i, SessionClass.GATEWAY));
            }
            all.add(r.registered(80, SessionClass.FORWARDER));
            oneCommand(r, 200_000);
            assertEquals(gateways + " gateways", gateways - 5L, all.stream().filter(s -> s.closed).count());
            assertEquals(gateways - 5L, r.series("core_egress_total_limit_closes_total"));
            r.service.onRoleChange(io.aeron.cluster.service.Cluster.Role.FOLLOWER);
        }
    }

    /** The machine gives less than the bound: the session that holds most is closed, and the log names what was refused. */
    @Test
    public void aMachineWithoutMemoryIsNamedInTheLog() throws Exception {
        limits(64L << 20, 256L << 20);
        final ServiceEgressRig r = rig();
        ApplierParityRig.inject(r.service, "egressMemory", EgressMemories.refusingAfter(1));
        final ServiceEgressRig.RecSession healthy = r.registered(90, SessionClass.GATEWAY);
        final ServiceEgressRig.RecSession slow = r.registered(91, SessionClass.GATEWAY);
        slow.accepts = 0;
        final java.io.PrintStream err = System.err;
        final java.io.ByteArrayOutputStream log = new java.io.ByteArrayOutputStream();
        System.setErr(new java.io.PrintStream(log, true));
        try {
            for (int i = 0; i < 400 && !slow.closed; i++) {
                oneCommand(r, 500);
                traffic(r, healthy, 1); // the healthy one drains
            }
        } finally {
            System.setErr(err);
        }
        assertTrue(slow.closed);
        assertFalse(healthy.closed);
        assertTrue(log.toString(), log.toString().contains("(reason=the machine has no memory: 33554432B refused while all sessions"
                + " together hold 33554432B of 268435456B, this one holds most, held="));
        final int before = healthy.delivered.size();
        traffic(r, healthy, 1);
        assertTrue("the others go on", healthy.delivered.size() > before);
    }

    /** The close request was not taken: it is asked for again, and the session hears nothing more. */
    @Test
    public void aCloseThatWasNotTakenIsAskedForAgain() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession healthy = r.registered(90, SessionClass.GATEWAY);
        final ServiceEgressRig.RecSession slow = r.registered(91, SessionClass.GATEWAY);
        slow.accepts = 0;
        slow.refuseClose = true;
        for (int i = 0; i < 40_000 && slow.closes == 0; i++) {
            traffic(r, healthy, 1);
        }
        final int asked = slow.closes;
        assertTrue(asked > 0);
        slow.refuseClose = false;
        traffic(r, healthy, 1);
        assertEquals(asked + 1, slow.closes);
        assertTrue(slow.closed);
        traffic(r, healthy, 1);
        assertEquals("not once it is closing", asked + 1, slow.closes);
        assertEquals(1L, r.series("core_resumable_sessions_closed_total"));
    }

    /** Two members with other bounds, one of which closes sessions, hold the same state after the same log. */
    @Test
    public void nothingReplicatedReadsTheBound() {
        final byte[][] images = new byte[2][];
        for (int m = 0; m < 2; m++) {
            limits(m == 0 ? 8 * SEGMENT : 64L << 20, m == 0 ? 12 * SEGMENT : 256L << 20);
            final ServiceEgressRig r = rig();
            final ServiceEgressRig.RecSession healthy = r.registered(90, SessionClass.GATEWAY);
            for (int i = 0; i < 4; i++) {
                r.registered(91 + i, SessionClass.GATEWAY).accepts = 0;
            }
            created = 0;
            traffic(r, healthy, 3_000);
            assertEquals(m == 0, r.series("core_resumable_sessions_closed_total") > 0);
            images[m] = image(r);
        }
        assertArrayEquals(images[0], images[1]);
    }
}
