// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.infrastructure.generated.AdmissionStateEncoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateBatchDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateEncoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.MeDispatchBatchDecoder;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MeDispatchEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventBatchDecoder;
import com.openexchange.core.infrastructure.generated.OrderEventDecoder;
import com.openexchange.core.infrastructure.generated.OrderEventEncoder;
import com.openexchange.core.infrastructure.generated.OrderFaultDecoder;
import com.openexchange.core.infrastructure.generated.OrderFaultEncoder;
import com.openexchange.core.infrastructure.generated.OrderFaultKind;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SettleFaultDecoder;
import com.openexchange.core.infrastructure.generated.SettleFaultEncoder;
import com.openexchange.core.infrastructure.generated.SettlementAppliedBatchDecoder;
import com.openexchange.core.infrastructure.generated.SettlementAppliedDecoder;
import com.openexchange.core.infrastructure.generated.SettlementAppliedEncoder;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import com.openexchange.core.infrastructure.publisher.SessionEgressQueue;
import io.aeron.cluster.service.Cluster;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Who receives a BROADCAST frame, through the leader's real egress path ({@code enqueueEgress}, the per-session queues
 * and their drain): a key scoped to some users receives only frames about those users (a settlement only when it may
 * act for both parties); the feed halt status is about no user and reaches every session on its channel; an any-user key receives every frame its mask selects; the order and dispatch streams reach
 * only the classes entitled to them; a session that has not registered receives no broadcast, and neither does a new
 * leader's queue until the session registers again.
 */
public class BroadcastScopeEgressTest {

    private static final int ALL_CHANNELS = (1 << 7) - 1;

    // ---- rig helpers ----

    private static ServiceEgressRig.RecSession openScoped(final ServiceEgressRig r, final long id, final SessionClass cls,
                                                          final long... users) {
        final ServiceEgressRig.RecSession s = new ServiceEgressRig.RecSession(id,
                ClusterPrincipal.forUsers(CoreSessionClasses.toKit(cls), (int) id, users).encode());
        r.sessions.put(id, s);
        r.service.onSessionOpen(s, r.now);
        return s;
    }

    private static byte[] register(final long corr, final SessionClass cls, final int channels) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[256]);
        final RegisterSessionEncoder e = new RegisterSessionEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder())
                .correlationId(corr).sessionClass(cls).readerKind((short) 0).resumable(BoolFlag.TRUE).identity(0).sourceEpoch(0);
        e.channels().clear()
                .acks((channels & CoreEventPublisher.CH_ACKS) != 0)
                .balances((channels & CoreEventPublisher.CH_BALANCES) != 0)
                .settlements((channels & CoreEventPublisher.CH_SETTLEMENTS) != 0)
                .snapshots((channels & CoreEventPublisher.CH_SNAPSHOTS) != 0)
                .orders((channels & CoreEventPublisher.CH_ORDERS) != 0)
                .dispatch((channels & CoreEventPublisher.CH_DISPATCH) != 0)
                .control((channels & CoreEventPublisher.CH_CONTROL) != 0);
        final byte[] out = new byte[MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength()];
        b.getBytes(0, out);
        return out;
    }

    private static void broadcast(final ServiceEgressRig r, final MutableDirectBuffer frame, final int length, final int channel) {
        try {
            final Method m = CoreClusteredService.class.getDeclaredMethod("enqueueEgress", MutableDirectBuffer.class, int.class,
                    int.class, int.class, CoreEventPublisher.Routing.class);
            m.setAccessible(true);
            m.invoke(r.service, frame, 0, length, channel, CoreEventPublisher.Routing.BROADCAST);
            final Method drain = CoreClusteredService.class.getDeclaredMethod("drainEgress");
            drain.setAccessible(true);
            drain.invoke(r.service);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static final MessageHeaderEncoder HEADER = new MessageHeaderEncoder();

    private static void balance(final ServiceEgressRig r, final long user) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[256]);
        final int len = MessageHeaderEncoder.ENCODED_LENGTH + new BalanceUpdateEncoder().wrapAndApplyHeader(b, 0, HEADER)
                .userId(user).assetId(0).available(7).locked(0).encodedLength();
        broadcast(r, b, len, CoreEventPublisher.CH_BALANCES);
    }

    private static void order(final ServiceEgressRig r, final long user) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[512]);
        final int len = MessageHeaderEncoder.ENCODED_LENGTH + new OrderEventEncoder().wrapAndApplyHeader(b, 0, HEADER)
                .userId(user).orderId(1000 + user).encodedLength();
        broadcast(r, b, len, CoreEventPublisher.CH_ORDERS);
    }

    private static void dispatch(final ServiceEgressRig r, final long user) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[512]);
        final int len = MessageHeaderEncoder.ENCODED_LENGTH + new MeDispatchEncoder().wrapAndApplyHeader(b, 0, HEADER)
                .userId(user).dispatchSeq(user).encodedLength();
        broadcast(r, b, len, CoreEventPublisher.CH_DISPATCH);
    }

    private static void settlement(final ServiceEgressRig r, final long buyer, final long seller) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[256]);
        final int len = MessageHeaderEncoder.ENCODED_LENGTH + new SettlementAppliedEncoder().wrapAndApplyHeader(b, 0, HEADER)
                .tradeId(buyer * 100 + seller).buyerUserId(buyer).sellerUserId(seller).encodedLength();
        broadcast(r, b, len, CoreEventPublisher.CH_SETTLEMENTS);
    }

    private static void settleFault(final ServiceEgressRig r, final long user) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[256]);
        final int len = MessageHeaderEncoder.ENCODED_LENGTH + new SettleFaultEncoder().wrapAndApplyHeader(b, 0, HEADER)
                .tradeId(1).orderId(1).userId(user).assetId(0).drawnFromAvailable(0).uncovered(1).encodedLength();
        broadcast(r, b, len, CoreEventPublisher.CH_SETTLEMENTS);
    }

    private static void orderFault(final ServiceEgressRig r, final OrderFaultKind kind, final long user) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[256]);
        final int len = MessageHeaderEncoder.ENCODED_LENGTH + new OrderFaultEncoder().wrapAndApplyHeader(b, 0, HEADER)
                .kind(kind).orderId(user * 10).userId(user).marketId(1).tradeId(1).amount(1).logPosition(1).encodedLength();
        broadcast(r, b, len, CoreEventPublisher.CH_CONTROL);
    }

    private static void admission(final ServiceEgressRig r) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[256]);
        final AdmissionStateEncoder e = new AdmissionStateEncoder().wrapAndApplyHeader(b, 0, HEADER).marketId(1).atUs(1).logPosition(1);
        e.gateReasons().clear();
        broadcast(r, b, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength(), CoreEventPublisher.CH_CONTROL);
    }

    /** The broadcast subjects a session received, batches flattened: B&lt;user&gt;, O, D, S&lt;buyer&gt;/&lt;seller&gt;, F, &lt;fault kind&gt;:&lt;user&gt;, A. */
    private static List<String> seen(final ServiceEgressRig.RecSession s) {
        final List<String> out = new ArrayList<>();
        final MessageHeaderDecoder h = new MessageHeaderDecoder();
        for (final byte[] f : s.delivered) {
            final UnsafeBuffer b = new UnsafeBuffer(f);
            h.wrap(b, 0);
            switch (h.templateId()) {
                case BalanceUpdateDecoder.TEMPLATE_ID -> out.add("B" + new BalanceUpdateDecoder().wrapAndApplyHeader(b, 0, h).userId());
                case BalanceUpdateBatchDecoder.TEMPLATE_ID -> {
                    for (final BalanceUpdateBatchDecoder.UpdatesDecoder u : new BalanceUpdateBatchDecoder().wrapAndApplyHeader(b, 0, h).updates()) {
                        out.add("B" + u.userId());
                    }
                }
                case OrderEventDecoder.TEMPLATE_ID -> out.add("O" + new OrderEventDecoder().wrapAndApplyHeader(b, 0, h).userId());
                case OrderEventBatchDecoder.TEMPLATE_ID -> {
                    for (final OrderEventBatchDecoder.EventsDecoder e : new OrderEventBatchDecoder().wrapAndApplyHeader(b, 0, h).events()) {
                        out.add("O" + e.userId());
                    }
                }
                case MeDispatchDecoder.TEMPLATE_ID -> out.add("D" + new MeDispatchDecoder().wrapAndApplyHeader(b, 0, h).userId());
                case MeDispatchBatchDecoder.TEMPLATE_ID -> {
                    for (final MeDispatchBatchDecoder.DispatchesDecoder d : new MeDispatchBatchDecoder().wrapAndApplyHeader(b, 0, h).dispatches()) {
                        out.add("D" + d.userId());
                    }
                }
                case SettlementAppliedDecoder.TEMPLATE_ID -> {
                    final SettlementAppliedDecoder d = new SettlementAppliedDecoder().wrapAndApplyHeader(b, 0, h);
                    out.add("S" + d.buyerUserId() + "/" + d.sellerUserId());
                }
                case SettlementAppliedBatchDecoder.TEMPLATE_ID -> {
                    for (final SettlementAppliedBatchDecoder.SettlementsDecoder d
                            : new SettlementAppliedBatchDecoder().wrapAndApplyHeader(b, 0, h).settlements()) {
                        out.add("S" + d.buyerUserId() + "/" + d.sellerUserId());
                    }
                }
                case SettleFaultDecoder.TEMPLATE_ID -> out.add("F" + new SettleFaultDecoder().wrapAndApplyHeader(b, 0, h).userId());
                case OrderFaultDecoder.TEMPLATE_ID -> {
                    final OrderFaultDecoder d = new OrderFaultDecoder().wrapAndApplyHeader(b, 0, h);
                    out.add(d.kind() + ":" + d.userId());
                }
                case com.openexchange.core.infrastructure.generated.AdmissionStateDecoder.TEMPLATE_ID -> out.add("A");
                default -> { } // acks and other origin replies
            }
        }
        return out;
    }

    /** Every broadcast template once per party: users 1 and 2, a settlement inside user 1 / 3 and one across 1 / 2. */
    private static void everyBroadcast(final ServiceEgressRig r) {
        balance(r, 1);
        balance(r, 2);
        order(r, 1);
        order(r, 2);
        dispatch(r, 1);
        dispatch(r, 2);
        settlement(r, 1, 3);
        settlement(r, 1, 2);
        settleFault(r, 1);
        settleFault(r, 2);
        admission(r);
    }

    private static ServiceEgressRig rig() {
        return new ServiceEgressRig().v3();
    }

    // ---- user scope ----

    @Test
    public void scopedGatewayReceivesOnlyItsUsers() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession scoped = openScoped(r, 11, SessionClass.GATEWAY, 1, 3);
        r.send(scoped, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
        scoped.delivered.clear();
        everyBroadcast(r);
        assertEquals("only users 1 and 3: the settlement against user 2 names a foreign party and is withheld",
                List.of("B1", "O1", "S1/3", "F1", "A"), seen(scoped));
    }

    @Test
    public void anyUserGatewayIsUnchanged() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession any = r.open(12, SessionClass.GATEWAY);
        r.send(any, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
        any.delivered.clear();
        everyBroadcast(r);
        assertEquals("every frame its mask and class select",
                List.of("B1", "B2", "O1", "O2", "S1/3", "S1/2", "F1", "F2", "A"), seen(any));
    }

    /** The feed halt (and its clear) names no order and no user: a control status for every session on the channel. */
    @Test
    public void theFeedHaltReachesAScopedSession() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession scoped = openScoped(r, 16, SessionClass.GATEWAY, 1, 3);
        final ServiceEgressRig.RecSession offChannel = openScoped(r, 17, SessionClass.GATEWAY, 1, 3);
        r.send(scoped, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
        r.send(offChannel, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS & ~CoreEventPublisher.CH_CONTROL));
        scoped.delivered.clear();
        offChannel.delivered.clear();
        orderFault(r, OrderFaultKind.FEED_HALT, 0);
        assertEquals(List.of("FEED_HALT:0"), seen(scoped));
        assertTrue("the channel mask still decides", seen(offChannel).isEmpty());
    }

    /** Every other fault kind is about its order's user, and stays withheld when that user is not the key's (or is 0). */
    @Test
    public void everyOtherOrderFaultReachesOnlyItsUser() {
        for (final OrderFaultKind kind : OrderFaultKind.values()) {
            if (kind == OrderFaultKind.FEED_HALT || kind == OrderFaultKind.NULL_VAL) {
                continue;
            }
            final ServiceEgressRig r = rig();
            final ServiceEgressRig.RecSession scoped = openScoped(r, 18, SessionClass.GATEWAY, 1, 3);
            final ServiceEgressRig.RecSession any = r.open(19, SessionClass.GATEWAY);
            r.send(scoped, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
            r.send(any, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
            scoped.delivered.clear();
            any.delivered.clear();
            for (final long user : new long[] {1, 2, 3, 0}) {
                orderFault(r, kind, user);
            }
            assertEquals(List.of(kind + ":1", kind + ":3"), seen(scoped));
            assertEquals(List.of(kind + ":1", kind + ":2", kind + ":3", kind + ":0"), seen(any));
        }
    }

    @Test
    public void scopedBalancesFromARealDepositReachOnlyTheOwner() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession mine = openScoped(r, 13, SessionClass.GATEWAY, 1);
        final ServiceEgressRig.RecSession other = openScoped(r, 14, SessionClass.GATEWAY, 2);
        r.send(mine, register(r.nextCorr(), SessionClass.GATEWAY, CoreEventPublisher.CH_ACKS | CoreEventPublisher.CH_BALANCES));
        r.send(other, register(r.nextCorr(), SessionClass.GATEWAY, CoreEventPublisher.CH_ACKS | CoreEventPublisher.CH_BALANCES));
        final ServiceEgressRig.RecSession treasury = r.open(15, SessionClass.TOOL);
        mine.delivered.clear();
        other.delivered.clear();
        final long corr = r.nextCorr();
        r.send(treasury, r.enc.deposit(corr, 1, 0, 5_00000000L, 0x51, corr));
        assertEquals("the owner's gateway sees its balance", List.of("B1"), seen(mine));
        assertTrue("another firm's gateway sees nothing of user 1", seen(other).isEmpty());
    }

    // ---- class entitlement ----

    @Test
    public void classesNotEntitledToOrdersOrDispatchDoNotReceiveThem() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession bridge = r.open(21, SessionClass.BRIDGE);
        final ServiceEgressRig.RecSession admin = r.open(22, SessionClass.ADMIN);
        final ServiceEgressRig.RecSession gateway = r.open(23, SessionClass.GATEWAY);
        final ServiceEgressRig.RecSession forwarder = r.open(24, SessionClass.FORWARDER);
        final ServiceEgressRig.RecSession tool = r.open(25, SessionClass.TOOL);
        for (final ServiceEgressRig.RecSession s : List.of(bridge, admin, gateway, forwarder, tool)) {
            final SessionClass cls = com.openexchange.core.auth.CoreSessionClasses.of(ClusterPrincipal.classCodeOf(s.principal));
            r.send(s, register(r.nextCorr(), cls, CoreEventPublisher.CH_ORDERS | CoreEventPublisher.CH_DISPATCH));
            s.delivered.clear();
        }
        order(r, 1);
        dispatch(r, 1);
        assertTrue("BRIDGE asked for orders and dispatch and gets neither", seen(bridge).isEmpty());
        assertTrue("ADMIN asked for orders and dispatch and gets neither", seen(admin).isEmpty());
        assertEquals("GATEWAY gets orders only", List.of("O1"), seen(gateway));
        assertEquals("FORWARDER gets dispatch only", List.of("D1"), seen(forwarder));
        assertEquals("TOOL (the runtime witness) gets both", List.of("O1", "D1"), seen(tool));
    }

    // ---- before registration, and after a leader change ----

    @Test
    public void noBroadcastBeforeRegistration() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession tool = r.open(31, SessionClass.TOOL);
        final ServiceEgressRig.RecSession gateway = r.open(32, SessionClass.GATEWAY);
        everyBroadcast(r);
        assertTrue("an unregistered TOOL session receives no broadcast", seen(tool).isEmpty());
        assertTrue("an unregistered GATEWAY session receives no broadcast", seen(gateway).isEmpty());
    }

    @Test
    public void newLeaderQueueIsEmptyThenScopedAgainAfterReRegistration() {
        final ServiceEgressRig r = rig();
        final ServiceEgressRig.RecSession scoped = openScoped(r, 41, SessionClass.GATEWAY, 1);
        final ServiceEgressRig.RecSession any = r.open(42, SessionClass.GATEWAY);
        r.send(scoped, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
        r.send(any, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
        // a leadership change: this node's transport state is gone, the new term builds fresh queues
        r.service.onRoleChange(Cluster.Role.FOLLOWER);
        ApplierParityRig.inject(r.service, "egressQueues", new SessionEgressQueue[0]);
        ((Map<?, ?>) ApplierParityRig.read(r.service, CoreClusteredService.class, "egressBySessionId")).clear();
        r.service.onRoleChange(Cluster.Role.LEADER);
        scoped.delivered.clear();
        any.delivered.clear();
        everyBroadcast(r);
        assertTrue("the new leader's queue carries no default channels", seen(scoped).isEmpty());
        assertTrue("for an any-user session either", seen(any).isEmpty());
        r.send(scoped, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
        r.send(any, register(r.nextCorr(), SessionClass.GATEWAY, ALL_CHANNELS));
        scoped.delivered.clear();
        any.delivered.clear();
        everyBroadcast(r);
        assertEquals("re-registered: still only user 1", List.of("B1", "O1", "F1", "A"), seen(scoped));
        assertEquals("re-registered any-user: everything", List.of("B1", "B2", "O1", "O2", "S1/3", "S1/2", "F1", "F2", "A"),
                seen(any));
    }
}
