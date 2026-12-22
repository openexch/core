// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.application.engine.order.MarketRisk;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * One log of encoded frames that meets the deposit's user rule, the separate order and
 * money request budgets and the any-user rule of the balance and hold snapshots, each refused and then passed, and one
 * that meets the registrations of a forwarder. A second
 * member replaying it, and a member restored from the image at every cut and fed the rest, end with the same events and
 * byte-identical state.
 */
public class RefusalReplayEquivalenceTest {

    private static final long ONE = 100_000_000L;
    private static final long MAX_PRICE = 1_000L * ONE;
    private static final long ADMIN = 71;
    private static final long SCOPED_ADMIN = 72;
    private static final int ORDER_CAP = 3;

    private final CoreFrameEncoders enc = new CoreFrameEncoders();
    private final List<CoreFrameStory.Step> log = new ArrayList<>();
    private long now = CoreFrameStory.T0;
    private long position;

    private void step(final CoreFrameStory.Kind kind, final byte[] bytes, final long session) {
        position += 64 + ((bytes.length + 31) & ~31);
        log.add(new CoreFrameStory.Step(kind, bytes, ++now, session, position));
    }

    private void frame(final byte[] bytes) {
        step(CoreFrameStory.Kind.FRAME, bytes, CoreFrameStory.TRUSTED);
    }

    private void create(final long request) {
        frame(enc.create(100 + request, 1, 0, 0xC0L, request, 1, 0, 0, 0, 100 * ONE, ONE, 0, 0, 0, 0, 0));
    }

    private void money(final long from, final int count) {
        for (int i = 0; i < count; i++) {
            frame(enc.deposit(200 + from + i, 1, 0, 1_000 * ONE, 0xD0L, from + i));
        }
    }

    private List<CoreFrameStory.Step> build() {
        frame(enc.coreConfig(2, 1, 5, ONE, ONE, MAX_PRICE, 1));
        frame(enc.meEngineConfig(1, 1, CoreFrameStory.GENESIS, 1, 0));
        frame(enc.gate(3, 0, true));
        frame(enc.limits(4, 1, 900_000L, ORDER_CAP, 1_024));
        step(CoreFrameStory.Kind.OPEN_SESSION,
                ClusterPrincipal.anyUser(CoreSessionClasses.toKit(SessionClass.ADMIN), 1).encode(), ADMIN);
        step(CoreFrameStory.Kind.OPEN_SESSION,
                ClusterPrincipal.forUsers(CoreSessionClasses.toKit(SessionClass.ADMIN), 2, 1L).encode(), SCOPED_ADMIN);
        frame(enc.deposit(5, 0, 0, ONE, 0xD0L, 1));                            // no such user: refused
        frame(enc.deposit(6, -7, 0, ONE, 0xD0L, 2));                           // no such user: refused
        money(10, 2 * ORDER_CAP);
        create(1);
        money(20, 2);
        create(2);
        frame(enc.withdraw(7, 1, 0, ONE, 0xD0L, 40));
        create(3);
        create(4);                                                            // the fourth order: over the cap
        for (final long session : new long[] {SCOPED_ADMIN, ADMIN}) {
            step(CoreFrameStory.Kind.FRAME, enc.balanceSnapshot(8), session);
            step(CoreFrameStory.Kind.FRAME, enc.holdSnapshot(9), session);
        }
        now += 900_000_000L;                                                  // every remembered request expires
        step(CoreFrameStory.Kind.SWEEP, new byte[0], CoreFrameStory.TRUSTED);
        create(5);
        money(50, 1);
        return log;
    }

    private static int count(final List<String> events, final String... parts) {
        int n = 0;
        for (final String e : events) {
            boolean all = true;
            for (final String p : parts) {
                all &= e.contains(p);
            }
            n += all ? 1 : 0;
        }
        return n;
    }

    private void forwarder(final long session, final long corr) {
        step(CoreFrameStory.Kind.OPEN_SESSION,
                ClusterPrincipal.anyUser(CoreSessionClasses.toKit(SessionClass.FORWARDER), (int) session).encode(), session);
        step(CoreFrameStory.Kind.FRAME, enc.register(corr, SessionClass.FORWARDER), session);
    }

    private void tick(final long session, final long version, final long price, final long tradeId) {
        step(CoreFrameStory.Kind.FRAME, enc.tick(1, version, price - ONE, price + ONE, price, tradeId), session);
    }

    /** Two crossing orders acked at journal positions 1000 and 2000, a market whose marks ran ahead, two registrations. */
    private List<CoreFrameStory.Step> buildForwarderRegistrations() {
        frame(enc.coreConfig(2, 1, 5, ONE, ONE, MAX_PRICE, 1));
        frame(enc.meEngineConfig(1, 1, CoreFrameStory.GENESIS, 1, 0));
        frame(enc.gate(3, 0, true));
        frame(enc.deposit(5, 1, 0, 1_000 * ONE, 0xD0L, 1));
        frame(enc.deposit(6, 2, 1, 10 * ONE, 0xD0L, 2));
        forwarder(81, 10);
        tick(81, 900, 100 * ONE, 0);
        frame(enc.create(7, 1, 0, 0xC0L, 1, 1, 0, 0, 0, 100 * ONE, 2 * ONE, 0, 0, 0, 0, 0));
        frame(enc.create(8, 2, 0, 0xC0L, 2, 1, 1, 0, 0, 100 * ONE, 2 * ONE, 0, 0, 0, 0, 0));
        frame(enc.outcome(1_000, 1, 0, 1, 1, 0, 100 * ONE, 2 * ONE, 0, 1, 0, 0, 0, now, 101, 0, 0, 2));
        frame(enc.outcome(2_000, 2, 0, 2, 2, 0, 100 * ONE, 2 * ONE, 0, 1, 0, 0, 1, now, 202, 0, 0, 3));
        tick(81, Long.MAX_VALUE, 110 * ONE, Long.MAX_VALUE);
        tick(81, 2_100, 101 * ONE, 0);                                         // stale: the marks ran ahead
        forwarder(82, 11);
        tick(82, 2_000, 90 * ONE, 0);                                          // at the applied position: stale
        tick(82, 2_200, 102 * ONE, 0);
        frame(enc.trade(new CoreFrameEncoders.Trade(3_000, 1, 1, 202, 2, 101, 1, 100 * ONE, ONE, false, now, 2, 1, 4)));
        step(CoreFrameStory.Kind.FRAME, enc.register(12, SessionClass.FORWARDER), 81); // lowers nothing
        tick(81, 3_000, 100 * ONE, 1);
        return log;
    }

    @Test
    public void forwarderRegistrationsReplayAndRestoreToTheSameBytes() {
        final FrameReplica reference = replayAndRestoreAtEveryCut(buildForwarderRegistrations());
        final MarketRisk m = reference.engine.orders().market(1);
        assertEquals("the two ticks at or below the mark", 2L, reference.engine.orders().staleTicks());
        assertEquals(3_000L, m.bookVersion);
        assertEquals(99 * ONE, m.bestBid);
        assertEquals("the settled trade is the reference again", 1L, m.lastTradeId);
        assertEquals(100 * ONE, m.lastTradePrice);
        assertEquals(1L, reference.engine.getLastAppliedTradeId());
        assertEquals(0L, reference.dropTotal());
    }

    @Test
    public void replayAndRestoreAtEveryCutGiveTheSameBytes() {
        final FrameReplica reference = replayAndRestoreAtEveryCut(build());
        final List<String> events = reference.rendered(0);

        // the log met every rule, refused and passed
        assertEquals(1, reference.engine.coreConfig().adoptedCount());
        assertNull(reference.engine.account(0));
        assertNull(reference.engine.account(-7));
        assertNotNull(reference.engine.account(1));
        assertEquals("two deposits and two snapshots refused", 4L, reference.engine.getUnauthorisedCount());
        assertEquals("one order over the cap: " + events, 1, count(events, "TOO_MANY_PENDING_REQUESTS"));
        assertEquals("orders 1, 2, 3 and the one after the expiry", 4, reference.engine.orders().orders().size());
        assertEquals(1, reference.engine.orders().requests().countFor(1));
        assertEquals(2, reference.engine.orders().requests().size());
        assertEquals(0L, reference.dropTotal());
        assertTrue("cuts on both sides of every rule", log.size() > 25);
    }

    private static FrameReplica replayAndRestoreAtEveryCut(final List<CoreFrameStory.Step> steps) {
        final FrameReplica reference = new FrameReplica();
        final FrameReplica second = new FrameReplica();
        final byte[][] images = new byte[steps.size() + 1][];
        final int[] eventsAt = new int[steps.size() + 1];
        for (int i = 0; i < steps.size(); i++) {
            images[i] = reference.image();
            eventsAt[i] = reference.eventCount();
            reference.apply(steps.get(i));
            second.apply(steps.get(i));
            assertArrayEquals("two members after step " + i, reference.image(), second.image());
        }
        images[steps.size()] = reference.image();
        eventsAt[steps.size()] = reference.eventCount();
        final List<String> events = reference.rendered(0);
        assertEquals("two members, one event stream", events, second.rendered(0));

        for (int cut = 0; cut <= steps.size(); cut++) {
            final FrameReplica restored = FrameReplica.restore(images[cut]);
            assertArrayEquals("the restored image is the image, cut " + cut, images[cut], restored.image());
            for (int i = cut; i < steps.size(); i++) {
                restored.apply(steps.get(i));
            }
            assertEquals("events after cut " + cut, reference.rendered(eventsAt[cut]), restored.rendered(0));
            assertArrayEquals("final bytes after cut " + cut, images[steps.size()], restored.image());
        }
        return reference;
    }
}
