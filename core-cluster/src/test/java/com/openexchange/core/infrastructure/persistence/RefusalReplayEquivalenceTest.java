// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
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
 * money request budgets and the any-user rule of the exchange-wide reads, each refused and then passed. A second
 * member replaying it, and a member restored from the image at every cut and fed the rest, end with the same events and
 * byte-identical state.
 */
public class RefusalReplayEquivalenceTest {

    private static final long ONE = 100_000_000L;
    private static final long MAX_PRICE = 1_000L * ONE;
    private static final long ADMIN = 71;
    private static final long SCOPED_ADMIN = 72;
    private static final long SCOPED_FORWARDER = 73;
    private static final long FORWARDER = 74;
    private static final long BRIDGE = 75;
    private static final int ORDERS_PER_SEC = 3;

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

    private void service(final SessionClass cls, final long session) {
        step(CoreFrameStory.Kind.OPEN_SESSION,
                ClusterPrincipal.anyUser(CoreSessionClasses.toKit(cls), (int) session).encode(), session);
        step(CoreFrameStory.Kind.FRAME, enc.register(session, cls), session);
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
        service(SessionClass.FORWARDER, FORWARDER);
        service(SessionClass.BRIDGE, BRIDGE);
        frame(enc.limits(4, 1, 60_000L, 900_000L, 1_024));
        frame(enc.gate(3, 0, true));
        frame(enc.riskConfig(5, 1, 1, ORDERS_PER_SEC, 500, 0));
        step(CoreFrameStory.Kind.OPEN_SESSION,
                ClusterPrincipal.anyUser(CoreSessionClasses.toKit(SessionClass.ADMIN), 1).encode(), ADMIN);
        step(CoreFrameStory.Kind.OPEN_SESSION,
                ClusterPrincipal.forUsers(CoreSessionClasses.toKit(SessionClass.ADMIN), 2, 1L).encode(), SCOPED_ADMIN);
        frame(enc.deposit(5, 0, 0, ONE, 0xD0L, 1));                            // no such user: refused
        frame(enc.deposit(6, -7, 0, ONE, 0xD0L, 2));                           // no such user: refused
        money(10, 2 * ORDERS_PER_SEC);
        create(1);
        money(20, 2);
        create(2);
        frame(enc.withdraw(7, 1, 0, ONE, 0xD0L, 40));
        create(3);
        create(4);                                                            // the fourth order: over the rate limit, not remembered
        for (final long session : new long[] {SCOPED_ADMIN, ADMIN}) {
            step(CoreFrameStory.Kind.FRAME, enc.ledgerPage(8, 0L, 0L, 4_096), session);
        }
        step(CoreFrameStory.Kind.OPEN_SESSION, ClusterPrincipal.forUsers(
                CoreSessionClasses.toKit(SessionClass.FORWARDER), 3, 1L).encode(), SCOPED_FORWARDER);
        step(CoreFrameStory.Kind.FRAME, enc.register(10, SessionClass.FORWARDER), SCOPED_FORWARDER);
        step(CoreFrameStory.Kind.FRAME, enc.pendingDispatch(11, 0L, 16), SCOPED_FORWARDER);
        now += 900_000_000L;                                                  // every remembered request expires, orders and money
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

    @Test
    public void replayAndRestoreAtEveryCutGiveTheSameBytes() {
        final List<CoreFrameStory.Step> steps = build();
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

        // the log met every rule, refused and passed
        assertEquals(1, reference.engine.coreConfig().adoptedCount());
        assertNull(reference.engine.account(0));
        assertNull(reference.engine.account(-7));
        assertNotNull(reference.engine.account(1));
        assertEquals("two deposits, a ledger page and a pending dispatch replay refused", 4L, reference.engine.getUnauthorisedCount());
        assertEquals("one order over the rate limit: " + events, 1, count(events, "RATE_LIMIT"));
        assertEquals("orders 1, 2, 3 and the one after the expiry", 4, reference.engine.orders().orders().size());
        assertEquals(2, reference.engine.orders().requests().size());
        assertEquals(0L, reference.dropTotal());

        for (int cut = 0; cut <= steps.size(); cut++) {
            final FrameReplica restored = FrameReplica.restore(images[cut]);
            assertArrayEquals("the restored image is the image, cut " + cut, images[cut], restored.image());
            for (int i = cut; i < steps.size(); i++) {
                restored.apply(steps.get(i));
            }
            assertEquals("events after cut " + cut, withoutChangedAt(reference.rendered(eventsAt[cut])),
                    withoutChangedAt(restored.rendered(0)));
            assertArrayEquals("final bytes after cut " + cut, images[steps.size()], restored.image());
        }
        assertTrue("cuts on both sides of every rule", steps.size() > 25);
    }

    /** A restored member does not know when the ledger last changed before its snapshot: it may answer a later position. */
    private static List<String> withoutChangedAt(final List<String> events) {
        return events.stream().map(e -> e.replaceAll("changedAt=\\d+", "changedAt=*")).toList();
    }
}
