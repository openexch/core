// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.CoreRestoreRig.Encoders;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.OrderAckDecoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The leader does not wait for a slow follower. One that stands still while more than its window of log arrives loses
 * the log until its driver gives the image up (10 s), and says so: it is not ready. When the other follower goes away
 * in that time there is no majority and nothing is committed. The exchange comes back by itself once the slow one is
 * level again; every order sent in that time can be repeated under its request id and exists once.
 */
public class LostLogAndLostMemberClusterTest {
    private static final int PORT_BASE = 26400;
    private static final int USERS = 40;
    /** The orders placed before, by users 1 to 20; 11 to 20 are what the later users are compared with. */
    private static final int BEFORE = 20 * OrderLoad.ORDERS_PER_USER;
    private static final int ALL = USERS * OrderLoad.ORDERS_PER_USER;
    private static final long REPEAT = 1_000_000L;
    /** The image timeout, the election after it and the catch-up, on a busy machine. */
    private static final long BACK_WITHIN_MS = 30_000;

    /** Order id by request, from every ack; an ack that names another order for the same request is a second order. */
    private final Map<Long, Long> orderByRequest = new TreeMap<>();
    private final Set<Long> refused = new TreeSet<>();
    private final Set<String> reasons = new TreeSet<>();
    private final MessageHeaderDecoder header = new MessageHeaderDecoder();
    private final OrderAckDecoder ack = new OrderAckDecoder();
    private final OrderRejectDecoder reject = new OrderRejectDecoder();
    private final Encoders enc = new Encoders();
    private ShadowClusterRig rig;

    @Test(timeout = 400_000)
    public void theExchangeComesBackByItselfAndEveryOrderExistsOnce() throws Exception {
        try (ShadowClusterRig r = new ShadowClusterRig(PORT_BASE, "lost-log-lost-member", 3,
                ShadowClusterRig.SHORT_LOG_TERM, 0)) {
            rig = r;
            rig.bootAll();
            final Member l = rig.awaitLeader(null);
            final Member slow = rig.followerOtherThan(l, l);
            final Member gone = rig.followerOtherThan(l, slow);
            final OrderLoad load = OrderLoad.prepare(rig, l, USERS);
            for (int first = 1; first <= BEFORE; first += 20) {
                load.orders(rig, first, 20, TimeInForce.GTC, 0L);
                rig.awaitFollowersLevel();
            }
            rig.forget(load.gw);
            Client gw = gateway(l);

            loseTheLog(slow, gone, l, load.tool);
            final long stuckAt = commit(slow);
            rig.await(() -> !ServiceProbe.ready(slow.service), 3_000, () -> "a member without the log must not be ready: "
                    + ServiceProbe.readiness(slow.service));
            final String said = ServiceProbe.readiness(slow.service);
            assertEquals("the slow member has no log to go on with", stuckAt, commit(slow));

            rig.kill(gone);
            final long stopped = commit(l);
            final long t0 = System.nanoTime();
            int sent = 0;
            while (sent < ALL - BEFORE && System.nanoTime() - t0 < 1_000_000_000L) {
                if (offer(gw, BEFORE + 1 + sent, 0)) {
                    sent++;
                } else {
                    rig.pumpMs(1);
                }
            }
            assertTrue("orders are in flight", sent > 0);
            rig.await(() -> rig.live().stream().allMatch(m -> commit(m) > stopped), BACK_WITHIN_MS,
                    "the two members never went on by themselves; " + rig.roles());
            final long stoodMs = (System.nanoTime() - t0) / 1_000_000;
            assertTrue("nothing was committed for a while, or this did not test it: " + stoodMs + " ms", stoodMs > 1_000);
            rig.pumpMs(1_000);
            final int answered = orderByRequest.size();
            final String session = gw.session.closed() ? "closed: " + gw.in.closedBy : "open";

            // the clients come again, as they do after a cut session, and repeat every order they sent or wanted to send
            rig.forgetAll();
            final Member now = rig.awaitLeader(null);
            rig.services(now);
            rig.passStartCheck(now);
            gw = gateway(now);
            final long deadline = System.currentTimeMillis() + 120_000;
            final Set<Long> open = new TreeSet<>();
            for (long i = BEFORE + 1; i <= ALL; i++) {
                open.add(i);
            }
            final Client repeats = gw;
            while (!open.isEmpty()) {
                assertTrue("orders without an answer: " + open + ", refused with " + reasons,
                        System.currentTimeMillis() < deadline);
                refused.clear();
                acked.clear();
                for (final long i : open) {
                    rig.await(() -> offer(repeats, i, REPEAT), 30_000, "the repeat of order " + i + " is not taken");
                }
                rig.await(() -> acked.size() + refused.size() >= open.size(), 30_000, "a repeat has no answer");
                open.removeAll(acked);
                rig.pumpMs(open.isEmpty() ? 0 : 500);
            }
            assertEquals("one order for each request", ALL - BEFORE, new HashSet<>(orderByRequest.values()).size());
            assertEquals("no order is lost and none is there twice", ALL,
                    now.service.engine().orders().openOrderPlaces());

            rig.restart(gone);
            rig.awaitReady(gone, 120_000);
            rig.awaitReady(slow, 120_000);
            final Client tool = rig.connect(SessionClass.TOOL, now);
            for (int u = 11; u <= USERS; u++) {
                deposit(tool, u);
            }
            for (int u = BEFORE / OrderLoad.ORDERS_PER_USER + 1; u <= USERS; u++) {
                // the same ten orders in the same market: the same money is held
                assertEquals("the free balance of user " + u, tool.in.availableByUserAsset.get(balance(11 + (u - 1) % 5)),
                        tool.in.availableByUserAsset.get(balance(u)));
            }
            rig.awaitImagesEqual(now, slow, 60_000);
            rig.awaitImagesEqual(now, gone, 60_000);
            System.out.println("[lost-log] without the log the member said: " + said);
            System.out.println("[lost-log] nothing committed for " + stoodMs + " ms; " + sent + " orders in flight, "
                    + answered + " answered on the old session (" + session + "); leader " + l.id + " then " + now.id
                    + "; refusals on the way back " + reasons);
        }
    }

    private final Set<Long> acked = new HashSet<>();

    /** Holds {@code slow}'s service thread while three terms of log arrive; {@code other} follows, so commits go on. */
    private void loseTheLog(final Member slow, final Member other, final Member l, final Client tool) throws Exception {
        final CountDownLatch held = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final Thread hold = new Thread(() -> ServiceProbe.onServiceThread(slow.service, () -> {
            held.countDown();
            return release.await(30, TimeUnit.SECONDS);
        }, 60_000), "hold-slow");
        hold.start();
        try {
            assertTrue("the slow follower stands still", held.await(30, TimeUnit.SECONDS));
            for (int i = 0; i < 15; i++) {
                tool.deposits(100, null);
                final long commit = commit(l);
                rig.await(() -> commit(other) >= commit, 30_000, "the other follower reaches " + commit);
            }
        } finally {
            release.countDown();
            hold.join(60_000);
        }
        assertFalse("the slow follower's thread runs again", hold.isAlive());
        assertTrue("the slow follower is behind", commit(slow) < commit(l));
    }

    private Client gateway(final Member host) throws InterruptedException {
        final Client c = rig.connect(SessionClass.GATEWAY, host, (sid, ts, buffer, offset, length, h) -> {
            header.wrap(buffer, offset);
            if (header.templateId() == OrderAckDecoder.TEMPLATE_ID) {
                ack.wrapAndApplyHeader(buffer, offset, header);
                final long request = ack.correlationId() % REPEAT;
                final Long first = orderByRequest.putIfAbsent(request, ack.orderId());
                assertTrue("request " + request + " made order " + first + " and order " + ack.orderId(),
                        first == null || first == ack.orderId());
                acked.add(request);
            } else if (header.templateId() == OrderRejectDecoder.TEMPLATE_ID) {
                reject.wrapAndApplyHeader(buffer, offset, header);
                refused.add(reject.correlationId() % REPEAT);
                reasons.add(String.valueOf(reject.reason()));
            }
        });
        CoreRestoreRig.register(c.session, SessionClass.GATEWAY, false, false, rig.sessions());
        return c;
    }

    /** Order {@code n} as {@link OrderLoad#orders} places it, once; false when the cluster does not take it now. */
    private boolean offer(final Client c, final long n, final long corrBase) {
        final int i = (int)n - 1;
        final long user = 1 + i / OrderLoad.ORDERS_PER_USER;
        final int k = i % OrderLoad.ORDERS_PER_USER;
        final boolean buy = k % 2 == 0;
        final int market = CoreRestoreRig.marketOf(user);
        final int length = enc.limit(corrBase + n, user, n, market, buy, CoreRestoreRig.priceOf(market, buy, k / 2),
                ShadowClusterRig.ONE / 10, TimeInForce.GTC, 0L);
        return c.session.client.offer(enc.buf, 0, length) > 0;
    }

    private void deposit(final Client tool, final int user) {
        final long corr = 7_000_000L + user;
        CoreRestoreRig.offer(tool.session, enc.buf, enc.deposit(corr, user, CoreRestoreRig.usd(), ShadowClusterRig.ONE),
                rig.sessions());
        rig.await(() -> tool.in.lastDepositAckCorr == corr, 30_000, "the deposit of user " + user);
    }

    private static long balance(final int user) {
        return user * 64L + CoreRestoreRig.usd();
    }

    private static long commit(final Member m) {
        return m.cfg.consensusModuleContext().commitPositionCounter().get();
    }
}
