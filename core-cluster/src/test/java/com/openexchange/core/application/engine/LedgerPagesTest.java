// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import com.openexchange.core.infrastructure.publisher.SessionEgressQueue;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The ledger in pages: who a page names, where it ends, and that no change of a balance or a hold goes unmarked. */
public class LedgerPagesTest {

    private static final int USERS = 12;

    private long position = 1_000L;

    private void entry(final V3Rig r) {
        position += 32;
        r.engine.setLogPosition(position);
    }

    private List<CoreEngineEvent> ask(final V3Rig r, final long changedSince, final long after, final int maxRows) {
        entry(r);
        r.mark();
        r.engine.requestLedgerPage(1L, changedSince, after, maxRows);
        return r.events();
    }

    private static List<Long> users(final List<CoreEngineEvent> events) {
        return events.stream().filter(e -> e instanceof CoreEngineEvent.LedgerUser)
                .map(e -> ((CoreEngineEvent.LedgerUser) e).userId()).toList();
    }

    private static CoreEngineEvent.LedgerPageEnd end(final List<CoreEngineEvent> events) {
        return (CoreEngineEvent.LedgerPageEnd) events.get(events.size() - 1);
    }

    private static Map<Long, String> state(final CoreEngine engine) {
        final Map<Long, String> out = new HashMap<>();
        engine.forEachAccount(a -> {
            final StringBuilder b = new StringBuilder();
            a.forEachNonZeroBalance((asset, available, locked) -> b.append(asset).append(' ').append(available).append(' ')
                    .append(locked).append(';'));
            a.forEachHoldByOrderId((order, asset, left) -> b.append(order).append(' ').append(asset).append(' ').append(left)
                    .append(';'));
            out.put(a.userId(), b.toString());
        });
        return out;
    }

    /** Every kind of money command, one per entry: whoever has another state after it is named as changed at it. */
    @Test
    public void whoeverChangedInAnEntryIsNamedForIt() {
        final Map<String, Integer> kinds = new HashMap<>();
        for (int seed = 1; seed <= 30; seed++) {
            final Random random = new Random(seed);
            final V3Rig r = V3Rig.open();
            for (int u = 1; u <= USERS; u++) {
                entry(r);
                r.deposit(u, USD, 100_000 * ONE);
                r.deposit(u, BTC, 1_000 * ONE);
            }
            final List<long[]> open = new ArrayList<>(); // orderId, user, leg, side
            long tradeId = 0;
            for (int i = 0; i < 400; i++) {
                final Map<Long, String> before = state(r.engine);
                entry(r);
                final long at = position;
                final long user = 1 + random.nextInt(USERS);
                final String kind;
                switch (random.nextInt(6)) {
                    case 0 -> {
                        kind = "deposit";
                        r.deposit(user, BTC, 1 + random.nextInt(1_000));
                    }
                    case 1 -> {
                        kind = "withdraw";
                        final WithdrawCommand w = new WithdrawCommand();
                        w.reset();
                        w.setUserId(user);
                        w.setAssetId(USD);
                        w.setAmount(1 + random.nextInt(1_000));
                        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
                    }
                    case 2, 3 -> {
                        kind = "create";
                        final int side = random.nextInt(2);
                        final long id = r.create(r.limit(user, side, 100 * ONE, ONE));
                        r.ack(id, 0, 1_000 + id);
                        open.add(new long[] {id, user, 1_000 + id, side});
                    }
                    case 4 -> {
                        final long[] b = open.stream().filter(o -> o[3] == 0).findFirst().orElse(null);
                        final long[] s = b == null ? null
                                : open.stream().filter(o -> o[3] == 1 && o[1] != b[1]).findFirst().orElse(null);
                        if (s == null) {
                            continue;
                        }
                        final boolean full = random.nextBoolean();
                        kind = full ? "fill" : "partial fill";
                        final long left = Math.min(r.order(b[0]).remainingQty(), r.order(s[0]).remainingQty());
                        r.trade(++tradeId, b[0], b[2], b[1], s[0], s[2], s[1], 100 * ONE, full ? left : Math.max(1, left / 3),
                                true);
                        open.removeIf(o -> r.order(o[0]) == null || r.order(o[0]).remainingQty() == 0);
                    }
                    default -> {
                        if (open.isEmpty()) {
                            continue;
                        }
                        kind = "cancel";
                        final long[] o = open.remove(random.nextInt(open.size()));
                        r.terminal(o[0], o[2], o[1], V3Rig.ME_CANCELLED, 0);
                    }
                }
                final Map<Long, String> after = state(r.engine);
                final TreeSet<Long> changed = new TreeSet<>();
                after.forEach((u, s) -> {
                    if (!s.equals(before.get(u))) {
                        changed.add(u);
                    }
                });
                if (!changed.isEmpty()) {
                    kinds.merge(kind, 1, Integer::sum);
                }
                final List<CoreEngineEvent> answer = ask(r, at - 1, 0L, 65_536);
                assertEquals("seed " + seed + " step " + i + " " + kind, List.copyOf(changed), users(answer));
                assertTrue(kind, changed.isEmpty() || end(answer).ledgerChangedAt() == at);
            }
        }
        assertEquals("every kind moved money: " + kinds, 6, kinds.size());
    }

    @Test
    public void pagesEndAtAUserAndNameEveryUserOnce() {
        final V3Rig r = V3Rig.open();
        final Random random = new Random(7);
        final TreeSet<Long> all = new TreeSet<>();
        long after = 0;
        for (int round = 0; round < 3; round++) { // new users come in any order, also below the ones already read
            for (int i = 0; i < 50; i++) {
                final long user = 1 + random.nextInt(1_000_000);
                entry(r);
                r.deposit(user, USD, ONE);
                all.add(user);
            }
            final List<Long> named = new ArrayList<>();
            after = 0;
            do {
                final List<CoreEngineEvent> page = ask(r, 0L, after, 7);
                assertTrue("two rows each, three users fit in seven", users(page).size() <= 3);
                named.addAll(users(page));
                after = end(page).nextUserId();
            } while (after != 0);
            assertEquals(List.copyOf(all), named);
        }
    }

    /** A member that restored a snapshot has other blocks and names the same users in the same pages, also after new ones. */
    @Test
    public void aRestoredMemberServesTheSamePages() {
        final V3Rig live = V3Rig.open();
        final Random random = new Random(11);
        final TreeSet<Long> all = new TreeSet<>();
        for (int i = 0; i < 5_000; i++) {
            final long user = 1 + random.nextInt(1 << 30);
            entry(live);
            live.deposit(user, USD, ONE);
            all.add(user);
        }
        final V3Rig restored = live.fork();
        for (int i = 0; i < 3_000; i++) {
            final long user = 1 + random.nextInt(1 << 30);
            position += 32;
            for (final V3Rig r : List.of(live, restored)) {
                r.engine.setLogPosition(position);
                r.deposit(user, USD, ONE);
            }
            all.add(user);
        }
        final List<Long> named = new ArrayList<>();
        long after = 0;
        do {
            final List<CoreEngineEvent> page = ask(live, 0L, after, 1_000);
            position -= 32; // the same entry on both members
            final List<CoreEngineEvent> other = ask(restored, 0L, after, 1_000);
            assertEquals(users(page), users(other));
            assertEquals(end(page).nextUserId(), end(other).nextUserId());
            named.addAll(users(page));
            after = end(page).nextUserId();
        } while (after != 0);
        assertEquals(List.copyOf(all), named);
        final ExpandableArrayBuffer a = new ExpandableArrayBuffer();
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(live.engine, a, 0);
        assertEquals(length, BalanceSnapshotCodec.serialize(restored.engine, b, 0));
        assertEquals("and writes the same snapshot", a, b);
    }

    @Test
    public void aUserLargerThanThePageIsAPageOfItsOwn() {
        final V3Rig r = V3Rig.open();
        for (long u = 1; u <= 3; u++) {
            entry(r);
            r.deposit(u, USD, 1_000 * ONE);
        }
        holds(r.engine.account(2), 50);
        assertEquals(List.of(1L), users(ask(r, 0L, 0L, 10)));
        final List<CoreEngineEvent> big = ask(r, 0L, 1L, 10);
        assertEquals(List.of(2L), users(big));
        assertEquals(50, end(big).holds());
        assertEquals("and the next page goes on after it", 2L, end(big).nextUserId());
        assertEquals(List.of(3L), users(ask(r, 0L, 2L, 10)));
    }

    private static void holds(final Account a, final int count) {
        for (int i = 0; i < count; i++) {
            a.hold(5_000_000L + i, USD, 1L);
        }
    }

    @Test
    public void whatItCannotAnswerIsRefusedWithNoRow() {
        final V3Rig r = V3Rig.open();
        entry(r);
        r.deposit(9, USD, 1_000 * ONE);
        assertRefused(ask(r, 0L, 0L, 0), 0L, 0L);
        assertRefused(ask(r, 0L, 0L, LedgerPages.MAX_ROWS + 1), 0L, LedgerPages.MAX_ROWS + 1);
        assertRefused(ask(r, -1L, 0L, 10), 0L, -1L);
        assertRefused(ask(r, 0L, -5L, 10), 0L, -5L);
        holds(r.engine.account(9), LedgerPages.MAX_ROWS - 1); // with the user and its one balance: one row too many
        assertRefused(ask(r, 0L, 0L, 10), 9L, LedgerPages.MAX_ROWS + 1);
    }

    private static void assertRefused(final List<CoreEngineEvent> events, final long user, final long detail) {
        assertEquals(events.toString(), 1, events.size());
        final CoreEngineEvent.OrderReject reject = (CoreEngineEvent.OrderReject) events.get(0);
        assertEquals(86, reject.refTemplateId());
        assertEquals(CoreRejectReason.INVALID, reject.reason());
        assertEquals(user, reject.userId());
        assertEquals(detail, reject.detail());
    }

    /**
     * The largest answer there is, to a session that takes nothing yet: the egress queue holds it, in under half of the
     * size at which it would close the session.
     */
    @Test
    public void theLargestAnswerFitsTheEgressQueueOfABlockedSession() {
        final V3Rig r = V3Rig.open();
        entry(r);
        r.deposit(1, USD, 1_000 * ONE);
        holds(r.engine.account(1), LedgerPages.MAX_ROWS - 2);
        final SessionEgressQueue queue = new SessionEgressQueue(null);
        final long[] bytes = {0L};
        final int[] longest = {0};
        r.engine.setEventSink(new CoreEventPublisher((buffer, offset, length, channel, routing) -> {
            assertTrue("queued at " + bytes[0], queue.append(buffer, offset, length));
            bytes[0] += org.agrona.BitUtil.align(length + 8, 8);
            longest[0] = Math.max(longest[0], length);
        }));
        entry(r);
        r.engine.requestLedgerPage(1L, 0L, 0L, 1);
        assertTrue("rows went out: " + bytes[0], bytes[0] > LedgerPages.MAX_ROWS * 28L);
        assertTrue("under half of 16 MiB: " + bytes[0], bytes[0] < (1L << 24) / 2);
        assertTrue("one fragment: " + longest[0], longest[0] <= CoreEventPublisher.LEDGER_FRAME_MAX);
    }
}
