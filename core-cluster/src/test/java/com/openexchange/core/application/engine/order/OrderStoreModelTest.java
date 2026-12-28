// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.domain.CoreOrderView;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/** The order store against the version on growing hash maps, and the bound on what one order moves. */
public class OrderStoreModelTest {

    private static final KeyHash HASH = new KeyHash(5L, 6L);

    private static CoreOrder fill(final CoreOrder o, final long id, final long user, final long high, final long low) {
        o.orderId = id;
        o.userId = user;
        o.clientOrderIdHigh = high;
        o.clientOrderIdLow = low;
        return o;
    }

    /** One id of the order twice: through both stores, with their own records. */
    private static boolean refused(final Runnable r) {
        try {
            r.run();
            return false;
        } catch (final IllegalStateException e) {
            return true;
        }
    }

    @Test
    public void longRandomRunsMatchTheHashMapVersion() {
        for (long seed = 1; seed <= 12; seed++) {
            final Random random = new Random(seed);
            final HashMapOrderStore old = new HashMapOrderStore();
            final OrderStore store = new OrderStore(RowIndex.STEP, HASH);
            final List<Long> live = new ArrayList<>();
            final int users = seed % 2 == 0 ? 3 : 3_000;
            long next = 1;
            for (int i = 0; i < 60_000; i++) {
                final long user = 1 + random.nextInt(users);
                final long high = random.nextInt(2);
                final long low = random.nextInt(2_000);
                final boolean draining = i / 10_000 % 3 == 2;
                final int what = random.nextInt(100);
                if (live.isEmpty() || what < (draining ? 15 : 55)) {
                    final long holder = old.activeByClientId(user, high, low);
                    if (holder == 0) {
                        final long id = next++;
                        old.add(fill(old.acquire(), id, user, high, low));
                        store.add(fill(store.acquire(), id, user, high, low));
                        assertTrue(store.lastMoves() <= RowIndex.MOST_MOVES);
                        live.add(id);
                    }
                } else {
                    final int at = random.nextInt(live.size());
                    final long id = live.get(at);
                    final CoreOrder a = old.get(id);
                    final CoreOrder b = store.get(id);
                    if (what < 90) {
                        old.remove(a);
                        store.remove(b);
                        live.set(at, live.get(live.size() - 1));
                        live.remove(live.size() - 1);
                    } else if (a.hasPendingClientOrderId()) {
                        final boolean resolves = random.nextBoolean();
                        for (final CoreOrder o : new CoreOrder[] {a, b}) {
                            if (resolves && o == a) {
                                old.adoptPendingClientId(o);
                            } else if (resolves) {
                                store.adoptPendingClientId(o);
                            } else if (o == a) {
                                old.releasePendingClientId(o);
                            } else {
                                store.releasePendingClientId(o);
                            }
                            o.pendingClientOrderIdHigh = 0;
                            o.pendingClientOrderIdLow = 0;
                        }
                    } else {
                        for (final CoreOrder o : new CoreOrder[] {a, b}) {
                            o.pendingClientOrderIdHigh = high;
                            o.pendingClientOrderIdLow = low;
                        }
                        if (a.hasPendingClientOrderId()) {
                            final boolean refused = refused(() -> old.reservePendingClientId(a));
                            assertEquals(refused, refused(() -> store.reservePendingClientId(b)));
                            if (refused) {
                                a.pendingClientOrderIdHigh = b.pendingClientOrderIdHigh = 0;
                                a.pendingClientOrderIdLow = b.pendingClientOrderIdLow = 0;
                            }
                        }
                    }
                }
                assertEquals(old.size(), store.size());
                assertEquals(old.openCount(user), store.openCount(user));
                assertEquals(old.activeByClientId(user, high, low), store.activeByClientId(user, high, low));
                assertEquals(old.acceptedByClientId(user, high, low), store.acceptedByClientId(user, high, low));
                final long id = 1 + random.nextInt((int) next);
                assertEquals(old.get(id) == null, store.get(id) == null);
                if (i % 50 == 0) {
                    final long after = random.nextInt((int) next + 1) - 1;
                    final CoreOrderView[] page = new CoreOrderView[random.nextInt(200) + 1];
                    for (final long who : new long[] {0L, user, 1_000_000L}) {
                        final List<Long> want = new ArrayList<>();
                        old.forEachByOrderId(o -> {
                            if (o.orderId > after && (who == 0L || o.userId == who) && want.size() < page.length) {
                                want.add(o.orderId);
                            }
                        });
                        final int n = store.above(who, after, page);
                        assertEquals(want, java.util.Arrays.stream(page, 0, n).map(CoreOrderView::orderId).toList());
                    }
                }
                if (i % 5_000 == 4_999) {
                    final List<String> x = new ArrayList<>();
                    final List<String> y = new ArrayList<>();
                    old.forEachByOrderId(o -> x.add(render(o)));
                    store.forEachByOrderId(o -> y.add(render(o)));
                    assertEquals(x, y);
                }
            }
        }
    }

    private static String render(final CoreOrder o) {
        return o.orderId + " " + o.userId + " " + o.clientOrderIdHigh + "/" + o.clientOrderIdLow + " "
                + o.pendingClientOrderIdHigh + "/" + o.pendingClientOrderIdLow;
    }

    @Test
    public void aRemovedRecordIsClearedAndIsTheNextOneHandedOut() {
        final OrderStore store = new OrderStore();
        final CoreOrder o = fill(store.acquire(), 7, 1, 1, 1);
        store.add(o);
        assertSame(o, store.get(7));
        store.remove(o);
        assertNull(store.get(7));
        assertEquals(0, o.orderId);
        assertSame(o, store.acquire());
    }

    /** An order numbered 0 (only a broken image has one) gives up its own reserved id, never another order's. */
    @Test
    public void releasingAReservedIdLeavesAnotherOrdersId() {
        final OrderStore store = new OrderStore();
        final CoreOrder zero = fill(store.acquire(), 0, 1, 0, 0);
        store.add(zero);
        store.add(fill(store.acquire(), 8, 1, 1, 5));
        zero.pendingClientOrderIdHigh = 1;
        zero.pendingClientOrderIdLow = 5;
        store.releasePendingClientId(zero);
        assertEquals(8, store.activeByClientId(1, 1, 5));
    }

    /** The longest walk to the start of a page, while orders are added in order and leave from anywhere. */
    private static int longestWalk(final int gap) {
        final java.util.TreeMap<Long, Integer> rows = new java.util.TreeMap<>();
        final UserOrders lists = new UserOrders(RowIndex.STEP, HASH, gap, id -> rows.get(id));
        final Random random = new Random(3);
        int longest = 0;
        for (long id = 1; id <= 60_000; id++) {
            rows.put(id, lists.add(id, 1 + id % 2));
            if (random.nextInt(3) > 0) {
                final Long below = rows.floorKey(1L + random.nextInt((int) id));
                lists.remove(rows.remove(below == null ? rows.firstKey() : below));
            }
            final long after = random.nextInt((int) id + 2) - 1;
            for (int user = 1; user <= 2; user++) {
                final int who = user;
                final Long want = rows.tailMap(after, false).keySet().stream().filter(o -> 1 + o % 2 == who)
                        .findFirst().orElse(null);
                final int row = lists.firstAbove(user, after);
                assertEquals(want == null ? 0 : (int) rows.get(want), row);
                longest = Math.max(longest, lists.lastWalk());
            }
        }
        return longest;
    }

    @Test
    public void aPageStartsWithinOneGap() {
        assertTrue(longestWalk(UserOrders.GAP) <= UserOrders.GAP);
    }

    @Test
    public void controlWithoutTheTreeAPageWalksTheList() {
        assertTrue(longestWalk(Integer.MAX_VALUE) > 5_000);
    }

    private static int mostMoves(final int step) {
        final OrderStore store = new OrderStore(step, HASH);
        int most = 0;
        for (int i = 1; i <= 100_000; i++) {
            store.add(fill(store.acquire(), i, i, 1, i));
            most = Math.max(most, store.lastMoves());
        }
        return most;
    }

    @Test
    public void growthMovesAFewRowsPerOrder() {
        assertTrue(mostMoves(RowIndex.STEP) <= RowIndex.MOST_MOVES);
    }

    @Test
    public void controlWithoutTheBoundOneOrderMovesTheTable() {
        assertTrue(mostMoves(Integer.MAX_VALUE) > 25_000);
    }
}
