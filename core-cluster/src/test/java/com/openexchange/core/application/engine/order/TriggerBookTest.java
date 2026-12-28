// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import org.agrona.collections.LongArrayList;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The armed orders: what an add or remove costs, and the firing order against the old book, on a running and a restored engine. */
public class TriggerBookTest {

    private static final int MANY = 200_000;
    /** A split or merge on each of the three levels a tree of this size has, and the entry's own place. */
    private static final int MOST_MOVES = 4 * 64;
    private static final int SELL = OrderEngine.SIDE_SELL, BUY = OrderEngine.SIDE_BUY;

    private static CoreOrder armed(final long id, final int market, final int side, final int type, final long stopPrice) {
        final CoreOrder o = new CoreOrder();
        o.orderId = id;
        o.marketId = market;
        o.side = (byte) side;
        o.orderType = (byte) type;
        o.stopPrice = stopPrice;
        return o;
    }

    // ---------------------------------------------------------------- the cost

    /** Taken out from the front (a tick, a sweep), from the back and from anywhere (cancels), and put in again. */
    @Test
    public void nothingCostsMoreBecauseManyOrdersShareAPrice() {
        for (final int type : new int[] {OrderEngine.TYPE_STOP_LOSS, OrderEngine.TYPE_TRAILING_STOP}) {
            final List<CoreOrder> front = new ArrayList<>();
            for (int i = 0; i < MANY; i++) {
                front.add(armed(i + 1, 1, SELL, type, 100 * ONE));
            }
            final List<CoreOrder> back = new ArrayList<>(front);
            Collections.reverse(back);
            final List<CoreOrder> anywhere = new ArrayList<>(front);
            Collections.shuffle(anywhere, new Random(1));
            for (final List<CoreOrder> way : List.of(front, back, anywhere)) {
                final TriggerBook book = new TriggerBook();
                int most = 0;
                for (final CoreOrder o : way) {
                    book.add(o);
                    most = Math.max(most, book.lastMoves());
                }
                assertTrue("an add moved " + most, most <= MOST_MOVES);
                assertEquals(MANY, book.stopCount(1) + book.trailingCount(1));
                for (final CoreOrder o : way) {
                    book.remove(o);
                    most = Math.max(most, book.lastMoves());
                }
                assertTrue("a remove moved " + most, most <= MOST_MOVES);
                assertEquals(0, book.stopCount(1) + book.trailingCount(1));
            }
        }
    }

    /** Once it has been this large, the book lives from its own nodes. */
    @Test
    public void aBookThatFillsAndEmptiesAgainAllocatesNothing() {
        final com.sun.management.ThreadMXBean threads =
                (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
        final CoreOrder[] orders = new CoreOrder[10_000];
        for (int i = 0; i < orders.length; i++) {
            orders[i] = armed(i + 1, 1 + i % 2, i / 2 % 2, 3 + i / 4 % 3, (100 + i / 12 % 3) * ONE);
        }
        final TriggerBook book = new TriggerBook();
        final LongArrayList out = new LongArrayList();
        round(book, orders, out);
        threads.getCurrentThreadAllocatedBytes(); // its first call allocates
        final long before = threads.getCurrentThreadAllocatedBytes();
        for (int i = 0; i < 20; i++) {
            round(book, orders, out);
        }
        assertEquals(0L, threads.getCurrentThreadAllocatedBytes() - before);
    }

    private static void round(final TriggerBook book, final CoreOrder[] orders, final LongArrayList out) {
        for (final CoreOrder o : orders) {
            book.add(o);
        }
        for (int market = 1; market <= 2; market++) {
            out.clear();
            book.collectFiredStops(market, 100 * ONE, 102 * ONE, out);
            book.collectTrailing(market, out);
            if (out.size() != orders.length / 2) {
                throw new AssertionError("collected " + out.size());
            }
        }
        for (final CoreOrder o : orders) {
            book.remove(o);
        }
    }

    // ---------------------------------------------------------------- against the old book

    private static List<Long> sorted(final LongArrayList ids) {
        final List<Long> out = new ArrayList<>(ids);
        Collections.sort(out);
        return out;
    }

    @Test
    public void everyQuoteTakesTheOrdersTheOldBookTook() {
        for (long seed = 1; seed <= 30; seed++) {
            final Random random = new Random(seed);
            final ListTriggerBook old = new ListTriggerBook();
            final TriggerBook book = new TriggerBook();
            final List<CoreOrder> live = new ArrayList<>();
            final int prices = 1 + random.nextInt(seed % 2 == 0 ? 3 : 200);
            long id = 0;
            for (int step = 0; step < 6_000; step++) {
                final int what = random.nextInt(10);
                if (what < (step / 1_500 % 2 == 0 ? 8 : 3)) {
                    final int type = 3 + random.nextInt(3);
                    final CoreOrder o = armed(++id, 1 + random.nextInt(2), random.nextInt(2), type,
                            type == OrderEngine.TYPE_TRAILING_STOP ? 0L : 1 + random.nextInt(prices));
                    old.add(o);
                    book.add(o);
                    live.add(o);
                    if (random.nextInt(20) == 0) { // named twice, as a restore of a broken image would
                        old.add(o);
                        book.add(o);
                    }
                } else if (!live.isEmpty()) {
                    final CoreOrder o = live.remove(random.nextInt(3) == 0 ? 0 : random.nextInt(live.size()));
                    for (int twice = random.nextInt(20) == 0 ? 2 : 1; twice > 0; twice--) {
                        old.remove(o);
                        book.remove(o);
                    }
                    if (random.nextInt(4) == 0) { // back in, out of the order of the ids
                        old.add(o);
                        book.add(o);
                        live.add(o);
                    }
                }
                if (step % 7 != 0) {
                    continue;
                }
                final int market = 1 + random.nextInt(2);
                final long bid = random.nextInt(prices + 2), ask = random.nextInt(prices + 2);
                final LongArrayList was = new LongArrayList(), is = new LongArrayList();
                old.collectFiredStops(market, bid, ask, was);
                book.collectFiredStops(market, bid, ask, is);
                assertEquals("seed " + seed + " quote " + bid + "/" + ask, sorted(was), sorted(is));
                is.clear();
                book.collectTrailing(market, is);
                assertEquals("trailing orders in the order of their ids", new ArrayList<>(old.trailing(market)), new ArrayList<>(is));
                was.clear();
                is.clear();
                old.collectAll(market, was);
                book.collectAll(market, is);
                assertEquals(sorted(was), sorted(is));
                assertEquals(old.trailingCount(market), book.trailingCount(market));
                assertEquals(is.size() - book.trailingCount(market), book.stopCount(market)); // the old one counted one added twice as two
            }
        }
    }

    // ---------------------------------------------------------------- the engine

    private static List<Long> triggered(final V3Rig r) {
        final List<Long> out = new ArrayList<>();
        for (final CoreEngineEvent.OrderEvent e : r.all(CoreEngineEvent.OrderEvent.class)) {
            if (e.kind() == EventKind.TRIGGERED) {
                out.add(e.orderId());
            }
        }
        return out;
    }

    /** What the quote must fire, by the old book and the records as they are before the tick, ascending. */
    private static List<Long> expected(final V3Rig r, final long bid, final long ask) {
        final ListTriggerBook old = new ListTriggerBook();
        final LongArrayList out = new LongArrayList();
        r.engine.orders().orders().forEachByOrderId(o -> {
            if (o.status == 7) {
                old.add(o);
                if (o.orderType == OrderEngine.TYPE_TRAILING_STOP && o.trailingArmPrice != 0) {
                    final long quote = o.side == SELL ? bid : ask;
                    final long away = o.side == SELL ? o.trailingArmPrice - quote : quote - o.trailingArmPrice;
                    if (quote > 0 && away >= o.trailingDelta) {
                        out.addLong(o.orderId);
                    }
                }
            }
        });
        old.collectFiredStops(V3Rig.MKT, bid, ask, out);
        return sorted(out);
    }

    /**
     * Creates, cancels, amends, ends and ticks at random, few prices, on an engine that runs through and on one that is
     * restored from its snapshot again and again: both fire what the old book fires, in the same order, and stay equal.
     */
    @Test
    public void aRestoredEngineFiresInTheSameOrderAsTheRunningOne() {
        int fired = 0, most = 0;
        for (long seed = 1; seed <= 6; seed++) {
            final Random random = new Random(seed);
            final V3Rig running = ReleaseTestSupport.funded();
            V3Rig restored = running.fork();
            final List<Long> live = new ArrayList<>();
            long version = 0;
            for (int step = 0; step < 1_500; step++) {
                if (step % 97 == 0) {
                    restored = restored.fork();
                }
                final int what = random.nextInt(20), pick = random.nextInt(1 << 20);
                final long a = random.nextInt(4), b = random.nextInt(4);
                final int side = random.nextInt(2), type = 3 + random.nextInt(3);
                final boolean ends = random.nextInt(4) == 0;
                final long bid = (96 + a) * ONE, ask = (100 + b) * ONE;
                final List<Long> want = what == 0 ? expected(running, bid, ask) : null;
                version += what == 0 ? 1 : 0;
                long id = 0;
                for (final V3Rig r : new V3Rig[] {running, restored}) {
                    r.now += 300_000;
                    r.mark();
                    if (what == 0) {
                        r.tick(version, bid, ask, V3Rig.EPOCH);
                        assertEquals("seed " + seed + " step " + step, want, triggered(r));
                    } else if (what < 14) {
                        final CreateOrderCommand c = r.limit(3, side, type == OrderEngine.TYPE_STOP_LIMIT ? 100 * ONE : 0L, ONE / 100);
                        c.orderType = type;
                        if (type == OrderEngine.TYPE_TRAILING_STOP) {
                            c.trailingDelta = ONE + a * ONE / 2;
                            c.budget = side == BUY ? 2 * ONE : 0L;
                        } else {
                            c.stopPrice = side == SELL ? (94 + a) * ONE : (102 + a) * ONE;
                        }
                        if (ends) {
                            c.timeInForce = OrderEngine.TIF_GTD;
                            c.expiresAtUs = r.now + 20_000_000L + a * 1_000_000L;
                        }
                        final long next = Math.max(1L, r.engine.getNextOrderId());
                        r.engine.orders().applyCreate(c, r.now);
                        id = r.order(next) == null ? 0 : next;
                    } else if (what < 17 && !live.isEmpty()) {
                        final long order = live.get(pick % live.size());
                        final var c = new com.openexchange.core.domain.commands.CancelOrderCommand();
                        c.reset();
                        c.userId = 3;
                        c.orderId = order;
                        c.requestIdHigh = 0xCA;
                        c.requestIdLow = step;
                        r.engine.orders().applyCancel(c, r.now);
                    } else if (what < 18 && !live.isEmpty()) {
                        r.amend(3, live.get(pick % live.size()), 99 * ONE, ONE / 50);
                    } else {
                        r.engine.sweep(r.now);
                    }
                }
                assertEquals("seed " + seed + " step " + step, running.renders(), restored.renders());
                if (id != 0) {
                    live.add(id);
                }
                if (want != null) {
                    fired += want.size();
                    most = Math.max(most, want.size());
                }
                live.removeIf(o -> running.order(o) == null);
            }
            assertArrayEquals("seed " + seed, ReleaseTestSupport.image(running.engine), ReleaseTestSupport.image(restored.engine));
        }
        assertTrue("fired " + fired + ", at most " + most + " in one tick", fired > 500 && most > 5);
    }
}
