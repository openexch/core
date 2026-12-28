// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.CoreOrderView;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * RequestOrderSnapshot (53) against the walk over all orders it replaced: the same rows, the same order, the same end
 * frame, for one user and for all, from any cursor, on the engine that took the orders and on one restored from its image.
 */
public class OrderListingTest {

    /** The reply as the walk over every live order in id order built it. */
    private static List<String> walk(final CoreEngine engine, final long userId, final long from) {
        final RecordingCoreSink sink = new RecordingCoreSink();
        final CoreOrderView[] page = new CoreOrderView[OrderEngine.ORDER_SNAPSHOT_PAGE];
        final int[] n = {0};
        final long[] lastId = {0L};
        final boolean[] more = {false};
        engine.orders().orders().forEachByOrderId(o -> {
            if (o.orderId <= from || (userId != 0 && o.userId != userId)) {
                return;
            }
            if (n[0] == OrderEngine.ORDER_SNAPSHOT_PAGE) {
                more[0] = true;
                return;
            }
            page[n[0]++] = o;
            lastId[0] = o.orderId;
        });
        if (n[0] > 0) {
            sink.onOrderSnapshotBatch(9L, page, n[0]);
        }
        sink.onOrderSnapshotEnd(9L, n[0], more[0] ? lastId[0] : 0L, engine.getLogPosition());
        return sink.events().stream().map(CoreEngineEvent::render).toList();
    }

    private static List<String> reply(final CoreEngine engine, final long userId, final long from) {
        final RecordingCoreSink sink = (RecordingCoreSink) engine.eventSink();
        final int before = sink.events().size();
        engine.orders().applyRequestOrderSnapshot(9L, userId, from, true);
        return sink.events().subList(before, sink.events().size()).stream().map(CoreEngineEvent::render).toList();
    }

    /** Every page of every user and of all, from the start to the end, and pages from random cursors. */
    private static int same(final String when, final CoreEngine engine, final int users, final Random random) {
        int rows = 0;
        for (int user = 0; user <= users + 1; user++) { // the last one has no order
            long from = 0;
            while (true) {
                final List<String> want = walk(engine, user, from);
                assertEquals(when + ", user " + user + " above " + from, want, reply(engine, user, from));
                rows += want.size() - 1;
                final RecordingCoreSink sink = (RecordingCoreSink) engine.eventSink();
                final long next = ((CoreEngineEvent.OrderSnapshotEnd) sink.events().get(sink.events().size() - 1)).nextOrderId();
                if (next == 0) {
                    break;
                }
                assertTrue(next > from);
                from = next;
            }
            for (final long cursor : new long[] {random.nextInt((int) engine.getNextOrderId() + 1), -1, Long.MAX_VALUE}) {
                assertEquals(walk(engine, user, cursor), reply(engine, user, cursor));
            }
        }
        return rows;
    }

    private static List<Long> live(final CoreEngine engine) {
        final List<Long> out = new ArrayList<>();
        engine.orders().orders().forEachByOrderId(o -> out.add(o.orderId));
        return out;
    }

    /**
     * Creates, acks, trades, cancels, amends and expiries of the fuzz driver; and at times on a restored copy: a quarantine
     * of some live orders, an operator's exit from some of these, every GTD order expired, and restored once more.
     */
    @Test
    public void everyPageIsThatOfTheWalkThroughARandomLife() {
        int rows = 0;
        int quarantined = 0;
        int most = 0;
        for (long seed = 1; seed <= 8; seed++) {
            final OrderFuzzDriver fuzz = new OrderFuzzDriver(seed);
            final Random random = new Random(seed);
            for (int i = 0; i < 1_500; i++) {
                fuzz.step(i);
                if (i % 10 != 0) {
                    continue;
                }
                rows += same("seed " + seed + " step " + i, fuzz.r.engine, OrderFuzzHarness.USERS, random);
                most = Math.max(most, fuzz.r.orders.orders().size());
                if (i % 50 != 0) {
                    continue;
                }
                final CoreEngine copy = RecordedCatalogTest.restore(RecordedCatalogTest.image(fuzz.r.engine));
                rows += same("restored, seed " + seed + " step " + i, copy, OrderFuzzHarness.USERS, random);
                for (final long id : live(copy)) {
                    if (random.nextInt(3) > 0) {
                        continue;
                    }
                    copy.orders().applyQuarantine(1L, id, fuzz.r.now);
                    quarantined++;
                    if (random.nextBoolean()) {
                        final CancelOrderCommand exit = new CancelOrderCommand();
                        exit.reset();
                        exit.userId = copy.orders().orders().get(id).userId;
                        exit.orderId = id;
                        exit.requestIdHigh = 0xE1L;
                        exit.requestIdLow = id;
                        copy.orders().applyQuarantineExit(exit, fuzz.r.now);
                    }
                }
                rows += same("quarantined, seed " + seed + " step " + i, copy, OrderFuzzHarness.USERS, random);
                copy.sweep(fuzz.r.now + 10_000_000L);
                rows += same("expired, seed " + seed + " step " + i, copy, OrderFuzzHarness.USERS, random);
                final byte[] image = RecordedCatalogTest.image(copy);
                final CoreEngine again = RecordedCatalogTest.restore(image);
                rows += same("restored again, seed " + seed + " step " + i, again, OrderFuzzHarness.USERS, random);
                assertArrayEquals("the lists are not in the image", image, RecordedCatalogTest.image(again));
            }
        }
        assertTrue("rows compared: " + rows, rows > 10_000);
        assertTrue("quarantined: " + quarantined, quarantined > 100);
        assertTrue("live at once: " + most, most > 10);
    }

    /** More orders than a page holds, of one user and of all, with holes, before and after a restore, and orders that follow it. */
    @Test
    public void manyPagesBeforeAndAfterARestore() {
        final OrderRig r = OrderRig.openWithCapacity(8_192);
        final RiskConfigSetCommand risk = r.riskConfig(1, 1);
        risk.maxOpenOrders = 5_000;
        risk.maxOrdersPerSec = 50_000;
        risk.maxOrdersPerMin = 50_000;
        r.setRisk(risk);
        for (int user = 1; user <= 3; user++) {
            r.deposit(user, USD, 100_000 * ONE);
        }
        final Random random = new Random(4);
        for (int i = 0; i < 6_000; i++) {
            final CreateOrderCommand c = r.limit(random.nextInt(4) == 0 ? 2 + random.nextInt(2) : 1, 1, 0, ONE, ONE);
            r.create(c);
            final long id = r.engine.getNextOrderId() - 1;
            OutcomeFeed.ack(r, id, 1_000_000L + id);
        }
        assertEquals(6_000, r.orders.orders().size());
        for (final long id : live(r.engine)) {
            if (random.nextInt(3) == 0 || (id > 2_000 && id < 3_500)) { // and a wide hole
                r.cancel(r.orders.orders().get(id).userId, id);
                OutcomeFeed.terminal(r, id, 1_000_000L + id, OrderStatus.CANCELLED.code());
            }
        }
        assertTrue("" + r.orders.orders().openCount(1), r.orders.orders().openCount(1) > 3 * OrderEngine.ORDER_SNAPSHOT_PAGE);
        final int rows = same("built", r.engine, 3, random);
        assertEquals(2 * r.orders.orders().size(), rows);
        final CoreEngine copy = RecordedCatalogTest.restore(RecordedCatalogTest.image(r.engine));
        assertEquals(rows, same("restored", copy, 3, random));
        for (int i = 0; i < 700; i++) {
            final CreateOrderCommand c = r.limit(1 + i % 3, 1, 0, ONE, ONE);
            r.create(c);
            copy.orders().applyCreate(c, r.now);
        }
        assertEquals(same("built, and more", r.engine, 3, random), same("restored, and more", copy, 3, random));
        assertArrayEquals(RecordedCatalogTest.image(r.engine), RecordedCatalogTest.image(copy));
    }
}
