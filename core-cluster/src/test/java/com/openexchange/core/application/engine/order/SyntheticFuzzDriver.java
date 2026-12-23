// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Predicate;

import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;

/**
 * Seeded generator of LEGAL operations for {@link SyntheticFuzzTest} (contract sections 1-3 on the
 * machinery). Each operation predicts from the records what the contract says must happen, applies it, checks
 * the events it owes, and then {@link #verify()} runs {@link LifecycleInvariants} (I1-I8, I11, I13) and the
 * invariants: armed records carry no leg and no dispatch, every live non-armed order has DISPATCH_PENDING or a
 * leg, the books count exactly the live non-quarantined PENDING_TRIGGER records, icebergs keep remaining =
 * slice + hidden, and filled + remaining = quantity. Deterministic: Random on the seed, ascending orderId.
 *
 * <p>Generator rules that keep every operation inside the contract: stops sit at least half a unit beyond the
 * quote on their trigger side (never crossed at admission); all prices are multiples of 0.5 and quantities of
 * 0.01, so every product is exact; a fill stays within the order's remaining and an iceberg's current slice; a
 * MARKET BUY child trades at the ask (or the seller's limit) and never spends its whole budget; a BUY with a
 * limit trades at or below it, so its hold always covers the fill.</p>
 */
final class SyntheticFuzzDriver extends SyntheticFuzzHarness {

    SyntheticFuzzDriver(final long seed) {
        super(seed);
    }

    void run(final int ops) {
        for (int i = 0; i < ops; i++) {
            step(i);
        }
        drainQuarantine();
    }

    private void step(final int i) {
        op = i;
        justSwept = false;
        r.markNow();
        final int roll = rng.nextInt(108);
        final boolean done;
        if (rng.nextInt(100) < (works() ? 3 : 15)) {
            done = opHaltOrReopen();
        } else if (roll < 4) {
            opText = "DEPOSIT";
            deposit(1 + rng.nextInt(USERS), rng.nextBoolean() ? USD : BTC, (1 + rng.nextInt(1_000)) * ONE);
            done = true;
        } else if (roll < 16) {
            done = opLimit();
        } else if (roll < 36) {
            done = opStop();
        } else if (roll < 41) {
            done = opIceberg();
        } else if (roll < 55) {
            done = opTick();
        } else if (roll < 70) {
            done = opCreateOutcome();
        } else if (roll < 84) {
            done = opTrade();
        } else if (roll < 90) {
            done = opCancel();
        } else if (roll < 95) {
            done = opResolve();
        } else if (roll < 97) {
            done = opSweep();
        } else if (roll < 98) {
            done = opQuarantine();
        } else if (roll < 100) {
            done = opReplay();
        } else if (roll < 102) {
            done = opQuarantineAny();
        } else if (roll < 106) {
            done = opExit();
        } else {
            done = opRefuseQuarantined();
        }
        if (!done) {
            opLimit(); // nothing applicable for that roll: a LIMIT create is always legal
        }
        for (final CoreEngineEvent.MeDispatch d : all(CoreEngineEvent.MeDispatch.class)) {
            if (dispatched.put(d.dispatchSeq(), d) != null) {
                throw fail("dispatchSeq " + d.dispatchSeq() + " minted twice");
            }
        }
        verify();
        if (i % 20 == 0 || !works() || stopsWait) {
            restoreIsTheSameState();
        }
    }

    /** The image of this moment restores (every restore check passes), writes the same bytes and derives the same indexes. */
    private void restoreIsTheSameState() {
        final byte[] image = SyntheticSnapshotTest.bytes(r.engine);
        final com.openexchange.core.application.engine.CoreEngine back = SyntheticSnapshotTest.restore(image);
        if (!java.util.Arrays.equals(image, SyntheticSnapshotTest.bytes(back))
                || back.orders().waitingIcebergCount() != r.orders.waitingIcebergCount()
                || back.orders().working(MKT) != works()) {
            throw fail("the restored engine is another state");
        }
    }

    // ---------------------------------------------------------------- halt and reopen

    /** Close market 1 by its breaker, its gate or the GLOBAL gate, one more of them while it is closed, or release one. */
    private boolean opHaltOrReopen() {
        final boolean before = works();
        final boolean[] closed = {breaker, marketGate, globalGate};
        int which = rng.nextInt(3);
        final boolean close = before || rng.nextInt(3) == 0;
        for (int k = 0; k < 3 && closed[which] == close; k++) {
            which = (which + 1) % 3;
        }
        if (closed[which] == close) {
            return false; // all three closed already
        }
        final List<Long> waiting = new ArrayList<>();
        r.orders.orders().forEachByOrderId(o -> {
            if (waits(o)) {
                waiting.add(o.orderId);
            }
        });
        opText = (close ? "CLOSE " : "RELEASE ") + new String[] {"breaker", "market gate", "GLOBAL gate"}[which];
        if (which == 0) {
            breaker = close;
            r.orders.applyCircuitBreaker(corr++, MKT, close, r.now);
        } else {
            if (which == 1) {
                marketGate = close;
            } else {
                globalGate = close;
            }
            r.engine.applyOrderEntryGate(corr++, which == 1 ? MKT : 0, close ? com.openexchange.core.domain.GateState.SUSPENDED
                    : com.openexchange.core.domain.GateState.OPEN, com.openexchange.core.domain.GateReason.ADMIN, r.now);
        }
        final boolean reopened = !before && works();
        final List<Long> sent = new ArrayList<>();
        for (final CoreEngineEvent.MeDispatch d : all(CoreEngineEvent.MeDispatch.class)) {
            sent.add(d.omsOrderId());
        }
        if (!sent.equals(reopened ? waiting : List.of())) {
            throw fail("a reopening sends the next slice of the waiting icebergs in ascending orderId and nothing else: expected "
                    + (reopened ? waiting : "none") + ", got " + sent);
        }
        if (reopened) {
            reopenings++;
            refilledByAReopening += waiting.size();
            stopsWait = true;
            waitTradeId = lastTradeId;
        }
        return true;
    }

    private boolean opLimit() {
        final long u = 1 + rng.nextInt(USERS);
        final int side = rng.nextInt(2);
        final long px = price();
        final long qty = (1 + rng.nextInt(200)) * CENT;
        final CreateOrderCommand c = r.limit(u, MKT, side, px, qty);
        opText = "LIMIT u=" + u + " side=" + side + " px=" + px + " qty=" + qty;
        final long hold = side == 0 ? FixedPoint.multiply(px, qty) : qty;
        admit(c, side == 0 ? USD : BTC, hold, OrderStatus.PENDING_NEW);
        return true;
    }

    private boolean opStop() {
        final long u = 1 + rng.nextInt(USERS);
        final int side = rng.nextInt(2);
        final int type = OrderEngine.TYPE_STOP_LOSS + rng.nextInt(3);
        final long qty = (1 + rng.nextInt(200)) * CENT;
        final long away = (1 + rng.nextInt(8)) * HALF;
        final CreateOrderCommand c = r.limit(u, MKT, side, 0L, qty);
        c.orderType = type;
        long hold = qty;
        long arm = 0L;
        if (type == OrderEngine.TYPE_TRAILING_STOP) {
            c.trailingDelta = away;
            arm = side == 0 ? ask : bid;
            if (side == 0) {
                if (rng.nextBoolean()) {
                    c.budget = FixedPoint.multiply(ask + away + 6 * ONE, qty);
                    hold = c.budget;
                } else {
                    hold = FixedPoint.multiply(FixedPoint.multiply(ask + away, SLIP), qty); // (ask + delta) x slip x qty
                }
            }
        } else {
            c.stopPrice = side == 0 ? ask + away : bid - away;
            if (type == OrderEngine.TYPE_STOP_LIMIT) {
                c.price = side == 0 ? c.stopPrice + rng.nextInt(3) * HALF : c.stopPrice - rng.nextInt(3) * HALF;
                if (side == 0) {
                    hold = FixedPoint.multiply(c.price, qty);
                }
            } else if (side == 0) {
                if (rng.nextBoolean()) {
                    c.budget = FixedPoint.multiply(c.stopPrice + 6 * ONE, qty);
                    hold = c.budget;
                } else {
                    hold = FixedPoint.multiply(FixedPoint.multiply(c.stopPrice, SLIP), qty); // stop x (1 + 500 bps) x qty
                }
            }
        }
        if (rng.nextInt(4) == 0) {
            c.timeInForce = OrderEngine.TIF_GTD;
            c.expiresAtUs = r.now + 500 + rng.nextInt(3_000);
        }
        opText = "STOP type=" + type + " u=" + u + " side=" + side + " qty=" + qty + " stop=" + c.stopPrice + " px=" + c.price
                + " delta=" + c.trailingDelta + " budget=" + c.budget + " tif=" + c.timeInForce + " quote=" + bid + "/" + ask;
        final CoreOrder o = admit(c, side == 0 ? USD : BTC, hold, OrderStatus.PENDING_TRIGGER);
        if (o == null) {
            return true;
        }
        if (o.status != ST_PENDING_TRIGGER || o.has(CoreOrder.F_DISPATCH_PENDING) || o.currentLegId != 0) {
            throw fail("an admitted stop rests PENDING_TRIGGER with no dispatch and no leg (contract 1): status " + o.status
                    + " flags " + o.stateFlags + " leg " + o.currentLegId);
        }
        if (count(CoreEngineEvent.MeDispatch.class) != 0) {
            throw fail("an armed stop sends nothing to the ME (contract 1), got " + r.events());
        }
        if (o.stopPrice != c.stopPrice || o.trailingDelta != c.trailingDelta || o.trailingArmPrice != arm) {
            throw fail("record keeps stop " + c.stopPrice + " delta " + c.trailingDelta + " and arm " + arm
                    + " (the quote of its side at admission), got " + o.stopPrice + "/" + o.trailingDelta + "/" + o.trailingArmPrice);
        }
        return true;
    }

    private boolean opIceberg() {
        final long u = 1 + rng.nextInt(USERS);
        final int side = rng.nextInt(2);
        final long px = price();
        final long qty = (100 + rng.nextInt(400)) * CENT;
        final long display = Math.max(CENT, qty / (2 + rng.nextInt(3)) / CENT * CENT);
        final CreateOrderCommand c = r.limit(u, MKT, side, px, qty);
        c.orderType = OrderEngine.TYPE_ICEBERG;
        c.displayQty = display;
        if (rng.nextInt(4) == 0) {
            c.timeInForce = OrderEngine.TIF_GTD;
            c.expiresAtUs = r.now + 500 + rng.nextInt(6_000);
        }
        opText = "ICEBERG u=" + u + " side=" + side + " px=" + px + " qty=" + qty + " display=" + display;
        final CoreOrder o = admit(c, side == 0 ? USD : BTC, side == 0 ? FixedPoint.multiply(px, qty) : qty, OrderStatus.PENDING_NEW);
        if (o == null) {
            return true;
        }
        final CoreEngineEvent.MeDispatch d = dispatchFor(o.orderId);
        if (d.orderType() != OrderEngine.TYPE_LIMIT || d.quantity() != display || d.price() != px || d.commandIdLow() != 0) {
            throw fail("slice 1 goes out as a LIMIT of displayQty at the price, attempt 0 (3.4), got " + d.render());
        }
        if (o.sliceRemainingQty != display || o.hiddenQty != qty - display || o.remainingQty != qty) {
            throw fail("iceberg admission: slice " + display + " hidden " + (qty - display) + " (3.4), got slice "
                    + o.sliceRemainingQty + " hidden " + o.hiddenQty + " remaining " + o.remainingQty);
        }
        return true;
    }

    // ---------------------------------------------------------------- MarketTick (3.1, 3.2)

    private boolean opTick() {
        final MarketRisk m = r.orders.market(MKT);
        final int kind = rng.nextInt(100);
        if (kind < 10) {
            final boolean stale = kind < 6;
            final long b = 90 * ONE + rng.nextInt(40) * HALF;
            final long a = stale ? b + HALF : b - rng.nextInt(2) * HALF; // stale: same version; crossed: ask <= bid
            final long v = stale ? ver : ver + 1;
            opText = (stale ? "STALE" : "CROSSED") + " TICK ver=" + v + " bid=" + b + " ask=" + a;
            final long staleBefore = r.orders.staleTicks();
            final long invalidBefore = r.orders.invalidTickCount();
            r.tick(MKT, b, a, v);
            if (!r.events().isEmpty() || m.bestBid != bid || m.bestAsk != ask || m.bookVersion != ver) {
                throw fail("a " + (stale ? "stale" : "crossed") + " tick is a counted drop: no event, market unchanged (3.1), got "
                        + r.events() + " market " + m.bestBid + "/" + m.bestAsk + " v" + m.bookVersion);
            }
            if (stale ? r.orders.staleTicks() != staleBefore + 1 : r.orders.invalidTickCount() != invalidBefore + 1) {
                throw fail((stale ? "staleTicks" : "invalidTickCount") + " must count the dropped tick (3.1)");
            }
            return true;
        }
        final long b = Math.max(90 * ONE, Math.min(110 * ONE, bid + (rng.nextInt(5) - 2) * HALF));
        final long a = b + (1 + rng.nextInt(4)) * HALF;
        final long v = ver + 1;
        final boolean traded = rng.nextInt(3) == 0;
        final long tradeId = traded ? lastTradeId + 1 : rng.nextBoolean() ? lastTradeId : 0L;
        final boolean judged = works() && (!stopsWait || Math.max(lastTradeId, tradeId) > waitTradeId);
        opText = "TICK ver=" + v + " bid=" + b + " ask=" + a + " trade=" + tradeId;
        final List<Long> fire = new ArrayList<>();
        final Map<Long, Long> arm = new HashMap<>();
        final Map<Long, Long> budget = new HashMap<>();
        final Map<Long, Integer> quarantinedStatus = new HashMap<>();
        r.orders.orders().forEachByOrderId(o -> {
            if (o.status != ST_PENDING_TRIGGER || o.marketId != MKT) {
                return;
            }
            if (o.has(CoreOrder.F_QUARANTINED)) {
                quarantinedStatus.put(o.orderId, (int) o.status);
                return;
            }
            final boolean buy = o.side == OrderEngine.SIDE_BUY;
            final long q = buy ? a : b;
            boolean fires = false;
            long newArm = o.trailingArmPrice;
            if (!judged) {
                fires = false; // neither fires nor moves its extreme
            } else if (o.orderType == OrderEngine.TYPE_TRAILING_STOP) {
                if (o.trailingArmPrice == 0) {
                    newArm = q;
                } else if (buy ? q < o.trailingArmPrice : q > o.trailingArmPrice) {
                    newArm = q; // the advance consumes the tick
                } else {
                    fires = (buy ? q - o.trailingArmPrice : o.trailingArmPrice - q) >= o.trailingDelta;
                }
            } else {
                fires = buy ? q >= o.stopPrice : q <= o.stopPrice;
            }
            if (fires) {
                fire.add(o.orderId);
                budget.put(o.orderId, r.engine.account(o.userId).holdRemaining(o.orderId));
            } else {
                arm.put(o.orderId, newArm);
            }
        });
        final long triggeredBefore = r.orders.triggeredCount();
        r.orders.applyMarketTick(MKT, v, b, a, tradeId == 0 ? 0L : b, tradeId, com.openexchange.core.determinism.V3Genesis.GENESIS_ID, r.now);
        if (traded) {
            lastTradeId = tradeId;
        }
        if (judged) {
            stopsWait = false;
        }
        if (reopenings > 0) {
            firedAfterAReopening += fire.size();
        }
        bid = b;
        ask = a;
        ver = v;
        if (m.bestBid != b || m.bestAsk != a || m.bookVersion != v) {
            throw fail("a valid tick updates the market state, got " + m.bestBid + "/" + m.bestAsk + " v" + m.bookVersion);
        }
        final List<Long> triggered = new ArrayList<>();
        for (final CoreEngineEvent.OrderEvent e : all(CoreEngineEvent.OrderEvent.class)) {
            if (e.kind() == EventKind.TRIGGERED) {
                triggered.add(e.orderId());
            }
        }
        final List<Long> sent = new ArrayList<>();
        for (final CoreEngineEvent.MeDispatch d : all(CoreEngineEvent.MeDispatch.class)) {
            sent.add(d.omsOrderId());
        }
        if (!triggered.equals(fire) || !sent.equals(fire)) {
            throw fail("orders crossed by the tick fire once each, in ascending orderId (3.1.4-5): expected " + fire
                    + ", TRIGGERED " + triggered + ", dispatched " + sent);
        }
        if (r.orders.triggeredCount() != triggeredBefore + fire.size()) {
            throw fail("triggeredCount must grow by " + fire.size());
        }
        for (final long id : fire) {
            checkChild(record(id), dispatchFor(id), budget.get(id));
        }
        for (final Map.Entry<Long, Long> e : arm.entrySet()) {
            final CoreOrder o = record(e.getKey());
            if (o.status != ST_PENDING_TRIGGER || o.trailingArmPrice != e.getValue()) {
                throw fail("order " + o.orderId + " stays armed with arm " + e.getValue() + " (3.1.4), got status " + o.status
                        + " arm " + o.trailingArmPrice);
            }
        }
        for (final long id : quarantinedStatus.keySet()) {
            if (record(id).status != ST_PENDING_TRIGGER) {
                throw fail("a quarantined armed order never fires (3.2), order " + id);
            }
        }
        return true;
    }

    // ---------------------------------------------------------------- ME feed

    private boolean opCreateOutcome() {
        final List<CoreOrder> pending = live(o -> o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_CREATE);
        if (pending.isEmpty()) {
            return false;
        }
        final CoreOrder o = pending.get(rng.nextInt(pending.size()));
        final long id = o.orderId;
        final boolean applied = rng.nextInt(100) < 88;
        final long leg = nextLeg++;
        final boolean cancelPending = o.has(CoreOrder.F_CANCEL_PENDING);
        final boolean quarantined = o.has(CoreOrder.F_QUARANTINED);
        final boolean exitWaiting = o.has(CoreOrder.F_EXIT_WAITING);
        opText = "OUTCOME CREATE order=" + id + " attempt=" + o.attempt + (applied ? " APPLIED leg=" + leg : " REJECTED");
        OutcomeFeed.outcome(r, id, o.attempt, OutcomeFeed.KIND_CREATE, applied ? OutcomeFeed.APPLIED : OutcomeFeed.REJECTED, leg, 0L);
        if (!applied) {
            gone(id, EventKind.REJECTED);
            return true;
        }
        final CoreOrder after = record(id);
        orderEvent(id, EventKind.ACK_NEW);
        if (after.currentLegId != leg || (after.has(CoreOrder.F_DISPATCH_PENDING) && after.pendingKind == CoreOrder.PK_CREATE)) {
            throw fail("CREATE APPLIED learns leg " + leg + " and clears the pending create, got leg " + after.currentLegId);
        }
        // behaviour 4: the ME ends a MARKET leg (a STOP_LOSS or TRAILING child) inside its create, so its ACK mints no cancel
        final boolean meEnds = OrderEngine.meOrderType(after) == OrderEngine.TYPE_MARKET;
        if (cancelPending && meEnds && trading() != 0) {
            throw fail("no cancel for a MARKET child at the ACK, got " + r.events());
        }
        if (exitWaiting && !meEnds && after.pendingKind != CoreOrder.PK_CANCEL) {
            throw fail("an exit that waits for the create sends its cancel at the ACK");
        }
        if (quarantined && !exitWaiting && trading() != 0) {
            throw fail("a quarantined order sends nothing, got " + r.events());
        }
        if (cancelPending && !meEnds && !after.has(CoreOrder.F_QUARANTINED) && after.pendingKind != CoreOrder.PK_CANCEL) {
            throw fail("a cancel asked for meanwhile is minted at the ACK (R11)");
        }
        return true;
    }

    /** What a fill must leave behind; captured before the trade. */
    private record Pre(long id, int type, long remaining, long slice, long hidden, long display, int attempt, long leg,
                       boolean cancelPending, long price, int side, boolean quarantined, boolean expiring) {
        static Pre of(final CoreOrder o) {
            return new Pre(o.orderId, o.orderType, o.remainingQty, o.sliceRemainingQty, o.hiddenQty, o.displayQty, o.attempt,
                    o.currentLegId, o.has(CoreOrder.F_CANCEL_PENDING), o.price, o.side,
                    o.has(CoreOrder.F_QUARANTINED), o.has(CoreOrder.F_EXPIRY_REQUESTED));
        }
    }

    private boolean opTrade() {
        final List<CoreOrder> buys = live(o -> o.currentLegId != 0 && o.side == OrderEngine.SIDE_BUY && tradeable(o) > 0);
        final List<CoreOrder> sells = live(o -> o.currentLegId != 0 && o.side == OrderEngine.SIDE_SELL && tradeable(o) > 0);
        if (buys.isEmpty() || sells.isEmpty()) {
            return false;
        }
        for (int attemptPair = 0; attemptPair < 8; attemptPair++) {
            final CoreOrder b = buys.get(rng.nextInt(buys.size()));
            final CoreOrder s = sells.get(rng.nextInt(sells.size()));
            if (b.userId == s.userId) {
                continue;
            }
            final long px;
            if (marketChild(b) && marketChild(s)) {
                px = ask;
            } else if (marketChild(b)) {
                px = Math.max(ask, s.price);
            } else if (marketChild(s)) {
                px = Math.min(bid, b.price);
            } else {
                if (s.price > b.price) {
                    continue;
                }
                px = s.price + rng.nextInt((int) ((b.price - s.price) / HALF) + 1) * HALF;
            }
            if (marketChild(b) && px > b.protectionPrice || marketChild(s) && px < s.protectionPrice) {
                continue; // the ME never trades a market order beyond the worst price of its create
            }
            long qmax = Math.min(tradeable(b), tradeable(s));
            if (marketChild(b)) {
                final long unit = FixedPoint.multiply(px, CENT);
                qmax = Math.min(qmax, (r.engine.account(b.userId).holdRemaining(b.orderId) - 1) / unit * CENT);
            }
            if (qmax < CENT) {
                continue;
            }
            // in a halt mostly all of it, so that slices run out and icebergs wait
            final long qty = !works() && rng.nextInt(4) != 0 ? qmax / CENT * CENT : CENT * (1 + rng.nextInt((int) (qmax / CENT)));
            final boolean takerIsBuy = rng.nextBoolean();
            final long tradeId = r.engine.getLastAppliedTradeId() + 1;
            final Pre pb = Pre.of(b);
            final Pre ps = Pre.of(s);
            opText = "TRADE id=" + tradeId + " buy=" + b.orderId + " sell=" + s.orderId + " px=" + px + " qty=" + qty;
            if (takerIsBuy) {
                OutcomeFeed.trade(r, tradeId, MKT, b.orderId, b.currentLegId, b.userId, s.orderId, s.currentLegId, s.userId, px, qty, true);
            } else {
                OutcomeFeed.trade(r, tradeId, MKT, s.orderId, s.currentLegId, s.userId, b.orderId, b.currentLegId, b.userId, px, qty, false);
            }
            if (count(CoreEngineEvent.SettleFault.class) + count(CoreEngineEvent.OrderFault.class)
                    + count(CoreEngineEvent.SettleRejected.class) != 0) {
                throw fail("a fill inside both holds and both slices settles cleanly, got " + r.events());
            }
            lastTradeId = Math.max(lastTradeId, tradeId); // a settled trade is the market's last trade as well
            afterFill(pb, qty);
            afterFill(ps, qty);
            return true;
        }
        return false;
    }

    private void afterFill(final Pre p, final long qty) {
        final CoreOrder o = r.orders.orders().get(p.id);
        final long remaining = p.remaining - qty;
        if (remaining == 0) {
            if (o != null) {
                throw fail("order " + p.id + " filled its quantity: terminal FILLED, record removed");
            }
            return;
        }
        if (p.type == OrderEngine.TYPE_ICEBERG && p.slice - qty == 0) {
            if (p.cancelPending) {
                if (o != null) {
                    throw fail("iceberg " + p.id + " slice exhausted while CANCEL_PENDING: CANCELLED now (3.4)");
                }
                orderEvent(p.id, p.expiring ? EventKind.EXPIRED : EventKind.CANCELLED);
                return;
            }
            if (p.quarantined) {
                if (o == null || o.sliceRemainingQty != 0 || o.hiddenQty != p.hidden || o.has(CoreOrder.F_DISPATCH_PENDING)) {
                    throw fail("a quarantined iceberg " + p.id + " keeps its hidden quantity and sends no slice");
                }
                return;
            }
            if (!works()) {
                if (o == null || !waits(o) || o.hiddenQty != p.hidden || o.currentLegId != 0 || o.oldLegId != p.leg
                        || o.attempt != p.attempt || trading() != 0) {
                    throw fail("iceberg " + p.id + " keeps its hidden quantity and sends nothing in a closed market");
                }
                return;
            }
            final long next = Math.min(p.display, p.hidden);
            if (o == null || o.sliceRemainingQty != next || o.hiddenQty != p.hidden - next || o.attempt != p.attempt + 1
                    || o.currentLegId != 0 || o.oldLegId != p.leg || o.pendingKind != CoreOrder.PK_CREATE) {
                throw fail("iceberg " + p.id + " refills in the fill apply: slice " + next + " hidden " + (p.hidden - next)
                        + " attempt " + (p.attempt + 1) + " oldLegId " + p.leg + " leg 0 (3.4), got "
                        + (o == null ? "no record" : "slice " + o.sliceRemainingQty + " hidden " + o.hiddenQty + " attempt "
                        + o.attempt + " oldLegId " + o.oldLegId + " leg " + o.currentLegId));
            }
            orderEvent(p.id, EventKind.SLICE_SUBMITTED);
            final CoreEngineEvent.MeDispatch d = dispatchFor(p.id);
            if (d.kind() != DispatchKind.CREATE || d.orderType() != OrderEngine.TYPE_LIMIT || d.quantity() != next
                    || d.price() != p.price || d.commandIdLow() != ((long) (p.attempt + 1) << 2)) {
                throw fail("the next slice goes out as a LIMIT of " + next + " at " + p.price + " (3.4), got " + d.render());
            }
        } else if (o == null) {
            throw fail("order " + p.id + " keeps " + remaining + " after the fill and must stay live");
        } else if (p.type == OrderEngine.TYPE_ICEBERG && (o.sliceRemainingQty != p.slice - qty || o.hiddenQty != p.hidden)) {
            throw fail("iceberg " + p.id + " fill drains the slice only (3.4): slice " + (p.slice - qty) + ", got " + o.sliceRemainingQty);
        }
        if (o != null && o.remainingQty != remaining) {
            throw fail("order " + p.id + " remaining " + remaining + " after the fill, got " + o.remainingQty);
        }
    }

    private boolean opCancel() {
        final List<CoreOrder> open = live(o -> !o.has(CoreOrder.F_QUARANTINED) && !o.has(CoreOrder.F_CANCEL_PENDING));
        if (open.isEmpty()) {
            return false;
        }
        final List<CoreOrder> waitingNow = live(SyntheticFuzzHarness::waits);
        final List<CoreOrder> from = waitingNow.isEmpty() || rng.nextBoolean() ? open : waitingNow;
        final CoreOrder o = from.get(rng.nextInt(from.size()));
        final long id = o.orderId;
        final boolean armed = o.status == ST_PENDING_TRIGGER;
        final boolean mint = o.currentLegId != 0 && !o.has(CoreOrder.F_DISPATCH_PENDING);
        final boolean waiting = waits(o);
        final int asset = o.holdAssetId;
        final long user = o.userId;
        final long lockedAfter = r.engine.account(user).locked(asset) - r.engine.account(user).holdRemaining(id);
        opText = "CANCEL order=" + id + (armed ? " (armed)" : waiting ? " (waiting)" : "");
        r.cancel(user, id);
        if (waiting) {
            gone(id, EventKind.CANCELLED);
            if (trading() != 0 || r.engine.account(user).locked(asset) != lockedAfter) {
                throw fail("cancel of a waiting iceberg ends it here and releases its hold, got " + r.events());
            }
            endedWhileWaiting++;
            return true;
        }
        if (armed) {
            gone(id, EventKind.CANCELLED);
            // behaviour 4: no trading command; the core-side terminal mints the order's ORDER release (attempt 0)
            final List<CoreEngineEvent.MeDispatch> d = all(CoreEngineEvent.MeDispatch.class);
            if (d.size() != 1 || d.get(0).kind() != com.openexchange.core.domain.DispatchKind.RELEASE_ID || d.get(0).commandIdHigh() != id
                    || d.get(0).commandIdLow() != 3L || d.get(0).releaseScope() != com.openexchange.core.domain.ReleaseScope.ORDER) {
                throw fail("cancel of an armed order sends no trading command to the ME (3.3), only its ORDER release, got " + d);
            }
            return true;
        }
        final CoreOrder after = record(id);
        if (!after.has(CoreOrder.F_CANCEL_PENDING) || trading() != (mint ? 1 : 0)) {
            throw fail("cancel sets CANCEL_PENDING and mints only on a resting leg, got " + r.events());
        }
        return true;
    }

    private boolean opResolve() {
        final List<CoreOrder> cancels = live(o -> o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_CANCEL);
        final List<CoreOrder> children = live(o -> marketChild(o) && o.status != ST_PENDING_TRIGGER && o.currentLegId != 0
                && !o.has(CoreOrder.F_DISPATCH_PENDING));
        if (cancels.isEmpty() && children.isEmpty()) {
            return false;
        }
        final CoreOrder o;
        final boolean byOutcome;
        if (!cancels.isEmpty() && (children.isEmpty() || rng.nextInt(10) < 7)) {
            o = cancels.get(rng.nextInt(cancels.size()));
            byOutcome = rng.nextInt(10) < 6;
        } else {
            o = children.get(rng.nextInt(children.size())); // the ME cancels a MARKET child's unfilled remainder
            byOutcome = false;
        }
        final long id = o.orderId;
        final EventKind kind = o.has(CoreOrder.F_EXPIRY_REQUESTED) ? EventKind.EXPIRED : EventKind.CANCELLED;
        opText = (byOutcome ? "OUTCOME CANCEL APPLIED order=" : "JOURNAL CANCELLED order=") + id;
        if (byOutcome) {
            OutcomeFeed.outcome(r, id, o.attempt, OutcomeFeed.KIND_CANCEL, OutcomeFeed.APPLIED, 0L, o.currentLegId);
        } else {
            OutcomeFeed.terminal(r, id, o.currentLegId, OutcomeFeed.ME_CANCELLED);
        }
        gone(id, kind);
        return true;
    }

    private boolean opSweep() {
        final long dt = 100 + rng.nextInt(2_900);
        final long at = r.now + dt;
        final List<Long> expiring = new ArrayList<>();
        r.orders.orders().forEachByOrderId(o -> {
            if ((o.status == ST_PENDING_TRIGGER || waits(o)) && !o.has(CoreOrder.F_QUARANTINED) && o.expiresAtUs > 0
                    && o.expiresAtUs <= at) { // quarantine freezes
                expiring.add(o.orderId);
            }
        });
        opText = "SWEEP +" + dt + " (armed expiring " + expiring + ")";
        r.advance(dt);
        r.sweep();
        justSwept = true;
        for (final long id : expiring) {
            gone(id, EventKind.EXPIRED);
            for (final CoreEngineEvent.MeDispatch d : all(CoreEngineEvent.MeDispatch.class)) {
                if (d.omsOrderId() == id) {
                    throw fail("GTD expiry of an armed order sends nothing to the ME (3.3, R12)");
                }
            }
        }
        return true;
    }

    private boolean opQuarantine() {
        final List<CoreOrder> armed = live(o -> o.status == ST_PENDING_TRIGGER && !o.has(CoreOrder.F_QUARANTINED));
        if (armed.isEmpty()) {
            return false;
        }
        final long id = armed.get(rng.nextInt(armed.size())).orderId;
        opText = "QUARANTINE order=" + id;
        r.orders.applyQuarantine(corr++, id, r.now);
        final CoreEngineEvent.AdminAck ack = find(CoreEngineEvent.AdminAck.class, a -> true, "ADMINACK");
        if (ack.result() != AdminResult.ACCEPTED || !record(id).has(CoreOrder.F_QUARANTINED)) {
            throw fail("quarantine of a live armed order is accepted, got " + ack.render());
        }
        return true;
    }

    private boolean opQuarantineAny() {
        final List<CoreOrder> open = live(o -> !o.has(CoreOrder.F_QUARANTINED));
        if (open.isEmpty()) {
            return false;
        }
        final long id = open.get(rng.nextInt(open.size())).orderId;
        opText = "QUARANTINE order=" + id;
        r.orders.applyQuarantine(corr++, id, r.now);
        if (!record(id).has(CoreOrder.F_QUARANTINED) || trading() != 0) {
            throw fail("a live order is quarantined and nothing goes out, got " + r.events());
        }
        return true;
    }

    /** What the exits of this run answered, by {@link OrderEngine.ExitResult}. */
    final long[] exits = new long[OrderEngine.ExitResult.values().length];

    private boolean opExit() {
        final boolean any = rng.nextInt(8) == 0;
        final List<CoreOrder> candidates = live(o -> any || o.has(CoreOrder.F_QUARANTINED));
        if (candidates.isEmpty()) {
            return false;
        }
        exit(candidates.get(rng.nextInt(candidates.size())));
        return true;
    }

    /** One exit of {@code o}, checked against what its record says must happen. */
    private void exit(final CoreOrder o) {
        final long id = o.orderId;
        final boolean pending = o.has(CoreOrder.F_DISPATCH_PENDING);
        final OrderEngine.ExitResult expected;
        if (!o.has(CoreOrder.F_QUARANTINED)) {
            expected = OrderEngine.ExitResult.REFUSED;
        } else if (o.has(CoreOrder.F_EXIT_WAITING) || pending && o.pendingKind == CoreOrder.PK_CANCEL) {
            expected = OrderEngine.ExitResult.DUPLICATE;
        } else if (pending) {
            expected = OrderEngine.ExitResult.WAITING;
        } else if (o.status == ST_PENDING_TRIGGER || o.orderType == OrderEngine.TYPE_ICEBERG && o.sliceRemainingQty == 0) {
            expected = OrderEngine.ExitResult.ENDED;
        } else {
            expected = unknownLeg.contains(id) ? OrderEngine.ExitResult.REFUSED : OrderEngine.ExitResult.SENT;
        }
        final long hold = r.engine.account(o.userId).holdRemaining(id);
        final int asset = o.holdAssetId;
        final long user = o.userId;
        final long locked = r.engine.account(user).locked(asset);
        final EventKind kind = o.has(CoreOrder.F_EXPIRY_REQUESTED) ? EventKind.EXPIRED : EventKind.CANCELLED;
        opText = "EXIT order=" + id + " expecting " + expected;
        final com.openexchange.core.domain.commands.CancelOrderCommand c = new com.openexchange.core.domain.commands.CancelOrderCommand();
        c.reset();
        c.correlationId = corr++;
        c.userId = user;
        c.orderId = id;
        c.requestIdHigh = 0xE1;
        c.requestIdLow = corr;
        final OrderEngine.ExitAnswer a = r.orders.applyQuarantineExit(c, r.now);
        exits[a.result().ordinal()]++;
        if (a.result() != expected) {
            throw fail("got " + a + " " + r.events());
        }
        if (expected == OrderEngine.ExitResult.ENDED) {
            gone(id, kind);
        }
        final long released = expected == OrderEngine.ExitResult.ENDED ? hold : 0L;
        if (r.engine.account(user).locked(asset) != locked - released) {
            throw fail("only an order that cannot trade is released by its exit");
        }
        if (trading() != (expected == OrderEngine.ExitResult.SENT ? 1 : 0)) {
            throw fail("one cancel when a leg rests, nothing otherwise, got " + r.events());
        }
    }

    /** The engine refuses the pending cancel of a quarantined order, or answers CONFLICT to its create. */
    private boolean opRefuseQuarantined() {
        final List<CoreOrder> pending = live(o -> o.has(CoreOrder.F_QUARANTINED) && o.has(CoreOrder.F_DISPATCH_PENDING));
        if (pending.isEmpty()) {
            return false;
        }
        final CoreOrder o = pending.get(rng.nextInt(pending.size()));
        final long id = o.orderId;
        final boolean create = o.pendingKind == CoreOrder.PK_CREATE;
        final int result = create || rng.nextInt(3) == 0 ? OutcomeFeed.CONFLICT : OutcomeFeed.UNKNOWN_LEG;
        opText = "REFUSED " + (create ? "CREATE" : "CANCEL") + " order=" + id + " result=" + result;
        if (create) {
            unknownLeg.add(id);
        }
        OutcomeFeed.outcome(r, id, o.attempt, create ? OutcomeFeed.KIND_CREATE : OutcomeFeed.KIND_CANCEL, result, 0L, o.currentLegId);
        final CoreOrder after = record(id);
        if (!after.has(CoreOrder.F_QUARANTINED) || after.has(CoreOrder.F_DISPATCH_PENDING) || after.has(CoreOrder.F_EXIT_WAITING)) {
            throw fail("a refusal leaves the order quarantined with nothing in flight and nothing waiting, flags " + after.stateFlags);
        }
        return true;
    }

    /** Every quarantined order can be ended by an exit and the engine's answers, except those of {@link #unknownLeg}. */
    private void drainQuarantine() {
        for (int guard = 0; guard < 100_000; guard++) {
            final List<CoreOrder> left = live(o -> o.has(CoreOrder.F_QUARANTINED) && !unknownLeg.contains(o.orderId));
            if (left.isEmpty()) {
                return;
            }
            op++;
            justSwept = false;
            r.markNow();
            final CoreOrder o = left.get(0);
            if (!o.has(CoreOrder.F_DISPATCH_PENDING) && !o.has(CoreOrder.F_EXIT_WAITING)) {
                exit(o);
            } else if (o.has(CoreOrder.F_DISPATCH_PENDING)) {
                final boolean create = o.pendingKind == CoreOrder.PK_CREATE;
                opText = "DRAIN answer order=" + o.orderId;
                OutcomeFeed.outcome(r, o.orderId, o.attempt, create ? OutcomeFeed.KIND_CREATE : OutcomeFeed.KIND_CANCEL,
                        OutcomeFeed.APPLIED, create ? nextLeg++ : 0L, o.currentLegId);
            } else {
                opText = "DRAIN terminal order=" + o.orderId; // a MARKET child: the engine ends it inside its create
                OutcomeFeed.terminal(r, o.orderId, o.currentLegId, OutcomeFeed.ME_CANCELLED);
            }
            verify();
        }
        throw fail("quarantined orders are left that no exit ends");
    }

    /** RequestPendingDispatch re-emits every pending command byte-identically to its original MeDispatch. */
    private boolean opReplay() {
        opText = "PENDINGDISPATCH";
        final int pending = live(o -> o.has(CoreOrder.F_DISPATCH_PENDING)).size();
        r.orders.applyRequestPendingDispatch(corr++, 0L, 1024);
        final List<CoreEngineEvent.MeDispatchReply> replies = all(CoreEngineEvent.MeDispatchReply.class);
        // behaviour 4: the release mints still in flight are re-served too, each naming an order with a backlog entry
        final long releases = replies.stream().filter(x -> x.kind() == com.openexchange.core.domain.DispatchKind.RELEASE_ID).count();
        for (final CoreEngineEvent.MeDispatchReply x : replies) {
            if (x.kind() == com.openexchange.core.domain.DispatchKind.RELEASE_ID && r.orders.backlog().get(x.commandIdHigh()) == null) {
                throw fail("a re-served release names an order with a backlog entry, got " + x.render());
            }
        }
        if (replies.size() != Math.min(pending + releases, OrderEngine.PENDING_DISPATCH_DEFAULT)) {
            throw fail("one reply per pending dispatch: " + pending + " (and " + releases + " releases), got " + replies.size());
        }
        for (final CoreEngineEvent.MeDispatchReply x : replies) {
            final CoreEngineEvent.MeDispatch d = dispatched.get(x.dispatchSeq());
            if (d == null || d.commandIdHigh() != x.commandIdHigh() || d.commandIdLow() != x.commandIdLow() || d.kind() != x.kind()
                    || d.oldOrderId() != x.oldOrderId() || d.orderType() != x.orderType() || d.side() != x.side()
                    || d.price() != x.price() || d.quantity() != x.quantity() || d.budget() != x.budget()
                    || d.timeInForce() != x.timeInForce() || d.userId() != x.userId()) {
                throw fail("the replay must equal the original dispatch " + (d == null ? "<none>" : d.render()) + ", got " + x.render());
            }
        }
        return true;
    }

}
