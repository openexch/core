// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.order.MeReleaseView;
import com.openexchange.core.determinism.LifecycleFakeMe.Fill;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * The ME side of {@link LifecycleTrafficGenerator}: the fake ME's books, the core state the generator predicts from
 * what it journalled (live orders, the market top of book and last trade as the core applied them), and the feed lines
 * that follow every dispatch: {@code MEOUTCOME}, {@code METRADE}, {@code METERMINAL}, {@code MARKETTICK}, plus the
 * trigger book and the iceberg refill mirrored from the rules. It shares the generator's {@link Random}, so the
 * stream is one sequence of draws whichever class makes them.
 */
final class LifecycleFeed {

    private static final int MARKETS = LifecycleTrafficGenerator.MARKETS;
    private static final long[] STEP = LifecycleTrafficGenerator.STEP;

    private final Random rnd;
    private final Consumer<String> sink;
    final LifecycleFakeMe me = new LifecycleFakeMe(MARKETS, LifecycleTrafficGenerator.LOT);
    final TreeMap<Long, LifecycleModelOrder> live = new TreeMap<>();
    final List<LifecycleModelOrder> terminated = new ArrayList<>();
    final Map<Long, boolean[]> received = new HashMap<>();
    final Map<Long, Set<Long>> activeCids = new HashMap<>();
    final Map<Long, List<Long>> freeCids = new HashMap<>();
    // the core's market state as the generator predicts it (applied ticks and settled trades only)
    final long[] bid = new long[MARKETS + 1];
    final long[] ask = new long[MARKETS + 1];
    final long[] ver = new long[MARKETS + 1];
    final long[] lastPx = new long[MARKETS + 1];
    final long[] lastTid = new long[MARKETS + 1];
    /** The epoch the genesis binds ({@link V3Genesis#GENESIS_ID}); every ME entry and every tick carries it. */
    static final long EPOCH = V3Genesis.GENESIS_ID;
    long journalSeq = 1;
    long tradeId;
    long legSeq = 100_000;
    int outcomes, trades, duplicateTrades, journalTerminals, marketTicks, staleTicks, oneSidedTicks;
    int triggers, slices, fokKills;
    /** Orders that ended and that the ME has not yet said it forgot; each still holds a place of the core's maxOpenOrders. */
    private final List<Long> notForgotten = new ArrayList<>();
    private static final int FORGET_FROM = 1_000;
    /** The last trade of each market at its last reopening while its stops wait for a later one, else -1. */
    private final long[] stopsWaitFor = new long[MARKETS + 1];

    LifecycleFeed(final Random rnd, final Consumer<String> sink) {
        this.rnd = rnd;
        this.sink = sink;
        java.util.Arrays.fill(stopsWaitFor, -1L);
    }

    /** The GLOBAL gate is closed: ticks move the quote and nothing else. */
    private boolean halted;

    void halted() {
        halted = true;
    }

    /** The GLOBAL gate opened again. No order reaches the ME while it is closed, so no slice ran out meanwhile. */
    void reopened() {
        halted = false;
        System.arraycopy(lastTid, 0, stopsWaitFor, 0, stopsWaitFor.length);
    }

    /** The core's worst price of a MARKET create minted now: 500 bps beyond the quote, rounded back to the tick. */
    long worstPrice(final LifecycleModelOrder o) {
        final long tick = LifecycleTrafficGenerator.TICK_SIZE;
        if (o.buy()) {
            final long raw = ask[o.market] + LifecycleTrafficGenerator.bps(ask[o.market], 500);
            return raw / tick * tick;
        }
        final long raw = bid[o.market] - LifecycleTrafficGenerator.bps(bid[o.market], 500);
        return Math.max(tick, (raw + tick - 1) / tick * tick);
    }


    void ack(final LifecycleModelOrder o) {
        o.leg = ++legSeq;
        outcomes++;
        emit(entry("MEOUTCOME order=" + o.orderId + " kind=0 attempt=" + o.attempt + " result=0 leg=" + o.leg));
    }

    /** The ME processes the leg: a FOK's kill, trades, the ME's end of an unfilled MARKET rest, then any iceberg refills. */
    void work(final LifecycleModelOrder o) {
        if (o.fok && !me.fillsWhole(o)) {
            fokKills++;
            journalTerminals++;
            emit(entry("METERMINAL order=" + o.orderId + " leg=" + o.leg + " status=3")); // the ME kills the FOK, no trade
            terminal(o);
            return;
        }
        final List<LifecycleModelOrder> refills = new ArrayList<>();
        settle(me.submit(o), refills);
        if (o.meType == LifecycleModelOrder.MARKET && !o.terminal && o.legRemaining > 0) {
            journalTerminals++;
            emit(entry("METERMINAL order=" + o.orderId + " leg=" + o.leg + " status=3"));
            terminal(o);
        }
        for (final LifecycleModelOrder r : refills) {
            if (!r.terminal) {
                ack(r);
                work(r);
            }
        }
    }

    private void settle(final List<Fill> fills, final List<LifecycleModelOrder> refills) {
        if (fills.isEmpty()) {
            return;
        }
        final LifecycleModelOrder taker = fills.get(0).taker();
        final long takerLeg = taker.leg;
        final List<long[]> exhausted = new ArrayList<>();
        for (int i = 0; i < fills.size(); i++) {
            final Fill f = fills.get(i);
            final LifecycleModelOrder mk = f.maker();
            final String line = entry("METRADE id=" + (++tradeId) + " market=" + taker.market + " taker=" + taker.orderId
                    + " maker=" + mk.orderId + " px=" + fmt(f.price()) + " qty=" + fmt(f.quantity())
                    + " takerBuy=" + (taker.buy() ? 1 : 0) + " takerLeg=" + takerLeg + " makerLeg=" + mk.leg
                    + " takerUser=" + taker.user + " makerUser=" + mk.user);
            trades++;
            emit(line);
            if (rnd.nextInt(100) == 0) {
                duplicateTrades++;
                emit(line); // the same journal entry delivered again: a DUPLICATE at the belt, a no-op
            }
            lastPx[taker.market] = f.price();
            if (halted) {
                throw new IllegalStateException("a trade while the gate is closed: the model has no waiting iceberg");
            }
            lastTid[taker.market] = tradeId;
            final LifecycleModelOrder buyer = taker.buy() ? taker : mk;
            final LifecycleModelOrder seller = taker.buy() ? mk : taker;
            received.computeIfAbsent(buyer.user, k -> new boolean[6])[buyer.market] = true;
            received.computeIfAbsent(seller.user, k -> new boolean[6])[0] = true;
            if (mk.legRemaining == 0) {
                exhausted.add(new long[]{mk.orderId, mk.leg});
            }
            fill(taker, f.quantity(), refills);
            fill(mk, f.quantity(), refills);
        }
        if (taker.legRemaining == 0) {
            exhausted.add(new long[]{taker.orderId, takerLeg});
        }
        for (final long[] e : exhausted) {
            journalTerminals++;
            emit(entry("METERMINAL order=" + e[0] + " leg=" + e[1] + " status=2")); // the leg's FILLED journal entry
        }
    }

    private void fill(final LifecycleModelOrder o, final long q, final List<LifecycleModelOrder> refills) {
        if (o.terminal) {
            return; // the core has no record: money settles, order accounting is skipped
        }
        o.filled += q;
        if (o.filled == o.quantity) {
            terminal(o);
            return;
        }
        if (o.type == LifecycleModelOrder.ICEBERG) {
            o.sliceRemaining -= q;
            if (o.sliceRemaining == 0 && o.hidden > 0) {
                final long next = Math.min(o.display, o.hidden);
                o.hidden -= next;
                o.sliceRemaining = next;
                o.attempt++;
                o.leg = 0;
                o.legRemaining = next;
                o.legPrice = o.price;
                slices++;
                refills.add(o);
            }
        }
    }

    /** Tell the core the new top of book after a change, then run what its trigger book fires, until quiet. */
    void publish(final int m) {
        for (int guard = 0; guard < 40; guard++) {
            final long b = me.bestBid(m);
            final long a = me.bestAsk(m);
            if (b == bid[m] && a == ask[m]) {
                return;
            }
            final boolean oneSided = b > 0 && a > 0 && rnd.nextInt(50) == 0;
            if (oneSided) {
                oneSidedTicks++;
            }
            marketTick(m, b, oneSided ? 0L : a);
            final List<LifecycleModelOrder> fired = evaluate(m);
            if (rnd.nextInt(50) == 0) {
                final long sb = Math.max(0L, b - STEP[m]);
                final long sa = a > 0 ? a + STEP[m] : 0L;
                staleTicks++;
                emit("MARKETTICK market=" + m + " bid=" + fmt(sb) + " ask=" + fmt(sa) + " ver=" + ver[m] + " epoch=" + EPOCH); // not newer
            }
            if (fired.isEmpty()) {
                return;
            }
            for (final LifecycleModelOrder o : fired) {
                fire(o);
            }
        }
    }

    private void marketTick(final int m, final long b, final long a) {
        marketTicks++;
        ver[m]++;
        bid[m] = b;
        ask[m] = a;
        emit("MARKETTICK market=" + m + " bid=" + fmt(b) + " ask=" + fmt(a) + " ver=" + ver[m]
                + (lastPx[m] > 0 ? " last=" + fmt(lastPx[m]) + " lastTradeId=" + lastTid[m] : "") + " epoch=" + EPOCH);
    }

    /** #4-5 mirrored: stops on the quote they watch, trailing arms advance, fired in ascending orderId. */
    private List<LifecycleModelOrder> evaluate(final int m) {
        final List<LifecycleModelOrder> fired = new ArrayList<>();
        if (halted) {
            return fired;
        }
        if (stopsWaitFor[m] >= 0) {
            if (lastTid[m] <= stopsWaitFor[m]) {
                return fired; // nothing traded since the reopening
            }
            stopsWaitFor[m] = -1L;
        }
        for (final LifecycleModelOrder o : live.values()) {
            if (o.market != m || !o.armed) {
                continue;
            }
            final boolean sell = !o.buy();
            if (o.isStop()) {
                if (sell ? bid[m] > 0 && bid[m] <= o.stop : ask[m] > 0 && ask[m] >= o.stop) {
                    fired.add(o);
                }
                continue;
            }
            final long quote = sell ? bid[m] : ask[m];
            if (quote <= 0) {
                continue;
            }
            if (o.trailArm == 0) {
                o.trailArm = quote;
            } else if (sell ? quote > o.trailArm : quote < o.trailArm) {
                o.trailArm = quote;
            } else if ((sell ? o.trailArm - quote : quote - o.trailArm) >= o.delta) {
                fired.add(o);
            }
        }
        return fired;
    }

    private void fire(final LifecycleModelOrder o) {
        triggers++;
        o.armed = false;
        o.attempt++;
        final boolean marketChild = o.type != LifecycleModelOrder.STOP_LIMIT;
        o.meType = marketChild ? LifecycleModelOrder.MARKET : LifecycleModelOrder.LIMIT;
        o.legPrice = marketChild ? worstPrice(o) : o.price;
        o.legRemaining = o.remaining();
        o.legBudget = marketChild && o.buy() ? o.hold : 0L;
        ack(o);
        work(o);
    }


    void terminal(final LifecycleModelOrder o) {
        o.terminal = true;
        live.remove(o.orderId);
        me.remove(o);
        if (o.cid != 0) {
            activeCids.getOrDefault(o.user, new HashSet<>()).remove(o.cid);
            freeCids.computeIfAbsent(o.user, k -> new ArrayList<>()).add(o.cid);
        }
        terminated.add(o);
        notForgotten.add(o.orderId);
    }

    /**
     * A long stream needs the ME's answers to the RELEASE_ID mints: without them every order that ever ended keeps its
     * place, and the core refuses creates with TOO_MANY_OPEN_ORDERS. The answers come in batches, between two steps.
     */
    void forget() {
        if (notForgotten.size() < FORGET_FROM) {
            return;
        }
        for (int from = 0; from < notForgotten.size(); from += MeReleaseView.CAP) {
            final StringBuilder rel = new StringBuilder();
            for (final long id : notForgotten.subList(from, Math.min(from + MeReleaseView.CAP, notForgotten.size()))) {
                rel.append(rel.isEmpty() ? "" : ",").append(id).append(":0:ORDER:APPLIED");
            }
            emit(entry("MERELEASE rel=" + rel));
        }
        notForgotten.clear();
    }

    /** One CREATE line in the runner's DSL; zero-valued optional fields are left out. */
    static String createLine(final long user, final int market, final int side, final int type, final long px, final long qty,
                             final long budget, final int tif, final long exp, final long stop, final long delta,
                             final long display, final long cid, final long rid) {
        final StringBuilder sb = new StringBuilder("CREATE u=").append(user).append(" market=").append(market)
                .append(" side=").append(side).append(" type=").append(type);
        amount(sb, " px=", px);
        sb.append(" qty=").append(fmt(qty));
        amount(sb, " budget=", budget);
        if (tif > 0) {
            sb.append(" tif=").append(tif);
        }
        if (exp > 0) {
            sb.append(" exp=").append(exp);
        }
        amount(sb, " stop=", stop);
        amount(sb, " delta=", delta);
        amount(sb, " display=", display);
        if (cid > 0) {
            sb.append(" cid=").append(cid);
        }
        if (rid > 0) {
            sb.append(" rid=").append(rid);
        }
        return sb.toString();
    }

    private static void amount(final StringBuilder sb, final String key, final long value) {
        if (value > 0) {
            sb.append(key).append(fmt(value));
        }
    }

    private void emit(final String line) {
        sink.accept(line);
    }

    /**
     * One ME journal entry: the bound epoch and the exactly-next journalSeq (the egressSeq is the same number). The
     * genesis FRESH 68 took journalSeq 1.
     */
    String entry(final String body) {
        journalSeq++;
        return body + " seq=" + journalSeq + " jseq=" + journalSeq + " epoch=" + EPOCH;
    }

    private static String fmt(final long raw) {
        return LifecycleTrafficGenerator.fmt(raw);
    }
}
