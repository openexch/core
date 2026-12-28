// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.ReleaseScope;
import com.openexchange.core.domain.commands.CreateOrderCommand;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * (and the G1 reference model, the density guard): a seeded driver of behaviour 3 against a reference ME
 * that follows (B2 floors and tombstones, the B5-B7 inflight record, 4.2 release semantics, all-NOOP frames not
 * journaled, record 3 tail with the true {@code ledgerSize}), (native IOC/FOK, the expectedOldRemaining check, reason
 * 16) and the dense journal. The core's MeDispatch stream is the ME's inbox (FIFO, the forwarder); the ME journal is
 * delivered FIFO with dense journalSeq. With {@code faults} the ME also answers INVALID, CAPACITY (re-offered by a
 * RequestPendingDispatch resync), RELEASED (as if a floor covered the id), REJECTED, LEG_LIVE on an ORDER release with no
 * leg, and a 63 naming leg 0. After every core apply: the invariant set, dispatch density ({@code (old, new]} in
 * order), and every resync reply equal to its minted frame; a snapshot round trip at random steps.
 */
final class V3CoreFuzzDriver {

    private static final long ONE = V3Rig.ONE;
    private static final int C = (int) V3Genesis.ME_CAPACITY;

    /** Final but for {@link #loseATail}, which goes on with the core that lost its tail. */
    V3Rig r;
    /** The entries delivered since the loss, and whether the older core runs now (its story checks do not apply). */
    private List<Runnable> lost;
    private boolean older;
    /** Trades the older core refused and an operator skipped. */
    long skipped;
    private final Random rng;
    private final boolean faults;
    private final long seed;
    private final long behavior;
    private final boolean retries;
    private int step;

    // ---- the reference ME
    private final Map<Long, TreeSet<Long>> inflight = new HashMap<>();
    private final Map<Long, Long> floor = new HashMap<>();
    private final Set<Long> tomb = new HashSet<>();
    /** h -> {leg, qty, price, side, user}. */
    private final Map<Long, long[]> rest = new TreeMap<>();
    private long nextLeg = 1_000;
    private long nextTrade = 1;
    /** Ids for which the core has applied a resolving journal entry (record 3, or a trade/terminal of a CREATE: G1). */
    private final Set<String> resolvedAtCore = new HashSet<>();
    /** Every command the ME answered INVALID: INVALID is a function of the command, so a re-offer is INVALID again. */
    private final Set<String> invalid = new HashSet<>();
    /** Every trading or orphan id the core minted, per order: {idLow, kind}. */
    private final Map<Long, List<long[]>> mintedIds = new HashMap<>();

    // ---- the forwarder and the journal
    private final ArrayDeque<CoreEngineEvent.MeDispatch> inbox = new ArrayDeque<>();
    private final Map<Long, CoreEngineEvent.MeDispatch> minted = new HashMap<>();
    private final ArrayDeque<Runnable> journal = new ArrayDeque<>();
    private boolean resyncWanted;

    // ---- what the fuzz observed (the tests read these)
    final Set<Long> diedFlagged = new HashSet<>();
    long resyncs;
    long roundTrips;
    long capacityInjected;
    long invalidInjected;
    long releasedInjected;
    long legLiveInjected;
    long legZeroInjected;
    long releaseMints;
    /** Retries of a create whose requestId the core still remembered (the stored-decision oracle ran). */
    long retriesChecked;
    /** Of those, retries offered while the market or GLOBAL gate was closed. */
    long retriesUnderClosedGate;
    /** Of those, retries of a GTD create offered after its deadline passed. */
    long retriesPastDeadline;
    long gateCloses;

    // ---- the creates the users sent (copies taken before the apply), for retries with the same requestId
    private final List<CreateOrderCommand> sent = new ArrayList<>();

    // ---- the story: stops, icebergs, trades inside a command, leader changes (off unless asked for)
    private boolean story;
    private final ArrayDeque<Runnable> delivered = new ArrayDeque<>();
    private long quotes;
    private long terms;
    private long position = 1_000;
    long leaderChanges;
    long redelivered;
    long stopsFired;
    /** Trades that were the first word about a leg of a pending create, and of a pending amend. */
    long createLegsFirstSeenInATrade;
    long amendLegsFirstSeenInATrade;
    /** Trades on an order that had been given an older leg before. */
    long tradesOnALaterLeg;
    /** Orders that wait in the core whose cancel or expiry was accepted during a start check, and those that ended later. */
    long heldByACancel;
    long heldByAnExpiry;
    long heldEnded;
    /** Cancels minted while a check was open. */
    long cancelsDuringACheck;
    /** Outcomes of the last command of an order that arrived when that command was no longer pending. */
    long lastCommandAnsweredLate;

    V3CoreFuzzDriver(final long seed, final boolean faults) {
        this(seed, faults, 5, false);
    }

    /**
     * A driver that also sends stops and icebergs, amends prices, lets the ME trade inside a create or an amend (the trades
     * are journaled before the outcome) and changes the leader: the start check opens and is answered, the new forwarder
     * asks for every pending command again (late copies of the old one included) and the bridge sends the last entries again.
     */
    static V3CoreFuzzDriver story(final long seed) {
        final V3CoreFuzzDriver d = new V3CoreFuzzDriver(seed, true);
        d.story = true;
        d.quote();
        return d;
    }

    /**
     * {@code behavior} is the recorded core behaviour (5, the only one the core runs). With {@code retries} about one step in seven is drawn from
     * the retry verbs instead: a retry of an earlier create with the same requestId and payload, an ADMIN close of the
     * market or GLOBAL gate, or a jump past a GTD create's deadline (swept) followed by its retry. Without {@code retries}
     * the random sequence is exactly the original one.
     */
    V3CoreFuzzDriver(final long seed, final boolean faults, final long behavior, final boolean retries) {
        this.seed = seed;
        this.faults = faults;
        this.behavior = behavior;
        this.retries = retries;
        this.r = V3Rig.openAt(behavior);
        this.rng = new Random(seed);
        for (long u = 1; u <= 3; u++) {
            r.deposit(u, V3Rig.USD, 10_000_000 * ONE);
            r.deposit(u, V3Rig.BTC, 100_000 * ONE);
        }
    }

    private String tag() {
        return "seed " + seed + (faults ? " (faults)" : "") + " behaviour " + behavior + (retries ? " (retries)" : "") + " step "
                + step;
    }

    void run(final int steps) {
        for (int i = 0; i < steps; i++) {
            step = i;
            if (retries && rng.nextInt(100) < 15) {
                retryVerb();
                continue;
            }
            if (story && r.engine.startCheck().openParts() == com.openexchange.core.domain.StartCheckView.PART_OPERATOR
                    && rng.nextInt(4) == 0) {
                operatorPasses();
            }
            if (story && r.engine.startCheck().openChecks() != 0 && rng.nextInt(100) < 25) {
                duringACheck();
                continue;
            }
            if (story && rng.nextInt(100) < 25) {
                storyVerb();
                continue;
            }
            final int roll = rng.nextInt(100);
            if (roll < 18) {
                userCreate();
            } else if (roll < 26) {
                userCancel();
            } else if (roll < 32) {
                userAmend();
            } else if (roll < 56) {
                meProcess();
            } else if (roll < 78) {
                deliver(1 + rng.nextInt(3));
            } else if (roll < 88) {
                meTrade();
            } else if (roll < 91) {
                resyncWanted = true;
                resync();
            } else if (roll < 94) {
                adminOpen();
            } else if (roll < 96) {
                sweep();
            } else if (roll < 98 && faults) {
                legZero();
            } else {
                roundTrips++;
                ReleaseTestSupport.roundTrip(r.engine, tag());
            }
        }
    }

    // ---------------------------------------------------------------- the story

    private void storyVerb() {
        final int v = rng.nextInt(100);
        if (v < 20) {
            userStop();
        } else if (v < 40) {
            userIceberg();
        } else if (v < 60) {
            quote();
        } else if (v < 85) {
            userAmend();
        } else if (v < 91) {
            leaderChange();
        } else {
            matchAnswers();
            deliver(20);
        }
    }

    private static boolean waitsInTheCore(final CoreOrder o) {
        return o.status == com.openexchange.core.domain.OrderStatus.PENDING_TRIGGER.code()
                || (o.orderType == OrderEngine.TYPE_ICEBERG && o.sliceRemainingQty == 0 && o.hiddenQty > 0);
    }

    private Set<Long> held() {
        final Set<Long> out = new HashSet<>();
        r.engine.orders().orders().forEachByOrderId(o -> {
            if (o.has(CoreOrder.F_CANCEL_PENDING) && waitsInTheCore(o)) {
                out.add(o.orderId);
            }
        });
        return out;
    }

    /** What a user, the clock and the market do while a check is open, the orders that wait in the core first. */
    private void duringACheck() {
        final int v = rng.nextInt(100);
        final Set<Long> before = held();
        if (v < 45) {
            final List<CoreOrder> l = live();
            l.removeIf(o -> !waitsInTheCore(o) || o.has(CoreOrder.F_CANCEL_PENDING));
            if (!l.isEmpty()) {
                final CoreOrder o = l.get(rng.nextInt(l.size()));
                final long user = o.userId, id = o.orderId;
                core(() -> ReleaseTestSupport.cancel(r, user, id));
                assertTrue(tag() + ": not ended during the check", r.engine.orders().orders().get(id) == o);
            }
            heldByACancel += held().size() - before.size();
        } else if (v < 65) {
            sweep();
            heldByAnExpiry += held().size() - before.size();
        } else if (v < 90) {
            final long minted = r.engine.getDispatchSeq();
            userCancel();
            cancelsDuringACheck += r.engine.getDispatchSeq() - minted;
        } else {
            quote();
            assertEquals(tag() + ": no tick ends one during the check", before, held());
        }
    }

    private void userStop() {
        final int side = rng.nextInt(2);
        final boolean limit = rng.nextBoolean();
        final CreateOrderCommand c = r.limit(1 + rng.nextInt(3), side, 0L, (1 + rng.nextInt(10)) * (ONE / 10));
        c.orderType = limit ? OrderEngine.TYPE_STOP_LIMIT : OrderEngine.TYPE_STOP_LOSS;
        c.stopPrice = (side == 0 ? 101 + rng.nextInt(4) : 99 - rng.nextInt(4)) * ONE;
        if (limit) {
            c.price = c.stopPrice + (side == 0 ? ONE : -ONE);
        } else if (side == 0) {
            c.budget = 200 * c.quantity;
        }
        if (limit) {
            sometimesGtd(c);
        }
        core(() -> r.engine.orders().applyCreate(c, r.now));
    }

    private void userIceberg() {
        final CreateOrderCommand c = r.iceberg(1 + rng.nextInt(3), rng.nextInt(2), (97 + rng.nextInt(7)) * ONE,
                (4 + rng.nextInt(8)) * (ONE / 10), (1 + rng.nextInt(3)) * (ONE / 10));
        sometimesGtd(c);
        core(() -> r.engine.orders().applyCreate(c, r.now));
    }

    private void sometimesGtd(final CreateOrderCommand c) {
        if (rng.nextInt(3) == 0) {
            c.timeInForce = OrderEngine.TIF_GTD;
            c.expiresAtUs = r.now + 1_000 + rng.nextInt(8_000);
        }
    }

    private void quote() {
        final long bid = (95 + rng.nextInt(10)) * ONE;
        final long before = r.engine.orders().triggeredCount();
        if (opened()) {
            heldEnded += held().size();
        }
        core(() -> r.tick(++quotes, bid, bid + ONE, V3Rig.EPOCH));
        stopsFired += r.engine.orders().triggeredCount() - before;
        if (opened()) {
            assertTrue(tag() + ": the first tick after the opening ends them", held().isEmpty());
        }
    }

    private void leaderChange() {
        leaderChanges++;
        r.now += 1 + rng.nextInt(1_000);
        moneyAtTerm.put(terms + 1, r.engine.getJournalSeq());
        core(() -> assertTrue(r.engine.onLeadershipTerm(++terms, position += 64, r.now,
                com.openexchange.core.application.engine.config.TestBuilds.appVersion(0))));
        if (rng.nextBoolean()) {
            inbox.clear(); // what the old forwarder had not sent; otherwise its copies arrive beside the new ones
        }
        resyncWanted = true;
        resync();
        final List<Runnable> last = new ArrayList<>(delivered);
        for (int i = last.size() - rng.nextInt(last.size() + 1); i < last.size(); i++) {
            last.get(i).run();
            redelivered++;
        }
        if (rng.nextBoolean()) {
            matchAnswers();
        }
    }

    /** The answer to the newest open check: the head of the ME journal, delivered or not. */
    private void matchAnswers() {
        final var check = r.engine.startCheck();
        final int last = check.openChecks() - 1;
        if (last < 0) {
            return;
        }
        core(() -> {
            r.engine.startCheckEntry(0, check.checkTerm(last), check.checkTimeUs(last), r.jseq);
            r.engine.applyStartCheckReport(true, 1, r.now);
            if (check.checksDropped()) { // a ninth check: only the operator opens
                r.engine.applyStartCheckPass(8_400, check.checkTerm(last), check.checkTimeUs(last),
                        com.openexchange.core.domain.StartCheckView.PART_MATCH, check.unreadHead(), r.now);
            }
        });
    }

    /** The ME matches {@code taker}, just placed for {@code h}, against the book; {@code budget} 0 is no budget. */
    private void matchInside(final long h, final long[] taker, final long budget) {
        long left = budget == 0 ? Long.MAX_VALUE : budget;
        for (final long mh : new ArrayList<>(rest.keySet())) {
            final long[] maker = rest.get(mh);
            if (mh == h || maker[3] == taker[3] || maker[4] == taker[4]
                    || (taker[3] == 0 ? maker[2] > taker[2] : maker[2] < taker[2])) {
                continue;
            }
            final long qty = Math.min(maker[1], taker[1]);
            final long cost = com.openexchange.core.domain.FixedPoint.multiply(maker[2], qty);
            if (qty == 0 || cost > left) {
                return;
            }
            left -= cost;
            journalTrade(h, taker, mh, maker, maker[2], qty);
            if (maker[1] == 0) {
                rest.remove(mh);
                terminal(mh, maker[0], maker[4], V3Rig.ME_FILLED, 0);
            }
        }
    }

    /** A placed leg: its trades, then its end unless it rests. */
    private void place(final CoreEngineEvent.MeDispatch d, final long[] leg) {
        final long h = d.commandIdHigh();
        final String id = key(h, d.commandIdLow());
        journal.addLast(() -> resolvedAtCore.add(id)); // a trade or terminal right behind this resolves the command
        matchInside(h, leg, d.budget());
        if (leg[1] == 0) {
            terminal(h, leg[0], leg[4], V3Rig.ME_FILLED, 0);
        } else if (d.orderType() == OrderEngine.TYPE_MARKET || d.timeInForce() == OrderEngine.TIF_IOC) {
            terminal(h, leg[0], leg[4], V3Rig.ME_CANCELLED, 12);
        } else {
            rest.put(h, leg);
        }
        outcome(d, ReleaseTestSupport.APPLIED, leg[0], 0);
    }

    private void observeLeg(final long h, final long leg) {
        final CoreOrder o = r.engine.orders().orders().get(h);
        if (o == null || leg <= Math.max(o.currentLegId, o.oldLegId)) {
            return;
        }
        if (o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_CREATE) {
            createLegsFirstSeenInATrade++;
        } else if (o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_AMEND) {
            amendLegsFirstSeenInATrade++;
        }
        if (o.currentLegId != 0 || o.oldLegId != 0) {
            tradesOnALaterLeg++;
        }
    }

    // ---------------------------------------------------------------- the core side

    /** Run one core apply: mark, apply, then the invariant set, density and the inbox capture. */
    /** The entry came while the exchange only cancels, or lifts a hold: it may forget a command without an answer. */
    private boolean mayForget;

    private void core(final Runnable apply) {
        if (older) {
            apply.run();
            return;
        }
        final long before = r.engine.getDispatchSeq();
        final Set<Long> flagged = new HashSet<>();
        r.engine.orders().orders().forEachByOrderId(o -> {
            if (o.has(CoreOrder.F_ME_RELEASED)) {
                flagged.add(o.orderId);
            }
        });
        final boolean only = r.globalHas(GateReason.CANCELS_ONLY), held = r.engine.hold().held();
        r.mark();
        apply.run();
        mayForget = only || r.globalHas(GateReason.CANCELS_ONLY) || held && r.engine.hold().open();
        final long after = r.engine.getDispatchSeq();
        final List<CoreEngineEvent.MeDispatch> out = r.all(CoreEngineEvent.MeDispatch.class);
        assertEquals(tag() + ": every dispatchSeq of the apply is broadcast once (dense dispatchSeq)", after - before, out.size());
        for (int i = 0; i < out.size(); i++) {
            assertEquals(tag() + ": broadcast in ascending order", before + 1 + i, out.get(i).dispatchSeq());
            final CoreEngineEvent.MeDispatch d = out.get(i);
            minted.put(d.dispatchSeq(), d);
            inbox.addLast(d);
            if (d.kind() == DispatchKind.RELEASE_ID) {
                releaseMints++;
                mintedNotEarly(d);
            } else {
                mintedIds.computeIfAbsent(d.commandIdHigh(), k -> new ArrayList<>()).add(new long[] {d.commandIdLow(), d.kind().code()});
            }
        }
        for (final long h : flagged) {
            if (r.engine.orders().orders().get(h) == null) {
                diedFlagged.add(h);
            }
        }
        if (!r.engine.hold().open()) {
            for (final CoreEngineEvent.MeDispatch d : out) {
                assertTrue(tag() + ": no create and no amend is minted while held: " + d.render(),
                        d.kind() == DispatchKind.CANCEL || d.kind() == DispatchKind.RELEASE_ID);
            }
        }
        ReleaseTestSupport.checkInvariants(r, tag());
        assertEquals(tag() + ": the reference ME never makes the core latch", com.openexchange.core.domain.FeedHaltReason.NONE,
                r.feed().latchReason());
    }

    private void userCreate() {
        final long user = 1 + rng.nextInt(3);
        final int side = rng.nextInt(2);
        final long px = (95 + rng.nextInt(11)) * ONE;
        final long qty = (1 + rng.nextInt(10)) * (ONE / 10);
        final CreateOrderCommand c = r.limit(user, side, px, qty);
        final int t = rng.nextInt(100);
        if (t < 8) {
            c.timeInForce = OrderEngine.TIF_IOC;
        } else if (t < 12) {
            c.timeInForce = OrderEngine.TIF_FOK;
        } else if (t < 22) {
            c.timeInForce = OrderEngine.TIF_GTD;
            c.expiresAtUs = r.now + 1_000 + rng.nextInt(20_000);
        }
        if (retries) {
            sent.add(copy(c));
        }
        core(() -> r.engine.orders().applyCreate(c, r.now));
    }

    // ---------------------------------------------------------------- the retry verbs

    private static CreateOrderCommand copy(final CreateOrderCommand c) {
        final CreateOrderCommand k = new CreateOrderCommand();
        k.reset();
        k.correlationId = c.correlationId;
        k.userId = c.userId;
        k.clientOrderIdHigh = c.clientOrderIdHigh;
        k.clientOrderIdLow = c.clientOrderIdLow;
        k.requestIdHigh = c.requestIdHigh;
        k.requestIdLow = c.requestIdLow;
        k.marketId = c.marketId;
        k.side = c.side;
        k.orderType = c.orderType;
        k.timeInForce = c.timeInForce;
        k.price = c.price;
        k.quantity = c.quantity;
        k.budget = c.budget;
        k.stopPrice = c.stopPrice;
        k.trailingDelta = c.trailingDelta;
        k.displayQty = c.displayQty;
        k.expiresAtUs = c.expiresAtUs;
        k.flags = c.flags;
        return k;
    }

    private void retryVerb() {
        final int v = rng.nextInt(3);
        if (v == 0) {
            if (!sent.isEmpty()) {
                retry(sent.get(sent.size() - 1 - rng.nextInt(Math.min(sent.size(), 40))));
            }
        } else if (v == 1) {
            gateClose();
        } else {
            pastDeadline();
        }
    }

    /** ADMIN SUSPEND of the market gate or of GLOBAL; {@link #adminOpen} (and the drain) reopen them. */
    private void gateClose() {
        final int gate = rng.nextBoolean() ? V3Rig.MKT : OrderEntryGate.GLOBAL;
        gateCloses++;
        core(() -> r.adminGate(gate, GateState.SUSPENDED, GateReason.ADMIN));
    }

    /** Jump just past the deadline of a GTD create still in the future, sweep, then retry that create. */
    private void pastDeadline() {
        CreateOrderCommand gtd = null;
        for (int i = sent.size() - 1; i >= 0 && i >= sent.size() - 40; i--) {
            final CreateOrderCommand c = sent.get(i);
            if (c.timeInForce == OrderEngine.TIF_GTD && c.expiresAtUs > r.now) {
                gtd = c;
                break;
            }
        }
        if (gtd == null) {
            return;
        }
        r.now = gtd.expiresAtUs + 1 + rng.nextInt(1_000);
        core(() -> r.engine.sweep(r.now));
        retry(gtd);
    }

    private static long[] balances(final V3Rig r) {
        final List<Long> out = new ArrayList<>();
        r.engine.forEachAccountByUserId(a -> {
            out.add(a.userId());
            for (int asset = 0; asset < com.openexchange.core.domain.Asset.count(); asset++) {
                out.add(a.available(asset));
                out.add(a.locked(asset));
            }
        });
        final long[] b = new long[out.size()];
        for (int i = 0; i < b.length; i++) {
            b[i] = out.get(i);
        }
        return b;
    }

    /**
     * Offer {@code original} again (same requestId, same payload). Every behaviour: the conservation set after the apply
     * (through {@link #core}). When the core still remembers the requestId, nothing is created twice: no dispatch, no new
     * order, no balance moves. Under behaviour 5 the answer is also exactly the stored decision, whatever the gate and the
     * clock say now: one duplicate ack naming the stored orderId, or the stored reject.
     */
    private void retry(final CreateOrderCommand original) {
        final CreateOrderCommand c = copy(original);
        final RequestTable.Entry seen = r.engine.orders().requests().get(c.userId, c.requestIdHigh, c.requestIdLow);
        if (seen == null || seen.expiresAtUs <= r.now) {
            return; // forgotten: a retry would be a new create, which the plain create verb already covers
        }
        final long storedOrder = seen.orderId;
        final int storedReason = seen.reason & 0xFF;
        final boolean closed = r.engine.gate().state(V3Rig.MKT) != GateState.OPEN
                || r.engine.gate().state(OrderEntryGate.GLOBAL) != GateState.OPEN;
        final boolean pastDeadline = c.timeInForce == OrderEngine.TIF_GTD && c.expiresAtUs <= r.now;
        final long dispatchBefore = r.engine.getDispatchSeq();
        final int ordersBefore = r.engine.orders().orders().size();
        final long nextOrderBefore = r.engine.getNextOrderId();
        final long[] balancesBefore = balances(r);
        core(() -> r.engine.orders().applyCreate(c, r.now));
        retriesChecked++;
        if (closed) {
            retriesUnderClosedGate++;
        }
        if (pastDeadline) {
            retriesPastDeadline++;
        }
        final String what = tag() + ": retry of request " + c.requestIdLow + " (stored order " + storedOrder + " reason "
                + storedReason + (closed ? ", gate closed" : "") + (pastDeadline ? ", past its GTD deadline" : "") + ")";
        assertEquals(what + ": no dispatch minted", dispatchBefore, r.engine.getDispatchSeq());
        assertEquals(what + ": no order created", ordersBefore, r.engine.orders().orders().size());
        assertEquals(what + ": no orderId consumed", nextOrderBefore, r.engine.getNextOrderId());
        assertTrue(what + ": no balance moved", java.util.Arrays.equals(balancesBefore, balances(r)));
        final List<CoreEngineEvent.OrderAck> acks = r.all(CoreEngineEvent.OrderAck.class);
        final List<CoreEngineEvent.OrderReject> rejects = r.all(CoreEngineEvent.OrderReject.class);
        if (storedReason == 0) {
            assertTrue(what + ": answered with the stored acceptance, got " + r.events(), rejects.isEmpty() && acks.size() == 1);
            assertTrue(what + ": the ack is marked duplicate", acks.get(0).duplicate());
            assertEquals(what + ": the ack names the stored orderId", storedOrder, acks.get(0).orderId());
        } else {
            assertTrue(what + ": answered with the stored reject, got " + r.events(), acks.isEmpty() && rejects.size() == 1);
            assertEquals(what + ": the stored reject reason", storedReason, rejects.get(0).reason().code());
        }
    }

    private List<CoreOrder> live() {
        final List<CoreOrder> out = new ArrayList<>();
        r.engine.orders().orders().forEachByOrderId(out::add);
        return out;
    }

    private void userCancel() {
        final List<CoreOrder> l = live();
        if (l.isEmpty()) {
            return;
        }
        final CoreOrder o = l.get(rng.nextInt(l.size()));
        final long user = o.userId;
        final long id = o.orderId;
        core(() -> ReleaseTestSupport.cancel(r, user, id));
    }

    private void userAmend() {
        final List<CoreOrder> l = live();
        l.removeIf(o -> o.currentLegId == 0 || o.has(CoreOrder.F_DISPATCH_PENDING) || o.has(CoreOrder.F_CANCEL_PENDING)
                || o.has(CoreOrder.F_REPLACE_PENDING) || o.has(CoreOrder.F_IOC) || o.has(CoreOrder.F_FOK));
        if (l.isEmpty()) {
            return;
        }
        final CoreOrder o = l.get(rng.nextInt(l.size()));
        final long newQty = o.filledQty + (1 + rng.nextInt(10)) * (ONE / 10);
        final long user = o.userId;
        final long id = o.orderId;
        final long newPx = story && rng.nextInt(4) != 0 ? (o.side == 0 ? 99 + rng.nextInt(7) : 101 - rng.nextInt(7)) * ONE : 0L;
        core(() -> r.amend(user, id, newPx, newQty));
    }

    private void adminOpen() {
        core(() -> {
            if (r.engine.gate().state(V3Rig.MKT) != GateState.OPEN) {
                r.adminGate(V3Rig.MKT, GateState.OPEN, GateReason.ADMIN);
            }
            if (r.engine.gate().state(OrderEntryGate.GLOBAL) != GateState.OPEN) {
                r.adminGate(OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.ADMIN);
            }
        });
    }

    private void sweep() {
        r.now += 1 + rng.nextInt(5_000);
        final int before = held().size();
        core(() -> r.engine.sweep(r.now));
        if (story && opened()) {
            heldEnded += before;
            assertTrue(tag() + ": the first sweep after the opening ends them", held().isEmpty());
        }
    }

    private void legZero() {
        final List<CoreOrder> l = live();
        if (l.isEmpty()) {
            return;
        }
        final CoreOrder o = l.get(rng.nextInt(l.size()));
        final long id = o.orderId;
        final long user = o.userId;
        legZeroInjected++;
        final long js = ++r.jseq; // journal order: the seq is taken when the ME journals the entry
        final long g = ++r.egress;
        final long at = r.now;
        journal.addLast(() -> core(() -> r.engine.onMeTerminal(g, js, 0L, user, V3Rig.MKT, V3Rig.ME_CANCELLED, 0, at, id,
                V3Rig.EPOCH, r.now)));
    }

    /** The forwarder's resync: every pending entry, each reply equal to its minted frame, appended to the inbox. */
    private void resync() {
        if (!resyncWanted) {
            return;
        }
        resyncWanted = false;
        resyncs++;
        core(() -> r.engine.orders().applyRequestPendingDispatch(0x5E, 0L, 4096));
        final Set<Long> given = new HashSet<>();
        for (final CoreEngineEvent.MeDispatchReply d : r.all(CoreEngineEvent.MeDispatchReply.class)) {
            given.add(d.dispatchSeq());
            final CoreEngineEvent.MeDispatch m = minted.get(d.dispatchSeq());
            assertEquals(tag() + ": the reply equals the minted frame", m.render().replace("MEDISPATCH", "DISPATCHREPLY"), d.render());
            inbox.addLast(m);
        }
        final boolean only = r.globalHas(GateReason.CANCELS_ONLY);
        for (final CoreOrder o : live()) {
            if (o.has(CoreOrder.F_DISPATCH_PENDING)) {
                final boolean entry = o.pendingKind != CoreOrder.PK_CANCEL;
                final boolean back = entry && (only || forgotten.getOrDefault(o.orderId, -1L) >= minted.get(o.pendingDispatchSeq).commandIdLow());
                assertEquals(tag() + ": given, order " + o.orderId + " kind " + o.pendingKind, !back, given.contains(o.pendingDispatchSeq));
                keptBack += back ? 1 : 0;
                keptBackAfterTheOpening += back && !only ? 1 : 0;
            }
        }
    }

    /** Deliver up to {@code n} ME journal entries to the core, in order. */
    private void deliver(final int n) {
        for (int i = 0; i < n && !journal.isEmpty(); i++) {
            final Runnable entry = journal.pollFirst();
            if (lost != null) {
                lost.add(entry);
            }
            entry.run();
            if (story) {
                delivered.addLast(entry);
                if (delivered.size() > 20) {
                    delivered.removeFirst();
                }
            }
        }
    }

    // ---------------------------------------------------------------- the reference ME

    private static String key(final long h, final long low) {
        return h + "/" + low;
    }

    private long ledgerSize() {
        long n = 0;
        for (final TreeSet<Long> s : inflight.values()) {
            n += s.size();
        }
        return n;
    }

    private boolean recorded(final long h, final long low) {
        final TreeSet<Long> s = inflight.get(h);
        return s != null && s.contains(low);
    }

    private void record(final long h, final long low, final int kind) {
        inflight.computeIfAbsent(h, k -> new TreeSet<>()).add(low);
    }

    /** Journal a record 3 for {@code d} (the tail; the CAPACITY row reports ledgerSize = C). */
    private void outcome(final CoreEngineEvent.MeDispatch d, final int result, final long leg, final int reason) {
        final long size = result == ReleaseTestSupport.CAPACITY ? C : ledgerSize();
        final long js = ++r.jseq;
        final long g = ++r.egress;
        final int kind = d.kind().code();
        final long at = r.now;
        journal.addLast(() -> {
            final MeOutcomeView v = new MeOutcomeView();
            v.egressSeq = g;
            v.journalSeq = js;
            v.meEpoch = V3Rig.EPOCH;
            v.commandIdHigh = d.commandIdHigh();
            v.commandIdLow = d.commandIdLow();
            v.userId = Math.max(1L, d.userId());
            v.omsOrderId = Math.max(1L, d.omsOrderId());
            v.oldOrderId = d.oldOrderId();
            v.price = d.price();
            v.quantity = d.quantity();
            v.budget = d.budget();
            v.marketId = Math.max(1, d.marketId());
            v.commandKind = kind;
            v.orderType = d.orderType();
            v.orderSide = d.side();
            v.appliedPosition = g;
            v.meTimestamp = at;
            v.orderId = result <= 1 ? leg : 0L;
            v.status = result == 0 ? 0 : result == 1 ? 4 : -1;
            v.reason = reason;
            v.result = result;
            v.timeInForce = d.timeInForce();
            v.expectedOldRemaining = d.expectedOldRemaining();
            v.ledgerSize = size;
            v.ledgerCapacity = C;
            v.behaviorVersion = V3Genesis.ME_BEHAVIOR;
            final CoreOrder known = r.engine.orders().orders().get(d.commandIdHigh());
            if (known != null && !known.has(CoreOrder.F_DISPATCH_PENDING) && d.commandIdLow() >> 2 == known.attempt) {
                lastCommandAnsweredLate++;
            }
            resolvedAtCore.add(key(d.commandIdHigh(), d.commandIdLow())); // applied in the next line, before any mint it causes
            core(() -> r.apply(v));
        });
    }

    private void terminal(final long h, final long leg, final long user, final int status, final int reason) {
        final long js = ++r.jseq;
        final long g = ++r.egress;
        final long at = r.now;
        journal.addLast(() -> {
            implicitEvidence(h);
            core(() -> r.engine.onMeTerminal(g, js, leg, user, V3Rig.MKT, status, reason, at, h, V3Rig.EPOCH, r.now));
        });
    }

    /** A trade or terminal of {@code h} applied by the core resolves its CREATE ids (M1/M4 implicit acks). */
    private void implicitEvidence(final long h) {
        for (final long[] id : mintedIds.getOrDefault(h, List.of())) {
            if (id[1] == 0) {
                resolvedAtCore.add(key(h, id[0]));
            }
        }
    }

    /**
     * G1 "minted strictly after its resolving entry": every id of h at or below an UP_TO floor (every CREATE id for an
     * ORDER; rule 3 makes an ORDER over a CANCEL or AMEND in flight moot) has a resolving entry the core already applied.
     */
    private void mintedNotEarly(final CoreEngineEvent.MeDispatch d) {
        final long h = d.commandIdHigh();
        for (final long[] id : mintedIds.getOrDefault(h, List.of())) {
            final boolean covered = d.releaseScope() == ReleaseScope.ORDER ? id[1] == 0 : id[0] <= d.commandIdLow();
            final CoreOrder o = r.engine.orders().orders().get(h);
            if (covered && d.releaseScope() == ReleaseScope.UP_TO && mayForget && o != null
                    && o.has(CoreOrder.F_CANCEL_PENDING) && o.has(CoreOrder.F_DISPATCH_PENDING) && id[0] == d.commandIdLow()
                    && id[0] == minted.get(o.pendingDispatchSeq).commandIdLow() && o.pendingKind != CoreOrder.PK_CANCEL) {
                forgotten.put(h, id[0]); // the match engine is told to forget it, whatever became of it
                forgets++;
                continue;
            }
            if (covered && !resolvedAtCore.contains(key(h, id[0]))) {
                fail(tag() + ": release " + d.render() + " minted before the core applied a resolution of id " + key(h, id[0]));
            }
        }
    }

    /** The ME applies the oldest inbox entry (rows, 4.2 for a release). */
    private void meProcess() {
        if (inbox.isEmpty()) {
            return;
        }
        final CoreEngineEvent.MeDispatch d = inbox.pollFirst();
        final long h = d.commandIdHigh();
        final long low = d.commandIdLow();
        if (d.kind() == DispatchKind.RELEASE_ID) {
            release(h, low, d.releaseScope());
            return;
        }
        if (tomb.contains(h) || (floor.containsKey(h) && low <= floor.get(h))) {
            outcome(d, ReleaseTestSupport.RELEASED, 0L, 0); // B2
            return;
        }
        if (recorded(h, low)) {
            return; // B3: an equal-intent duplicate is suppressed, nothing journaled
        }
        if (invalid.contains(key(h, low))) {
            outcome(d, ReleaseTestSupport.INVALID, 0L, 0); // the same command is INVALID again; nothing is drawn
            return;
        }
        if (faults) {
            final int f = rng.nextInt(100);
            if (f < 4) {
                invalidInjected++;
                invalid.add(key(h, low));
                outcome(d, ReleaseTestSupport.INVALID, 0L, 0);
                return;
            }
            if (f < 7) {
                capacityInjected++;
                outcome(d, ReleaseTestSupport.CAPACITY, 0L, 0);
                resyncWanted = true;
                return;
            }
            if (f < 9 && d.kind() != DispatchKind.CANCEL) {
                // as if a floor at this id existed (another release path): RELEASED, every id of h at or below it gone
                releasedInjected++;
                floor.merge(h, low, Math::max);
                final TreeSet<Long> s = inflight.get(h);
                if (s != null) {
                    s.headSet(low, true).clear();
                }
                outcome(d, ReleaseTestSupport.RELEASED, 0L, 0);
                return;
            }
        }
        final long[] leg = rest.get(h);
        switch (d.kind()) {
            case CREATE: {
                record(h, low, 0);
                final long newLeg = ++nextLeg;
                if (faults && rng.nextInt(100) < 5) {
                    outcome(d, ReleaseTestSupport.REJECTED, newLeg, 3);
                } else if (story && d.timeInForce() != OrderEngine.TIF_FOK) {
                    place(d, new long[] {newLeg, d.quantity(), d.price(), d.side(), d.userId()});
                } else if (d.timeInForce() == OrderEngine.TIF_IOC || d.timeInForce() == OrderEngine.TIF_FOK) {
                    terminal(h, newLeg, d.userId(), V3Rig.ME_CANCELLED, 12); // The ME ends it inside the create
                    outcome(d, ReleaseTestSupport.APPLIED, newLeg, 0);
                } else {
                    rest.put(h, new long[] {newLeg, d.quantity(), d.price(), d.side(), d.userId()});
                    outcome(d, ReleaseTestSupport.APPLIED, newLeg, 0);
                }
                break;
            }
            case CANCEL: {
                record(h, low, 1);
                if (leg != null && leg[0] == d.oldOrderId()) {
                    rest.remove(h);
                    terminal(h, leg[0], leg[4], V3Rig.ME_CANCELLED, 0);
                    outcome(d, ReleaseTestSupport.APPLIED, leg[0], 0);
                } else {
                    outcome(d, ReleaseTestSupport.UNKNOWN_LEG, 0L, 0);
                }
                break;
            }
            default: { // AMEND (the old leg's remaining must equal expectedOldRemaining)
                record(h, low, 2);
                if (leg == null || leg[0] != d.oldOrderId()) {
                    outcome(d, ReleaseTestSupport.UNKNOWN_LEG, 0L, 0);
                } else if (story && d.quantity() - (d.expectedOldRemaining() - leg[1]) > 0
                        && leg[1] <= d.expectedOldRemaining()) {
                    rest.remove(h); // the replacement gets what the fills since the mint leave of it
                    place(d, new long[] {++nextLeg, d.quantity() - (d.expectedOldRemaining() - leg[1]), d.price(), leg[3], leg[4]});
                } else if (leg[1] != d.expectedOldRemaining()) {
                    outcome(d, ReleaseTestSupport.REJECTED, leg[0], 16);
                } else {
                    final long newLeg = ++nextLeg;
                    rest.put(h, new long[] {newLeg, d.quantity(), d.price(), leg[3], leg[4]});
                    outcome(d, ReleaseTestSupport.APPLIED, newLeg, 0);
                }
                break;
            }
        }
    }

    private void release(final long h, final long f, final ReleaseScope scope) {
        final int result;
        int removed = 0;
        if (scope == ReleaseScope.UP_TO) {
            if (tomb.contains(h) || (floor.containsKey(h) && f <= floor.get(h))) {
                return; // NOOP: an all-NOOP frame is never journaled
            }
            final TreeSet<Long> s = inflight.get(h);
            if (s != null) {
                removed = s.headSet(f, true).size();
                s.headSet(f, true).clear();
            }
            floor.put(h, f);
            result = ReleaseTestSupport.R_APPLIED;
        } else {
            if (tomb.contains(h)) {
                return; // NOOP
            }
            if (rest.containsKey(h) || (faults && rng.nextInt(100) < 15)) {
                if (!rest.containsKey(h)) {
                    legLiveInjected++;
                }
                result = ReleaseTestSupport.R_LEG_LIVE;
            } else {
                final TreeSet<Long> s = inflight.remove(h);
                if (s != null) {
                    removed = s.size();
                }
                floor.remove(h);
                tomb.add(h);
                result = ReleaseTestSupport.R_APPLIED;
            }
        }
        final long js = ++r.jseq;
        final long g = ++r.egress;
        final long size = ledgerSize();
        final int rm = removed;
        final int tombstones = tomb.size();
        journal.addLast(() -> {
            final MeReleaseView v = new MeReleaseView();
            v.egressSeq = g;
            v.journalSeq = js;
            v.meEpoch = V3Rig.EPOCH;
            v.releaseSeq = js;
            v.ledgerSize = size;
            v.ledgerCapacity = C;
            v.tombstoneRanges = tombstones;
            v.add(h, f, scope == ReleaseScope.ORDER ? 1 : 0, result, rm);
            if (forgotten.getOrDefault(h, -1L) == f) {
                resolvedAtCore.add(key(h, f)); // everything it did stands before this entry
            }
            core(() -> r.apply(v));
        });
    }

    /** The ME trades two resting legs that cross (different users); the exhausted legs journal FILLED. */
    private void meTrade() {
        long[] buy = null, sell = null;
        long bh = 0, sh = 0;
        final List<Long> hs = new ArrayList<>(rest.keySet());
        java.util.Collections.shuffle(hs, rng);
        for (final long h : hs) {
            final long[] l = rest.get(h);
            if (l[3] == 0 && buy == null) {
                buy = l;
                bh = h;
            } else if (l[3] == 1 && sell == null) {
                sell = l;
                sh = h;
            }
        }
        if (buy == null || sell == null || buy[2] < sell[2] || buy[4] == sell[4]) {
            return;
        }
        final long qty = Math.min(Math.min(buy[1], sell[1]), (1 + rng.nextInt(5)) * (ONE / 10));
        final long px = sell[2];
        if (rng.nextBoolean()) {
            journalTrade(bh, buy, sh, sell, px, qty);
        } else {
            journalTrade(sh, sell, bh, buy, px, qty);
        }
        if (buy[1] == 0) {
            rest.remove(bh);
            terminal(bh, buy[0], buy[4], V3Rig.ME_FILLED, 0);
        }
        if (sell[1] == 0) {
            rest.remove(sh);
            terminal(sh, sell[0], sell[4], V3Rig.ME_FILLED, 0);
        }
    }

    private void journalTrade(final long takerH, final long[] taker, final long makerH, final long[] maker, final long px,
                              final long qty) {
        final long tradeId = nextTrade++;
        final long js = ++r.jseq;
        final long g = ++r.egress;
        final long at = r.now;
        journal.addLast(() -> implicitEvidence2(takerH, makerH));
        journal.addLast(() -> {
            observeLeg(takerH, taker[0]);
            observeLeg(makerH, maker[0]);
            core(() -> r.engine.onMeTrade(g, js, tradeId, V3Rig.MKT, taker[0], taker[4], maker[0], maker[4], px, qty,
                    taker[3] == 0, at, takerH, makerH, V3Rig.EPOCH, r.now));
        });
        taker[1] -= qty;
        maker[1] -= qty;
    }

    private void implicitEvidence2(final long a, final long b) {
        // bookkeeping only (no core apply, no journalSeq): the trade right behind this marker is the evidence
        implicitEvidence(a);
        implicitEvidence(b);
    }

    // ---------------------------------------------------------------- a held and a sealed exchange

    /** Neither a start check nor a hold keeps an accepted cancel or expiry waiting. */
    private boolean opened() {
        return r.engine.startCheck().openChecks() == 0 && r.engine.hold().open();
    }

    /** Trades booked while held; holds in which a trade came after the last pending command had its answer. */
    long tradesWhileHeld;
    long holdsWithATradeAfterTheCommands;
    long lifts;
    long drains;
    long refusedWhileHeld;
    /** What the money database has from before each term. */
    private final Map<Long, Long> moneyAtTerm = new HashMap<>();

    void moneyJournalOn() {
        final var c = new com.openexchange.core.domain.commands.SetMoneyJournalCommand();
        c.reset();
        c.setEnabled(true);
        core(() -> r.engine.applyCommand(com.openexchange.core.application.engine.CoreEngine.CMD_SET_MONEY_JOURNAL, c, r.now));
        r.deposit(1, V3Rig.USD, ONE); // the first movement writes the opening balances before it
    }

    private int missing() {
        return r.engine.holdView().missing();
    }

    private int refusals() {
        int n = 0;
        for (final CoreEngineEvent.OrderReject x : r.all(CoreEngineEvent.OrderReject.class)) {
            n += x.reason() == (r.engine.hold().sealed() ? com.openexchange.core.domain.CoreRejectReason.EXCHANGE_SEALED
                    : com.openexchange.core.domain.CoreRejectReason.EXCHANGE_HELD) ? 1 : 0;
        }
        return n;
    }

    /** What users and operators go on sending; each is refused and changes nothing. */
    private void refusedVerb() {
        final byte[] before = ReleaseTestSupport.image(r.engine);
        final long refused = r.engine.hold().refusedCount();
        final int v = rng.nextInt(4);
        final List<CoreOrder> l = live();
        if (v == 0 || l.isEmpty()) {
            core(() -> r.engine.orders().applyCreate(r.limit(1, 0, 100 * ONE, ONE), r.now));
            assertEquals(tag(), 1, refusals());
        } else if (v == 1) {
            final CoreOrder o = l.get(rng.nextInt(l.size()));
            final long user = o.userId, id = o.orderId;
            core(() -> ReleaseTestSupport.cancel(r, user, id));
            assertEquals(tag(), 1, refusals());
        } else if (v == 2) {
            final CoreOrder o = l.get(rng.nextInt(l.size()));
            final long user = o.userId, id = o.orderId;
            core(() -> r.amend(user, id, 0L, ONE));
            assertEquals(tag(), 1, refusals());
        } else {
            core(() -> r.adminGate(OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.ADMIN));
        }
        assertEquals(tag() + ": refused", refused + 1, r.engine.hold().refusedCount());
        org.junit.Assert.assertArrayEquals(tag() + ": a refused command changes nothing", before, ReleaseTestSupport.image(r.engine));
        refusedWhileHeld++;
    }

    /** What the operator does when nothing else is open. */
    private void operatorPasses() {
        core(r::operatorPasses);
    }

    /** Every part of the newest check, so that a hold can end it. */
    private void checksAnswered() {
        matchAnswers();
        final var check = r.engine.startCheck();
        final int n = check.openChecks();
        if (n == 0) {
            return;
        }
        core(() -> {
            for (int i = 0; i < n; i++) {
                r.engine.startCheckEntry(i, check.checkTerm(i), check.checkTimeUs(i), moneyAtTerm.get(check.checkTerm(i)));
            }
            r.engine.applyStartCheckReport(false, n, r.now);
            if (check.openChecks() != 0 && check.checksDropped()) {
                final int last = check.openChecks() - 1;
                r.engine.applyStartCheckPass(8_401, check.checkTerm(last), check.checkTimeUs(last),
                        com.openexchange.core.domain.StartCheckView.PART_MONEY, 0L, r.now);
            }
        });
        operatorPasses();
    }

    /**
     * Hold the exchange with whatever is on its way, let the match engine finish it in random steps, and check that nothing
     * can come any more once nothing is missing: every trade the match engine ever made is booked, and what still lies in
     * the forwarder's or the bridge's hands adds none. The match engine's {@link #meTrade} (two resting legs that cross) is
     * left out: a real one trades inside a command only.
     */
    void holdUntilDrained(final String id) {
        r.engine.setLogPosition(position += 64);
        core(() -> r.engine.applyExchangeHold(8_700, false, id, r.now));
        assertTrue(tag(), r.engine.hold().held());
        final long tradesAtHold = r.engine.getLastAppliedTradeId();
        long tradesWhenTheCommandsEnded = -1;
        for (int i = 0; missing() != 0; i++) {
            assertTrue(tag() + ": the hold drains, missing " + missing() + " commands " + r.engine.orders().pendingCommands()
                    + " releases " + r.engine.orders().pendingReleases(), i < 20_000);
            if (r.engine.orders().pendingCommands() == 0 && r.engine.orders().pendingReleases() != 0) {
                if (tradesWhenTheCommandsEnded < 0) {
                    tradesWhenTheCommandsEnded = r.engine.getLastAppliedTradeId();
                }
            }
            final long money = r.engine.getJournalSeq();
            final long trades = r.engine.getLastAppliedTradeId();
            final int v = rng.nextInt(1_000);
            if (v < 400) {
                meProcess();
            } else if (v < 750) {
                deliver(1);
            } else if (v < 800) {
                resyncWanted = true;
                resync();
            } else if (v < 880) {
                refusedVerb();
            } else if (v < 910) {
                sweep();
            } else if (v < 940) {
                quote();
            } else if (v < 945) {
                leaderChange();
            } else if (v < 970) {
                checksAnswered();
            } else {
                ReleaseTestSupport.roundTrip(r.engine, tag());
                r = r.fork();
            }
            assertEquals(tag() + ": only a settled trade moves the money sequence", r.engine.getLastAppliedTradeId() - trades,
                    r.engine.getJournalSeq() - money);
        }
        drains++;
        tradesWhileHeld += r.engine.getLastAppliedTradeId() - tradesAtHold;
        if (tradesWhenTheCommandsEnded >= 0 && r.engine.getLastAppliedTradeId() > tradesWhenTheCommandsEnded) {
            holdsWithATradeAfterTheCommands++;
        }
        assertEquals(tag() + ": every trade the match engine made is booked", nextTrade - 1, r.engine.getLastAppliedTradeId());
        final long money = r.engine.getJournalSeq();
        while (!inbox.isEmpty() || !journal.isEmpty()) {
            meProcess();
            deliver(1);
            assertEquals(tag() + ": nothing missing stays so", 0, missing());
        }
        assertEquals(tag() + ": no trade comes after it", money, r.engine.getJournalSeq());
    }

    /** A quiet exchange, one large order, and its first trade: the rest of its trades is still in the bridge's hands. */
    void aTakerJustBegan() {
        for (int i = 0; i < 4; i++) {
            checksAnswered();
            settle();
        }
        final int side = rng.nextInt(2);
        core(() -> r.engine.orders().applyCreate(r.limit(1 + rng.nextInt(3), side, (side == 0 ? 110 : 90) * ONE, 20 * ONE), r.now));
        final long trades = r.engine.getLastAppliedTradeId();
        while (!inbox.isEmpty()) {
            meProcess();
        }
        while (!journal.isEmpty() && r.engine.getLastAppliedTradeId() == trades) {
            deliver(1);
        }
    }

    void lift(final String id) {
        core(() -> r.engine.applyExchangeHold(8_700, true, id, r.now));
        assertTrue(tag(), r.engine.hold().open());
        assertEquals(tag() + ": an operator opens it", GateState.SUSPENDED, r.engine.gate().state(OrderEntryGate.GLOBAL));
        lifts++;
        if (rng.nextBoolean()) {
            sweep();
        }
        adminOpen();
    }

    /** Creates that were over when the exchange was opened, and what the forwarder was given beside them. */
    long expiredWhileHeld;

    /**
     * Hold, lift and open while commands are still pending, without a sweep between: some of the creates are over by then.
     * None of them is given, and the traffic goes on; the end of the run checks that each order ended.
     */
    void liftedAndOpenedAtOnce(final String id) {
        for (int i = 0; i < 6; i++) {
            userCreate();
        }
        r.engine.setLogPosition(position += 64);
        core(() -> r.engine.applyExchangeHold(8_700, false, id, r.now));
        for (int i = rng.nextInt(12); i > 0; i--) {
            meProcess();
            deliver(rng.nextInt(2));
        }
        inbox.clear(); // the forwarder of the held exchange was stopped
        r.now += 1 + rng.nextInt(12_000);
        core(() -> r.engine.applyExchangeHold(8_700, true, id, r.now));
        assertTrue(tag(), r.engine.hold().open());
        lifts++;
        if (rng.nextBoolean()) {
            for (int i = 0; r.engine.startCheck().openChecks() != 0; i++) {
                assertTrue(tag(), i < 100);
                checksAnswered();
                deliver(rng.nextInt(3));
            }
            adminOpen();
        }
        core(() -> r.engine.orders().applyRequestPendingDispatch(0x5F, 0L, 4096));
        final Set<Long> given = new HashSet<>();
        for (final CoreEngineEvent.MeDispatchReply d : r.all(CoreEngineEvent.MeDispatchReply.class)) {
            given.add(d.dispatchSeq());
        }
        for (final CoreOrder o : live()) {
            if (o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind != CoreOrder.PK_CANCEL && o.expiresAtUs > 0
                    && o.expiresAtUs <= r.now && !o.has(CoreOrder.F_QUARANTINED) && !o.has(CoreOrder.F_ME_RELEASED)) {
                expiredWhileHeld++;
                org.junit.Assert.assertFalse(tag() + ": given although it is over, order " + o.orderId, given.contains(o.pendingDispatchSeq));
            }
        }
        resyncWanted = true;
        resync();
        adminOpen();
    }

    /** Seal it, then send everything again and go on for a while: nothing moves. */
    void seal(final String id) {
        r.engine.setLogPosition(position += 64);
        core(() -> r.engine.applyExchangeSeal(8_800, id, "successor-0001", r.engine.getJournalSeq(), 0, r.now));
        assertTrue(tag(), r.engine.hold().sealed());
        final byte[] image = ReleaseTestSupport.image(r.engine);
        for (final Runnable entry : delivered) {
            entry.run(); // again, and then entries with the next numbers
        }
        for (int i = 0; i < 50; i++) {
            final long o = 1 + rng.nextInt((int) Math.max(1, r.engine.getNextOrderId()));
            switch (rng.nextInt(6)) {
                case 0 -> refusedVerb();
                case 1 -> r.trade(r.engine.getLastAppliedTradeId() + 1, o, 5_000 + i, 1, o + 1, 6_000 + i, 2, 100 * ONE, ONE, true);
                case 2 -> r.terminal(o, 5_000 + i, 1, V3Rig.ME_CANCELLED, 0);
                case 3 -> r.ack(o, 0, 5_000 + i);
                case 4 -> r.releaseEntry(o, 0L, 0, ReleaseTestSupport.R_APPLIED);
                default -> r.tick(++quotes, 90 * ONE, 91 * ONE, V3Rig.EPOCH);
            }
            r.engine.sweep(r.now);
            org.junit.Assert.assertArrayEquals(tag() + ": sealed, entry " + i, image, ReleaseTestSupport.image(r.engine));
        }
        final long[] money = balances(r);
        r.now += 86_400_000_000L;
        r.engine.sweep(r.now);
        assertTrue(tag() + ": a day later", java.util.Arrays.equals(money, balances(r)));
        ReleaseTestSupport.roundTrip(r.engine, tag());
    }

    // ---------------------------------------------------------------- an exchange that only cancels

    /** Creates and amends the match engine was told to forget: order -> commandIdLow. */
    private final Map<Long, Long> forgotten = new HashMap<>();
    long forgets;
    long keptBack;
    long keptBackAfterTheOpening;
    long endedByTheConfirmation;

    /**
     * A new term, the marker, then what happens until an operator opens. With {@code quiet} no forwarder is there before the
     * marker, as after a restore: the match engine makes no trade at all. Otherwise it still has commands in its hands, which
     * race the releases.
     */
    void onlyCancels(final int steps, final boolean quiet) {
        for (int i = 0; i < 6; i++) {
            userCreate();
            userAmend();
            if (rng.nextInt(3) == 0) {
                userCancel();
            }
        }
        r.now += 1 + rng.nextInt(1_000);
        moneyAtTerm.put(terms + 1, r.engine.getJournalSeq());
        core(() -> assertTrue(r.engine.onLeadershipTerm(++terms, position += 64, r.now,
                com.openexchange.core.application.engine.config.TestBuilds.appVersion(0))));
        if (quiet) {
            inbox.clear();
            sweep();
        }
        core(() -> r.adminGate(OrderEntryGate.GLOBAL, GateState.SUSPENDED, GateReason.CANCELS_ONLY));
        assertTrue(tag(), r.globalHas(GateReason.CANCELS_ONLY));
        resyncWanted = true;
        resync();
        final long trades = nextTrade;
        for (int i = 0; i < steps; i++) {
            final int live = r.engine.orders().orders().size();
            final int v = rng.nextInt(100);
            if (v < 20) {
                userCancel();
            } else if (v < 28) {
                sweep();
            } else if (v < 55) {
                meProcess();
            } else if (v < 78) {
                deliver(1);
                endedByTheConfirmation += live - r.engine.orders().orders().size();
            } else if (v < 86) {
                resyncWanted = true;
                resync();
            } else if (v < 90) {
                quote();
            } else if (v < 92) {
                leaderChange();
            } else if (v < 95) {
                checksAnswered();
            } else if (v < 97) {
                userCreate();
            } else {
                ReleaseTestSupport.roundTrip(r.engine, tag());
                r = r.fork();
            }
            for (final CoreEngineEvent.MeDispatch d : r.all(CoreEngineEvent.MeDispatch.class)) {
                assertTrue(tag() + ": " + d.render(), d.kind() == DispatchKind.CANCEL || d.kind() == DispatchKind.RELEASE_ID);
            }
            if (quiet) {
                assertEquals(tag() + ": no trade before the opening", trades, nextTrade);
            }
        }
        for (int i = 0; r.globalHas(GateReason.CANCELS_ONLY); i++) {
            assertTrue(tag() + ": it opens", i < 100);
            checksAnswered();
            deliver(rng.nextInt(5));
            adminOpen();
        }
        resyncWanted = true;
        resync();
    }

    // ---------------------------------------------------------------- a core that lost its tail

    enum Loss { PROVED, NOTHING_MISSED }

    /**
     * Runs {@code steps}, then goes on for a few steps whose log is lost: an image from before them opens a start check and
     * reads the whole journal of the ME, while users cancel, orders expire, ticks come and the member restores. Either an
     * entry proves that the core is older, or it missed nothing: no trade was skipped, every leg that rests at the ME is
     * the live leg of its order, and no order stays held.
     */
    Loss loseATail(final int steps) {
        run(steps);
        for (int i = 0; i < 6; i++) {
            settle();
        }
        if (rng.nextBoolean()) {
            quote();
        }
        while (!inbox.isEmpty()) {
            meProcess();
        }
        deliver(rng.nextInt(20));
        final V3Rig image = r.fork();
        lost = new ArrayList<>();
        for (int i = 1 + rng.nextInt(6); i > 0; i--) {
            lostStep();
            for (int k = rng.nextInt(12); k > 0 && !inbox.isEmpty(); k--) {
                meProcess();
            }
        }
        final List<Runnable> entries = lost;
        lost = null;
        entries.addAll(journal);
        final long head = r.jseq;
        image.now = r.now + 1_000 + rng.nextInt(20_000);
        r = image;
        older = true;
        assertTrue(r.engine.onLeadershipTerm(terms + 1, position += 64, r.now,
                com.openexchange.core.application.engine.config.TestBuilds.appVersion(0)));
        final var check = r.engine.startCheck();
        assertEquals(tag() + ": the only check", 1, check.openChecks());
        r.engine.startCheckEntry(0, check.checkTerm(0), check.checkTimeUs(0), head);
        r.engine.applyStartCheckReport(true, 1, r.now);
        for (final Runnable entry : entries) {
            if (r.engine.startCheck().openChecks() != 0) {
                whileTheOlderCoreWaits();
            }
            entry.run();
            if (r.engine.startCheck().behind()) {
                return Loss.PROVED;
            }
            final var latch = r.feed().latchReason();
            if (latch == com.openexchange.core.domain.FeedHaltReason.SETTLE_REFUSED) {
                // an order whose link to the ME broke before (its command came back RELEASED): the trade alone proves
                // nothing, so the operator skips it, and the outcome behind it has to prove it
                skipped++;
                r.clear(latch, r.feed().latchSkipSeq());
            } else {
                assertEquals(tag() + ": the feed", com.openexchange.core.domain.FeedHaltReason.NONE, latch);
            }
            r.operatorPasses();
        }
        r.operatorPasses(); // without an entry in between
        assertEquals(tag() + ": the check ended well although a trade was skipped", 0L, skipped);
        assertEquals(tag() + ": the head is reached", head, r.cursor());
        assertEquals(tag() + ": the check ended", 0, r.engine.startCheck().openChecks());
        for (final Map.Entry<Long, long[]> e : rest.entrySet()) {
            final CoreOrder o = r.engine.orders().orders().get(e.getKey());
            assertTrue(tag() + ": the resting order " + e.getKey() + " is known", o != null);
            assertEquals(tag() + ": the resting leg of order " + e.getKey(), e.getValue()[0], o.currentLegId);
        }
        r.engine.sweep(r.now);
        assertTrue(tag() + ": no order stays held", held().isEmpty());
        return Loss.NOTHING_MISSED;
    }

    /** Close the check and let the ME and the core work off what they have, so that the lost part is about new commands. */
    private void settle() {
        matchAnswers();
        while (!inbox.isEmpty()) {
            meProcess();
        }
        deliver(Integer.MAX_VALUE);
        operatorPasses();
        resyncWanted = true;
        resync();
        adminOpen();
    }

    private void lostStep() {
        switch (rng.nextInt(7)) {
            case 0 -> userAmend();
            case 1 -> userCancel();
            case 2 -> meTrade();
            case 3 -> sweep();
            case 4 -> deliver(5);
            default -> quote();
        }
    }

    private void whileTheOlderCoreWaits() {
        for (int k = rng.nextInt(4); k > 0; k--) {
            userCancel();
        }
        if (rng.nextInt(10) == 0) {
            r.now += rng.nextInt(5_000);
            r.engine.sweep(r.now);
        }
        if (rng.nextInt(10) == 0) {
            final long bid = (95 + rng.nextInt(10)) * ONE;
            r.tick(++quotes, bid, bid + ONE, V3Rig.EPOCH);
        }
        if (rng.nextInt(12) == 0) {
            r = r.fork();
        }
    }

    // ---------------------------------------------------------------- the end

    /**
     * End every order and run the ME until quiescent: user cancels, a counter order to trade out an order whose cancel the
     * core will not mint again (F_CANCEL_PENDING kept after INVALID/RELEASED), resyncs for CAPACITY'd commands.
     * Then: the backlog holds only PARKED entries and the reference ME ledger holds no entry of a
     * dead order that is not PARKED, orders that died with F_ME_RELEASED set included (review Q1, option (d)).
     */
    void drainAndCheckLedger() {
        for (int round = 0; round < 400; round++) {
            adminOpen();
            if (moneyAtTerm.isEmpty()) {
                matchAnswers();
                operatorPasses();
            } else {
                checksAnswered();
            }
            if (story) {
                quote(); // what a check held ends at the first tick after it
            }
            if (story && round % 50 == 49) {
                r.now += 86_400_000_000L; // a day: the requests of the counter orders are forgotten, so new ones are admitted
                core(() -> r.engine.sweep(r.now));
            }
            for (final CoreOrder o : live()) {
                if (!o.has(CoreOrder.F_CANCEL_PENDING)) {
                    final long user = o.userId, id = o.orderId;
                    core(() -> ReleaseTestSupport.cancel(r, user, id));
                } else if (!o.has(CoreOrder.F_DISPATCH_PENDING) && rest.containsKey(o.orderId) && rng.nextInt(4) == 0) {
                    counterTrade(o.orderId);
                }
            }
            for (int i = 0; i < 200 && (!inbox.isEmpty() || !journal.isEmpty()); i++) {
                meProcess();
                meTrade();
                deliver(3);
            }
            resyncWanted = true;
            resync();
            if (live().isEmpty() && inbox.isEmpty() && journal.isEmpty() && r.engine.orders().pendingCommands() == 0
                    && r.engine.orders().backlogRelease() + r.engine.orders().backlogOrphan() == 0) {
                break;
            }
        }
        final StringBuilder left = new StringBuilder();
        for (final CoreOrder o : live()) {
            left.append("\n  order ").append(o.orderId).append(" u=").append(o.userId).append(" status=").append(o.status)
                    .append(" flags=0x").append(Integer.toHexString(o.stateFlags)).append(" pendingKind=").append(o.pendingKind)
                    .append(" seq=").append(o.pendingDispatchSeq).append(" attempt=").append(o.attempt).append(" leg=")
                    .append(o.currentLegId).append(" rest=").append(java.util.Arrays.toString(rest.get(o.orderId)))
                    .append(" type=").append(o.orderType).append(" tif=").append(o.timeInForce);
        }
        assertTrue(tag() + ": every order ended; left: " + left + "\n gate global=0x"
                + Integer.toHexString(r.engine.gate().reasons(OrderEntryGate.GLOBAL)) + " market=0x"
                + Integer.toHexString(r.engine.gate().reasons(V3Rig.MKT)) + " latch=" + r.feed().latchReason(), live().isEmpty());
        assertEquals(tag() + ": no pending command", 0L, r.engine.orders().pendingCommands());
        assertEquals(tag() + ": the backlog drained (PARKED excepted)", r.engine.orders().backlogParked(),
                r.engine.orders().backlog().size());
        for (final Map.Entry<Long, TreeSet<Long>> e : inflight.entrySet()) {
            final ReleaseBacklog.Entry b = r.engine.orders().backlog().get(e.getKey());
            // review Q1 option (d): no exclusion for orders that died flagged (the fault fuzz must show no leak)
            if (e.getValue().isEmpty() || (b != null && b.stage == ReleaseBacklog.STAGE_PARKED)) {
                continue;
            }
            fail(tag() + ": the ME ledger still holds " + e.getValue() + " of dead order " + e.getKey());
        }
    }

    /** Orders that died with F_ME_RELEASED set and still own ME ledger entries (open question Q1 of the README). */
    long flaggedLeaks() {
        long n = 0;
        for (final long h : diedFlagged) {
            final TreeSet<Long> s = inflight.get(h);
            if (s != null && !s.isEmpty()) {
                n++;
            }
        }
        return n;
    }

    /** A user-3 order at the same price on the other side, rested at the ME and traded against {@code h}'s leg. */
    private void counterTrade(final long h) {
        final long[] leg = rest.get(h);
        final long user = leg[4] == 3 ? 1 : 3;
        final CreateOrderCommand c = r.limit(user, leg[3] == 0 ? 1 : 0, leg[2], leg[1]);
        core(() -> r.engine.orders().applyCreate(c, r.now));
    }
}
