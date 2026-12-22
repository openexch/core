// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.EPOCH;
import static com.openexchange.core.application.engine.feed.V3Rig.MKT;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Reopenings the core does by itself, with icebergs waiting for their next slice: the capacity gate closes again on the
 * refills of a reopening, and a feed GAP is filled. Each used-up slice is replaced exactly once and in ascending orderId,
 * the stops wait on. Every step also runs on an engine restored from the snapshot before it: same events, same image.
 */
public class ReopeningInterruptedTest {

    private static final int BUY = 0;
    private static final int SELL = 1;
    private static final long PX = 100 * ONE;

    private final V3Rig r;
    /** The three icebergs of user 1 (BUY 4 at 100, one shown), ascending. */
    private final long[] ice = new long[3];
    private final long sell;
    private final long stop;
    private final List<String> slices = new ArrayList<>();
    private long tick;

    /** Capacity 10 closes GLOBAL at 8 (ledger and pending commands together) and reopens it at 6. */
    public ReopeningInterruptedTest() {
        r = V3Rig.openWithCapacity(10);
        r.deposit(1, USD, 10_000 * ONE);
        r.deposit(2, BTC, 100 * ONE);
        tick(100, 0);
        for (int i = 0; i < ice.length; i++) {
            ice[i] = r.create(r.iceberg(1, BUY, PX, 4 * ONE, ONE));
            r.ack(ice[i], 0, leg(ice[i], 0));
        }
        sell = r.create(r.limit(2, SELL, PX, 20 * ONE));
        r.ack(sell, 0, leg(sell, 0));
        final CreateOrderCommand s = r.limit(2, SELL, 0L, ONE);
        s.orderType = OrderEngine.TYPE_STOP_LOSS;
        s.stopPrice = 95 * ONE;
        stop = r.create(s);
        assertTrue(r.engine.orders().working(MKT));
    }

    private static long leg(final long orderId, final int attempt) {
        return 1_000 + 10 * orderId + attempt;
    }

    /** {@code act} on the engine and on one restored from the snapshot before it; then the money and order invariants. */
    private void step(final String what, final Consumer<V3Rig> act) {
        final V3Rig twin = r.fork();
        twin.mark();
        r.mark();
        act.accept(r);
        act.accept(twin);
        assertEquals(what + ": the restored engine says the same", r.renders(), twin.renders());
        assertArrayEquals(what + ": and holds the same", ReleaseTestSupport.image(r.engine), ReleaseTestSupport.image(twin.engine));
        ReleaseTestSupport.checkInvariants(r, what);
        ReleaseTestSupport.roundTrip(r.engine, what);
        for (final CoreEngineEvent.MeDispatch d : ReleaseTestSupport.dispatches(r, DispatchKind.CREATE)) {
            slices.add(d.omsOrderId() + "/" + (d.commandIdLow() >> 2));
        }
    }

    private List<Long> sent() {
        return ReleaseTestSupport.dispatches(r, DispatchKind.CREATE).stream().map(CoreEngineEvent.MeDispatch::omsOrderId).toList();
    }

    private void tick(final long bid, final long tradeId) {
        tick++;
        tick(r, tick, bid, tradeId);
    }

    private static void tick(final V3Rig on, final long version, final long bid, final long tradeId) {
        on.engine.orders().applyMarketTick(MKT, version, bid * ONE, (bid + 1) * ONE, tradeId == 0 ? 0L : bid * ONE, tradeId, EPOCH, on.now);
    }

    private void tickStep(final String what, final long bid, final long tradeId) {
        final long v = ++tick;
        step(what, on -> tick(on, v, bid, tradeId));
    }

    /** The resting SELL takes the whole slice of iceberg {@code id}. */
    private void useUp(final V3Rig on, final long id, final int attempt) {
        assertTrue(on.trade(on.engine.getLastAppliedTradeId() + 1, sell, leg(sell, 0), 2, id, leg(id, attempt), 1, PX, ONE, false));
    }

    private void useUpStep(final long id, final int attempt) {
        step("slice " + id + "/" + attempt + " used up", on -> useUp(on, id, attempt));
    }

    private void ackStep(final long id, final int attempt, final long ledgerSize) {
        step("slice " + id + "/" + attempt + " rests", on -> {
            final MeOutcomeView v = on.outcomeView(id, attempt, V3Rig.KIND_CREATE, OutcomeFeed.APPLIED, leg(id, attempt), 0);
            v.ledgerSize = ledgerSize;
            assertTrue(on.apply(v));
        });
    }

    private void reportStep(final String what, final long ledgerSize) {
        step(what, on -> {
            final MeReleaseView v = on.releaseView();
            v.ledgerSize = ledgerSize;
            assertTrue(on.apply(v));
        });
    }

    /** The GLOBAL gate states announced since the mark. */
    private List<GateState> announced() {
        final List<GateState> out = new ArrayList<>();
        for (final CoreEngineEvent.AdmissionState a : r.all(CoreEngineEvent.AdmissionState.class)) {
            if (a.marketId() == ReleaseTestSupport.global()) {
                out.add(a.gateState());
            }
        }
        return out;
    }

    /** The core's part of the used capacity: commands the ME has not answered. */
    private long pending() {
        return r.engine.orders().pendingCommands();
    }

    private void assertStopsWait(final String what, final long lastTrade) {
        assertTrue(what, r.engine.orders().market(MKT).stopsWait);
        assertEquals(what, lastTrade, r.engine.orders().market(MKT).stopsWaitTradeId);
        assertEquals(what + ": the stop is still armed", 7, r.order(stop).status);
    }

    @Test
    public void theCapacityGateClosesAgainOnTheRefillsOfAReopening() {
        final OrderEngine oe = r.engine.orders();
        step("breaker tripped", on -> on.engine.orders().applyCircuitBreaker(1, MKT, true, on.now));
        useUpStep(ice[2], 0);
        useUpStep(ice[0], 0);
        useUpStep(ice[1], 0);
        assertEquals(3, oe.waitingIcebergCount());
        reportStep("the ME ledger grows", 6 - pending());
        assertFalse(r.globalHas(GateReason.ME_CAPACITY));

        // the operator's reopening: its refills fill the capacity
        step("breaker reset", on -> on.engine.orders().applyCircuitBreaker(2, MKT, false, on.now));
        assertEquals("all three in the reopening's own apply", List.of(ice[0], ice[1], ice[2]), sent());
        assertEquals("and the gate closes on them", List.of(GateState.SUSPENDED), announced());
        assertTrue(r.globalHas(GateReason.ME_CAPACITY));
        assertFalse(oe.working(MKT));
        assertEquals(0, oe.waitingIcebergCount());
        assertEquals(1L, oe.reopenedCount());
        assertStopsWait("closed again", 3L);

        // the ME answers them, but its ledger stays full; the slices are used up again in the closed market
        for (final int i : new int[] {1, 2, 0}) {
            ackStep(ice[i], 1, 8);
            useUpStep(ice[i], 1);
            assertEquals(List.of(), sent());
        }
        assertEquals(3, oe.waitingIcebergCount());
        tickStep("a trade below the stop, inside", 90, 6);
        assertEquals(List.of(), sent());

        // the core reopens by itself, and closes itself again in the same apply
        reportStep("the ME ledger shrinks", 6 - pending());
        assertEquals(List.of(ice[0], ice[1], ice[2]), sent());
        assertEquals("open, then closed on the refills", List.of(GateState.OPEN, GateState.SUSPENDED), announced());
        assertTrue(r.globalHas(GateReason.ME_CAPACITY));
        assertEquals(0, oe.waitingIcebergCount());
        assertEquals("GLOBAL reopens every market", 1L + OrderEngine.MARKETS, oe.reopenedCount());
        assertStopsWait("closed again", 6L);

        for (final long id : ice) {
            ackStep(id, 2, 0);
            assertEquals("nothing waits, nothing is sent twice", List.of(), sent());
        }
        assertFalse(r.globalHas(GateReason.ME_CAPACITY));
        assertTrue(oe.working(MKT));
        assertEquals(1L + 2L * OrderEngine.MARKETS, oe.reopenedCount());
        assertStopsWait("open for good", 6L);
        assertEndsWithTheStop(6);
    }

    @Test
    public void aGapThatHealsByItselfRefillsWhatItsEntriesUsedUp() {
        final OrderEngine oe = r.engine.orders();
        final long c = r.cursor();
        // two lanes report a hole: c+1..c+2 and c+1..c+4
        step("first lane halts", on -> on.halt(FeedHaltReason.GAP, 0, c + 1, c + 3, 0x1));
        step("second lane halts", on -> on.engine.applyFeedHalt(78L, 6_601L, FeedHaltReason.GAP, 0, c + 1, c + 5, 0x2, on.now));
        assertTrue(r.globalHas(GateReason.BRIDGE_HALT));
        assertFalse(oe.working(MKT));
        useUpStep(ice[2], 0);
        assertEquals(List.of(), sent());
        useUpStep(ice[0], 0);
        assertEquals("the first hole is filled, the second still holds the gate", List.of(), sent());
        assertTrue(r.globalHas(GateReason.BRIDGE_HALT));
        assertEquals(2, oe.waitingIcebergCount());
        tickStep("a trade below the stop, inside", 90, 2);
        assertEquals(List.of(), sent());
        reportStep("an entry without an order", 0);
        assertEquals(0L, oe.reopenedCount());

        // the entry that fills the hole uses up the last slice itself: settled first, then reopened, then refilled
        useUpStep(ice[1], 0);
        assertEquals(c + 4, r.cursor());
        assertEquals(1L, r.count(CoreEngineEvent.Settled.class));
        assertEquals(List.of(ice[0], ice[1], ice[2]), sent());
        assertEquals(List.of(GateState.OPEN), announced());
        r.assertNotLatched("healed");
        assertEquals("GLOBAL reopens every market", OrderEngine.MARKETS, oe.reopenedCount());
        assertEquals(0, oe.waitingIcebergCount());
        assertStopsWait("healed", 3L);

        // the slower lane delivers the last entry again
        final long g = r.egress;
        final long js = r.jseq;
        step("the entry again", on -> on.tradeAt(js, EPOCH, g, 3, sell, leg(sell, 0), 2, ice[1], leg(ice[1], 0), 1, PX, ONE, false));
        assertEquals(List.of(), sent());
        assertEquals("no second reopening", OrderEngine.MARKETS, oe.reopenedCount());
        r.assertNotLatched("a duplicate is no fault");
        for (final long id : ice) {
            ackStep(id, 1, 0);
            assertEquals(List.of(), sent());
        }
        assertStopsWait("open for good", 3L);
        assertEndsWithTheStop(3);
    }

    /** The stop goes with the first trade after {@code lastTrade}, and no slice was sent twice. */
    private void assertEndsWithTheStop(final long lastTrade) {
        tickStep("a quote alone", 89, 0);
        assertEquals(List.of(), sent());
        tickStep("the last trade of the halt again", 89, lastTrade);
        assertEquals(List.of(), sent());
        tickStep("the first trade", 89, lastTrade + 1);
        assertEquals(List.of(stop), sent());
        assertFalse(r.engine.orders().market(MKT).stopsWait);
        assertEquals("each slice once: " + slices, slices.size(), slices.stream().distinct().count());
        final long filled = r.engine.getLastAppliedTradeId();
        assertEquals("what the icebergs still hold", (12 - filled) * PX, r.locked(1, USD));
        assertEquals("nothing was created or lost", 10_000 * ONE - filled * PX, r.total(1, USD));
        assertEquals(filled * ONE, r.total(1, BTC));
    }
}
