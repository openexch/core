// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A MARKET, IOC or FOK order carries the time after which the match engine must not execute it, 10 s after the core took
 * it; nothing else does. What the match engine answers after it releases the whole hold, and the answers show how far
 * the clocks of the two clusters are apart.
 */
public class ImmediateOrderTimeLimitTest {

    private static final long SECOND = 1_000_000L;
    private static final long LIMIT = 10 * SECOND;
    private static final long PX = 100 * ONE;
    private static final int TOO_LATE = 19;
    private static final int BUY = 0;
    private static final int SELL = 1;

    private long tickVersion;

    private V3Rig quoted() {
        final V3Rig r = V3Rig.open();
        r.engine.orders().matchClock().liveWhen(() -> true);
        r.deposit(1, USD, 100_000 * ONE);
        r.deposit(1, BTC, 1_000 * ONE);
        tick(r, PX - ONE, PX);
        return r;
    }

    private void tick(final V3Rig r, final long bid, final long ask) {
        r.tick(++tickVersion, bid, ask, V3Rig.EPOCH);
    }

    private static CreateOrderCommand of(final V3Rig r, final int side, final int type, final int tif) {
        final CreateOrderCommand c = r.limit(1, side, PX, ONE);
        c.orderType = type;
        c.timeInForce = tif;
        switch (type) {
            case OrderEngine.TYPE_MARKET: c.price = 0; c.budget = side == BUY ? 200 * ONE : 0; break;
            case OrderEngine.TYPE_STOP_LOSS: c.price = 0; c.stopPrice = 90 * ONE; break;
            case OrderEngine.TYPE_STOP_LIMIT: c.price = 89 * ONE; c.stopPrice = 90 * ONE; break;
            case OrderEngine.TYPE_TRAILING_STOP: c.price = 0; c.trailingDelta = ONE; break;
            case OrderEngine.TYPE_ICEBERG: c.displayQty = ONE / 2; break;
            default: break;
        }
        if (tif == OrderEngine.TIF_GTD) {
            c.expiresAtUs = r.now + 3_600 * SECOND;
        }
        return c;
    }

    private static CreateOrderCommand ioc(final V3Rig r) {
        return of(r, SELL, OrderEngine.TYPE_LIMIT, OrderEngine.TIF_IOC);
    }

    private static CoreEngineEvent.MeDispatch only(final V3Rig r) {
        final List<CoreEngineEvent.MeDispatch> all = r.all(CoreEngineEvent.MeDispatch.class);
        assertEquals("one command: " + r.events(), 1, all.size());
        return all.get(0);
    }

    private static CoreEngineEvent.MeDispatch sent(final V3Rig r, final CreateOrderCommand c) {
        r.mark();
        r.create(c);
        final CoreEngineEvent.MeDispatch d = only(r);
        assertEquals(DispatchKind.CREATE, d.kind());
        return d;
    }

    // ---------------------------------------------------------------- the value

    @Test
    public void anOrderThatTradesNowOrNotAtAllCarriesTheLimit() {
        final V3Rig r = quoted();
        final int[][] immediate = {
            {OrderEngine.TYPE_MARKET, OrderEngine.TIF_GTC}, {OrderEngine.TYPE_MARKET, OrderEngine.TIF_IOC},
            {OrderEngine.TYPE_LIMIT, OrderEngine.TIF_IOC}, {OrderEngine.TYPE_LIMIT, OrderEngine.TIF_FOK}};
        for (final int[] t : immediate) {
            for (final int side : new int[] {BUY, SELL}) {
                r.now += 1_234_567;
                assertEquals("type " + t[0] + " tif " + t[1] + " side " + side, r.now + LIMIT,
                        sent(r, of(r, side, t[0], t[1])).executeBeforeUs());
            }
        }
    }

    @Test
    public void everyOtherOrderHasNoLimit() {
        final V3Rig r = quoted();
        final int[][] resting = {
            {OrderEngine.TYPE_LIMIT, OrderEngine.TIF_GTC}, {OrderEngine.TYPE_LIMIT, OrderEngine.TIF_GTD},
            {OrderEngine.TYPE_LIMIT_MAKER, OrderEngine.TIF_GTC}, {OrderEngine.TYPE_ICEBERG, OrderEngine.TIF_GTC}};
        for (final int[] t : resting) {
            r.now += SECOND;
            assertEquals("type " + t[0] + " tif " + t[1], 0L, sent(r, of(r, SELL, t[0], t[1])).executeBeforeUs());
        }
    }

    /** By its own type: what a fired stop sends is a MARKET order or an IOC, and must run however late it is. */
    @Test
    public void aFiredStopHasNoLimit() {
        final int[][] stops = {
            {OrderEngine.TYPE_STOP_LOSS, OrderEngine.TIF_GTC, OrderEngine.TYPE_MARKET},
            {OrderEngine.TYPE_TRAILING_STOP, OrderEngine.TIF_GTC, OrderEngine.TYPE_MARKET},
            {OrderEngine.TYPE_STOP_LIMIT, OrderEngine.TIF_GTC, OrderEngine.TYPE_LIMIT},
            {OrderEngine.TYPE_STOP_LOSS, OrderEngine.TIF_GTD, OrderEngine.TYPE_MARKET}};
        for (final int[] t : stops) {
            final V3Rig r = quoted();
            r.create(of(r, SELL, t[0], t[1]));
            r.now += 60 * SECOND;
            r.mark();
            tick(r, 90 * ONE, 91 * ONE);
            final CoreEngineEvent.MeDispatch d = only(r);
            assertEquals("fixture: the stop fired as this type", t[2], d.orderType());
            assertEquals("type " + t[0] + " tif " + t[1], 0L, d.executeBeforeUs());
        }
    }

    /** No stop-limit is admitted with IOC or FOK today; the rule does not lean on that. */
    @Test
    public void aStopLimitWithAnImmediateTimeInForceHasNoLimit() {
        for (final int tif : new int[] {OrderEngine.TIF_IOC, OrderEngine.TIF_FOK}) {
            final V3Rig r = quoted();
            final long h = r.create(of(r, SELL, OrderEngine.TYPE_STOP_LIMIT, OrderEngine.TIF_GTC));
            r.order(h).timeInForce = (byte) tif;
            r.mark();
            tick(r, 90 * ONE, 91 * ONE);
            assertEquals("fixture: the time in force is sent", tif, only(r).timeInForce());
            assertEquals(0L, only(r).executeBeforeUs());
        }
    }

    @Test
    public void amendCancelAndReleaseHaveNoLimit() {
        final V3Rig r = quoted();
        final long h = r.create(r.limit(1, SELL, 110 * ONE, 2 * ONE));
        assertTrue(r.ack(h, 0, 11));
        r.mark();
        r.amend(1, h, 0, 3 * ONE);
        assertEquals(DispatchKind.AMEND, only(r).kind());
        assertEquals(0L, only(r).executeBeforeUs());
        final long g = r.create(r.limit(1, SELL, 111 * ONE, ONE));
        assertTrue(r.ack(g, 0, 12));
        r.mark();
        ReleaseTestSupport.cancel(r, 1, g);
        assertEquals(DispatchKind.CANCEL, only(r).kind());
        assertEquals(0L, only(r).executeBeforeUs());
        r.mark();
        assertTrue(r.terminal(g, 12, 1, V3Rig.ME_CANCELLED, 0));
        assertEquals(DispatchKind.RELEASE_ID, only(r).kind());
        assertEquals(0L, only(r).executeBeforeUs());
        // the cancel of an immediate order whose create is not answered yet
        final long i = r.create(ioc(r));
        assertTrue(r.ack(i, 0, 13));
        r.mark();
        ReleaseTestSupport.cancel(r, 1, i);
        for (final CoreEngineEvent.MeDispatch d : r.all(CoreEngineEvent.MeDispatch.class)) {
            assertEquals(d.toString(), 0L, d.executeBeforeUs());
        }
    }

    // ---------------------------------------------------------------- the repeat

    private static List<Object> fields(final CoreEngineEvent.MeDispatch d) {
        return Arrays.asList(d.dispatchSeq(), d.commandIdHigh(), d.commandIdLow(), d.kind(), d.userId(), d.omsOrderId(),
                d.oldOrderId(), d.marketId(), d.orderType(), d.side(), d.price(), d.quantity(), d.budget(), d.timeInForce(),
                d.releaseScope(), d.expectedOldRemaining(), d.executeBeforeUs());
    }

    private static List<Object> fields(final CoreEngineEvent.MeDispatchReply d) {
        return Arrays.asList(d.dispatchSeq(), d.commandIdHigh(), d.commandIdLow(), d.kind(), d.userId(), d.omsOrderId(),
                d.oldOrderId(), d.marketId(), d.orderType(), d.side(), d.price(), d.quantity(), d.budget(), d.timeInForce(),
                d.releaseScope(), d.expectedOldRemaining(), d.executeBeforeUs());
    }

    private static List<Object> repeated(final V3Rig r) {
        r.mark();
        r.engine.orders().applyRequestPendingDispatch(1L, 0L, 16);
        final List<CoreEngineEvent.MeDispatchReply> all = r.all(CoreEngineEvent.MeDispatchReply.class);
        assertEquals(1, all.size());
        return fields(all.get(0));
    }

    /** The limit is counted from the create: neither time, nor a wait for capacity, nor a restore moves it. */
    @Test
    public void aRepeatIsTheFrameThatWasSent() {
        final V3Rig r = quoted();
        final CoreEngineEvent.MeDispatch first = sent(r, ioc(r));
        r.now += 3 * SECOND;
        r.engine.observeLogTime(r.now);
        assertEquals(fields(first), repeated(r));
        final MeOutcomeView v = r.outcomeView(first.omsOrderId(), 0, V3Rig.KIND_CREATE, 3, 0, 0);
        assertTrue(r.apply(v));
        assertTrue("fixture: it waits for capacity", r.order(first.omsOrderId()).has(CoreOrder.F_ME_CAPACITY_WAIT));
        r.now += 60 * SECOND;
        r.engine.observeLogTime(r.now);
        assertEquals(fields(first), repeated(r));
        assertEquals(fields(first), repeated(r.fork()));
        ReleaseTestSupport.cancel(r, 1, first.omsOrderId()); // it waits for the answer to the create
        assertTrue("fixture: the record moved on", r.order(first.omsOrderId()).updatedAtUs > r.order(first.omsOrderId()).createdAtUs);
        assertEquals(fields(first), repeated(r));
    }

    // ---------------------------------------------------------------- the answer

    /** The match engine answers with an outcome and a terminal; the first of the two ends the order. */
    private static void refused(final V3Rig r, final long orderId, final long leg, final long meTime, final boolean terminalFirst) {
        r.engine.observeLogTime(r.now);
        if (terminalFirst) {
            assertTrue(r.engine.onMeTerminal(++r.egress, r.nextJseq(), leg, 1, V3Rig.MKT, V3Rig.ME_REJECTED, TOO_LATE, meTime,
                    orderId, V3Rig.EPOCH, r.now));
            return;
        }
        final MeOutcomeView v = r.outcomeView(orderId, 0, V3Rig.KIND_CREATE, 1, leg, TOO_LATE);
        v.meTimestamp = meTime;
        assertTrue(r.apply(v));
    }

    @Test
    public void aLateOrderEndsRejectedAndItsMoneyIsFreeToTheUnit() {
        for (final boolean terminalFirst : new boolean[] {false, true}) {
            final int[][] types = {{OrderEngine.TYPE_MARKET, 0}, {OrderEngine.TYPE_LIMIT, OrderEngine.TIF_IOC},
                {OrderEngine.TYPE_LIMIT, OrderEngine.TIF_FOK}};
            for (final int[] t : types) {
                for (final int side : new int[] {BUY, SELL}) {
                    final String what = "type " + t[0] + " tif " + t[1] + " side " + side + " terminal first " + terminalFirst;
                    final V3Rig r = quoted();
                    final int asset = side == BUY ? USD : BTC;
                    final long before = r.engine.account(1).available(asset);
                    final long h = r.create(of(r, side, t[0], t[1]));
                    assertTrue(what, r.locked(1, asset) > 0);
                    r.now += 12 * SECOND;
                    r.mark();
                    refused(r, h, 11, r.now, terminalFirst);
                    CoreEngineEvent.OrderEvent end = null;
                    for (final CoreEngineEvent.OrderEvent e : r.all(CoreEngineEvent.OrderEvent.class)) {
                        if (e.kind() == EventKind.REJECTED) {
                            assertNull(what + ": it ends once", end);
                            end = e;
                        }
                    }
                    assertEquals(what, CoreRejectReason.ME_REJECTED, end.reason());
                    assertEquals(what, TOO_LATE, end.meReason());
                    assertEquals(what, 0L, r.locked(1, asset));
                    assertEquals(what, before, r.engine.account(1).available(asset));
                    r.engine.verifyRestoredInvariants();
                    assertEquals(what + ": it was late, no clock is wrong", 0L, r.engine.orders().matchClock().wronglyLate());
                }
            }
        }
    }

    /** What the order reserved of the customer's position is free too, in the running state and not only after a rebuild. */
    @Test
    public void aLateOrderFreesThePositionItReserved() {
        for (final boolean terminalFirst : new boolean[] {false, true}) {
            for (final int side : new int[] {BUY, SELL}) {
                final V3Rig r = quoted();
                r.engine.orders().market(V3Rig.MKT).maxPositionPerMarket = ONE;
                final CreateOrderCommand order = of(r, side, OrderEngine.TYPE_LIMIT, OrderEngine.TIF_IOC);
                final long h = r.create(order);
                assertTrue("fixture: it is taken", r.order(h) != null);
                r.mark();
                r.engine.orders().applyCreate(of(r, side, OrderEngine.TYPE_LIMIT, OrderEngine.TIF_IOC), r.now);
                assertEquals("fixture: the cap is used up", CoreRejectReason.POSITION_LIMIT, r.all(CoreEngineEvent.OrderReject.class).get(0).reason());
                r.now += 12 * SECOND;
                refused(r, h, 11, r.now, terminalFirst);
                assertNull("it is over", r.order(h));
                r.mark();
                final long next = r.create(of(r, side, OrderEngine.TYPE_LIMIT, OrderEngine.TIF_IOC));
                assertTrue("side " + side + " terminal first " + terminalFirst + ": " + r.events(), r.order(next) != null);
            }
        }
    }

    // ---------------------------------------------------------------- without a limit

    private static long withoutLimit(final V3Rig r) {
        return r.engine.orders().immediateWithoutLimitCount();
    }

    /** What a fired stop sends as MARKET, IOC or FOK, once per command; the match engine counts the same. */
    @Test
    public void onlyAFiredStopThatTradesAtOnceIsCountedAsWithoutLimit() {
        final int[][] stops = {{OrderEngine.TYPE_STOP_LOSS, OrderEngine.TIF_GTC, 1},
            {OrderEngine.TYPE_TRAILING_STOP, OrderEngine.TIF_GTC, 1}, {OrderEngine.TYPE_STOP_LIMIT, OrderEngine.TIF_IOC, 1},
            {OrderEngine.TYPE_STOP_LIMIT, OrderEngine.TIF_FOK, 1}, {OrderEngine.TYPE_STOP_LIMIT, OrderEngine.TIF_GTC, 0}};
        for (final int[] t : stops) {
            final String what = "type " + t[0] + " tif " + t[1];
            final V3Rig r = quoted();
            final long h = r.create(of(r, SELL, t[0], OrderEngine.TIF_GTC));
            r.order(h).timeInForce = (byte) t[1]; // a stop-limit is admitted with GTC and GTD only
            assertEquals(what + ": it is armed, nothing is sent", 0L, withoutLimit(r));
            r.mark();
            tick(r, 90 * ONE, 91 * ONE);
            assertEquals("fixture: it fired", DispatchKind.CREATE, only(r).kind());
            assertEquals(what, t[2], withoutLimit(r));
            repeated(r);
            assertEquals(what + ": a repeat is no new command", t[2], withoutLimit(r));
            assertEquals("no replicated state", 0L, withoutLimit(r.fork()));
        }
    }

    @Test
    public void nothingElseIsCountedAsWithoutLimit() {
        final V3Rig r = quoted();
        for (final int side : new int[] {BUY, SELL}) {
            sent(r, of(r, side, OrderEngine.TYPE_MARKET, OrderEngine.TIF_GTC));
        }
        sent(r, ioc(r));
        sent(r, of(r, SELL, OrderEngine.TYPE_LIMIT, OrderEngine.TIF_FOK));
        sent(r, of(r, SELL, OrderEngine.TYPE_ICEBERG, OrderEngine.TIF_GTC));
        final long h = sent(r, r.limit(1, SELL, 110 * ONE, 2 * ONE)).omsOrderId();
        assertTrue(r.ack(h, 0, 11));
        r.amend(1, h, 0, 3 * ONE);
        assertTrue(r.outcome(h, r.order(h).attempt, V3Rig.KIND_AMEND, 0, 12, 0, true));
        ReleaseTestSupport.cancel(r, 1, h);
        final long m = sent(r, of(r, SELL, OrderEngine.TYPE_MARKET, OrderEngine.TIF_GTC)).omsOrderId();
        assertTrue(r.ack(m, 0, 13));
        r.mark();
        ReleaseTestSupport.cancel(r, 1, m);
        assertEquals("fixture: the cancel of a MARKET order", DispatchKind.CANCEL, only(r).kind());
        assertEquals(0L, withoutLimit(r));
    }

    // ---------------------------------------------------------------- the clocks

    /** One second to match, one back; {@code ahead} is what the match clock shows more than the core's. */
    private static void answeredLimit(final V3Rig r, final long leg, final long ahead) {
        final long h = r.create(r.limit(1, SELL, 110 * ONE, ONE));
        r.now += SECOND;
        final long meTime = r.now + ahead;
        r.now += SECOND;
        r.engine.observeLogTime(r.now);
        final MeOutcomeView v = r.outcomeView(h, 0, V3Rig.KIND_CREATE, 0, leg, 0);
        v.meTimestamp = meTime;
        assertTrue(r.apply(v));
    }

    /** To the start of the next window. */
    private static void nextWindow(final V3Rig r) {
        r.now = (r.now / LIMIT + 1) * LIMIT;
        r.engine.observeLogTime(r.now);
    }

    private static List<String> clockSamples(final V3Rig r) {
        final List<String> out = new ArrayList<>();
        final String body = new com.openexchange.core.infrastructure.metrics.CoreMetricsBody(
                new com.openexchange.core.infrastructure.metrics.CoreNodeMetrics())
                .include(com.openexchange.core.infrastructure.metrics.OrderEngineMetrics.of(r.engine.metricsView(), () -> 0L)).render();
        for (final String line : body.split("\n")) {
            if (line.startsWith("core_match_clock") || line.startsWith("core_wrongly_late")) {
                out.add(line);
            }
        }
        return out;
    }

    @Test
    public void theAnswersShowHowFarTheClocksAreApart() {
        for (final long ahead : new long[] {0, 2, -2, 15, -15}) {
            final V3Rig r = quoted();
            nextWindow(r);
            answeredLimit(r, 11, ahead * SECOND);
            assertNull("the window is not over", r.engine.orders().matchClock().lastWindow());
            nextWindow(r);
            assertEquals(Arrays.asList("core_wrongly_late_orders_total 0",
                    "core_match_clock_ahead_min_seconds " + (ahead - 1) + ".000000",
                    "core_match_clock_ahead_max_seconds " + (ahead + 1) + ".000000"), clockSamples(r));
        }
    }

    @Test
    public void theTightestBoundsOfTheWindowCountAndAWindowWithoutAnAnswerHasNone() {
        final V3Rig r = quoted();
        nextWindow(r);
        answeredLimit(r, 11, 0);
        final long h = r.create(r.limit(1, SELL, 110 * ONE, ONE));
        r.now += SECOND / 4;
        final long meTime = r.now;
        r.now += SECOND / 2;
        r.engine.observeLogTime(r.now);
        final MeOutcomeView v = r.outcomeView(h, 0, V3Rig.KIND_CREATE, 0, 12, 0);
        v.meTimestamp = meTime;
        assertTrue(r.apply(v));
        final long g = r.create(r.limit(1, SELL, 110 * ONE, ONE));
        r.now += 3 * SECOND;
        r.engine.observeLogTime(r.now);
        final MeOutcomeView slow = r.outcomeView(g, 0, V3Rig.KIND_CREATE, 0, 13, 0);
        slow.meTimestamp = r.now - SECOND;
        assertTrue(r.apply(slow));
        nextWindow(r);
        assertEquals(new MatchClock.Bounds(-SECOND / 2, SECOND / 4), r.engine.orders().matchClock().lastWindow());
        r.now += LIMIT - 1;
        r.engine.observeLogTime(r.now);
        assertEquals("to the end of the next window", new MatchClock.Bounds(-SECOND / 2, SECOND / 4),
                r.engine.orders().matchClock().lastWindow());
        r.now += 1;
        r.engine.observeLogTime(r.now);
        assertNull("nothing was answered in it", r.engine.orders().matchClock().lastWindow());
        assertEquals("no sample, not 0", List.of("core_wrongly_late_orders_total 0"), clockSamples(r));
        answeredLimit(r, 14, 0);
        r.now += 3 * LIMIT;
        r.engine.observeLogTime(r.now);
        assertNull("it was not the last window", r.engine.orders().matchClock().lastWindow());
    }

    @Test
    public void aTerminalThatOvertakesTheOutcomeCountsToo() {
        final V3Rig r = quoted();
        nextWindow(r);
        final long h = r.create(ioc(r));
        r.now += SECOND;
        refused(r, h, 11, r.now + 2 * SECOND, true);
        nextWindow(r);
        assertEquals(new MatchClock.Bounds(2 * SECOND, 3 * SECOND), r.engine.orders().matchClock().lastWindow());
    }

    @Test
    public void theErrorIsLoggedOncePerTenSeconds() {
        final V3Rig r = quoted();
        final java.io.PrintStream err = System.err;
        final java.io.ByteArrayOutputStream lines = new java.io.ByteArrayOutputStream();
        System.setErr(new java.io.PrintStream(lines, true));
        try {
            for (int i = 0; i < 21; i++) { // one refusal per second
                refused(r, r.create(ioc(r)), 11 + i, r.now + 15 * SECOND, false);
                r.now += SECOND;
            }
        } finally {
            System.setErr(err);
        }
        assertEquals(21L, r.engine.orders().matchClock().wronglyLate());
        assertEquals(lines.toString(), 3, lines.toString().split("\n").length);
    }

    /** The create of a stop is sent when it fires, an amend is no create: neither says when the core took it. */
    @Test
    public void onlyTheCreateOfAnOrderThatIsNoStopCounts() {
        final V3Rig r = quoted();
        final long h = r.create(of(r, SELL, OrderEngine.TYPE_STOP_LOSS, OrderEngine.TIF_GTC));
        r.now += 3 * LIMIT;
        nextWindow(r);
        r.engine.observeLogTime(r.now);
        tick(r, 90 * ONE, 91 * ONE);
        final CoreOrder o = r.order(h);
        final MeOutcomeView v = r.outcomeView(h, o.attempt, V3Rig.KIND_CREATE, 1, 11, TOO_LATE);
        v.meTimestamp = r.now;
        assertTrue(r.apply(v));
        nextWindow(r);
        assertNull(r.engine.orders().matchClock().lastWindow());
        answeredLimit(r, 12, 0);
        nextWindow(r);
        assertTrue(r.engine.orders().matchClock().lastWindow() != null);
        final long live = r.engine.getNextOrderId() - 1;
        r.amend(1, live, 0, 2 * ONE);
        assertTrue(r.outcome(live, r.order(live).attempt, V3Rig.KIND_AMEND, 0, 13, 0, true));
        nextWindow(r);
        assertNull(r.engine.orders().matchClock().lastWindow());
    }

    /** Below 10 s of core time only a clock can be the cause; at 10 s and above it is not proven. */
    @Test
    public void aRefusalBeforeTheLimitIsCounted() {
        for (final boolean terminalFirst : new boolean[] {false, true}) {
            final V3Rig r = quoted();
            long leg = 10;
            final long[][] ageAndCount = {{LIMIT, 0}, {LIMIT + 1, 0}, {LIMIT - 1, 1}, {1, 2}, {0, 3}};
            for (final long[] row : ageAndCount) {
                final long h = r.create(ioc(r));
                r.now += row[0];
                refused(r, h, ++leg, r.now + 15 * SECOND, terminalFirst);
                assertNull("it is over", r.order(h));
                assertEquals("age " + row[0], row[1], r.engine.orders().matchClock().wronglyLate());
            }
            // another refusal of the match engine proves nothing about its clock
            final long h = r.create(ioc(r));
            final MeOutcomeView v = r.outcomeView(h, 0, V3Rig.KIND_CREATE, 1, ++leg, 7);
            assertTrue(r.apply(v));
            assertEquals(3L, r.engine.orders().matchClock().wronglyLate());
        }
    }

    /** The limit goes over the wire in microseconds whatever the unit of cluster time is. */
    @Test
    public void theUnitOfClusterTimeDoesNotMoveTheLimit() {
        final CoreOrder o = new CoreOrder();
        o.orderType = OrderEngine.TYPE_MARKET;
        o.pendingKind = CoreOrder.PK_CREATE;
        o.mintBehaviour = 5;
        o.createdAtUs = 1_700_000_000_000L;
        final com.openexchange.core.determinism.RecordingCoreSink sink = new com.openexchange.core.determinism.RecordingCoreSink();
        final com.openexchange.cluster.time.ClusterTime ms =
                com.openexchange.cluster.time.ClusterTime.of(java.util.concurrent.TimeUnit.MILLISECONDS);
        DispatchRule.of(5).trading(sink, false, o, ms);
        assertEquals(1_700_000_010_000_000L, ((CoreEngineEvent.MeDispatch) sink.events().get(0)).executeBeforeUs());

        final MatchClock clock = new MatchClock();
        clock.bindClusterTime(ms);
        clock.liveWhen(() -> true);
        clock.logTime(o.createdAtUs);
        clock.answered(o, 1_700_000_001_000_000L, o.createdAtUs + 3_000);
        clock.tooLate(o, 1_700_000_015_000_000L, o.createdAtUs + 9_999);
        clock.tooLate(o, 1_700_000_015_000_000L, o.createdAtUs + 10_000);
        clock.logTime(o.createdAtUs + 10_000);
        assertEquals(new MatchClock.Bounds(-2 * SECOND, SECOND), clock.lastWindow());
        assertEquals(1L, clock.wronglyLate());
    }

    /** A member that replays its log takes no notice of what was answered then, and starts when it is live. */
    @Test
    public void aReplayTellsNothingOfTheClocks() {
        final V3Rig r = quoted();
        final boolean[] live = {false};
        r.engine.orders().matchClock().liveWhen(() -> live[0]);
        final java.io.PrintStream err = System.err;
        final java.io.ByteArrayOutputStream lines = new java.io.ByteArrayOutputStream();
        System.setErr(new java.io.PrintStream(lines, true));
        try {
            nextWindow(r);
            refused(r, r.create(ioc(r)), 11, r.now + 15 * SECOND, false);
            refused(r, r.create(ioc(r)), 12, r.now + 15 * SECOND, true);
            assertEquals(lines.toString(), "", lines.toString());
            nextWindow(r);
            assertEquals("no sample of an old window", List.of("core_wrongly_late_orders_total 0"), clockSamples(r));

            refused(r, r.create(ioc(r)), 13, r.now + 15 * SECOND, false);
            live[0] = true; // in the middle of a window: only what comes from here on counts
            answeredLimit(r, 14, 0);
            nextWindow(r);
            assertEquals(new MatchClock.Bounds(-SECOND, SECOND), r.engine.orders().matchClock().lastWindow());
            assertEquals(0L, r.engine.orders().matchClock().wronglyLate());
            refused(r, r.create(ioc(r)), 15, r.now + 15 * SECOND, false);
        } finally {
            System.setErr(err);
        }
        assertEquals(1L, r.engine.orders().matchClock().wronglyLate());
        assertEquals(lines.toString(), 1, lines.toString().split("\n").length);
        assertTrue(lines.toString(), lines.toString().contains("(1 orders since this member is live)"));
    }

    private static byte[] image(final V3Rig r) {
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final byte[] out = new byte[BalanceSnapshotCodec.serialize(r.engine, b, 0)];
        b.getBytes(0, out);
        return out;
    }

    /** What one member saw of the clocks is its own: a restored member starts without it and has the same state. */
    @Test
    public void theClockIsNoReplicatedState() {
        final V3Rig r = quoted();
        nextWindow(r);
        final long h = r.create(ioc(r));
        final V3Rig other = r.fork();
        other.engine.orders().matchClock().liveWhen(() -> true);
        r.engine.orders().matchClock().answered(r.order(h), r.now + 15 * SECOND, r.now);
        r.engine.orders().matchClock().tooLate(r.order(h), r.now + 15 * SECOND, r.now);
        for (final V3Rig x : new V3Rig[] {r, other}) {
            x.now += SECOND;
            refused(x, h, 11, x.now + 15 * SECOND, false);
            nextWindow(x);
        }
        assertEquals(2L, r.engine.orders().matchClock().wronglyLate());
        assertEquals(1L, other.engine.orders().matchClock().wronglyLate());
        assertArrayEquals(image(r), image(other));
        assertEquals(0L, r.fork().engine.orders().matchClock().wronglyLate());
        assertNull(r.fork().engine.orders().matchClock().lastWindow());
    }
}
