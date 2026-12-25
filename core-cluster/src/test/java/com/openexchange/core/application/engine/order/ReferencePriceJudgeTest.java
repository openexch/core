// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.ReferencePriceRefusal;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.ReferencePriceConfigSetCommand;
import org.junit.Before;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.ReferencePrice.STATE_LIVE;
import static com.openexchange.core.application.engine.order.ReferencePrice.STATE_NONE;
import static com.openexchange.core.application.engine.order.ReferenceRig.A;
import static com.openexchange.core.application.engine.order.ReferenceRig.B;
import static com.openexchange.core.application.engine.order.ReferenceRig.MAX_AGE;
import static com.openexchange.core.application.engine.order.ReferenceRig.MAX_SKEW;
import static com.openexchange.core.application.engine.order.ReferenceRig.MKT;
import static com.openexchange.core.application.engine.order.ReferenceRig.ONE;
import static com.openexchange.core.application.engine.order.ReferenceRig.SECOND;
import static com.openexchange.core.application.engine.order.ReferenceRig.SOURCE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Which outside price a market takes: every rule at its bound, the order of the rules, two senders, steps and staleness. */
public class ReferencePriceJudgeTest {

    private static final ReferencePriceRefusal TAKEN = ReferencePriceRefusal.NONE;

    private final ReferenceRig f = new ReferenceRig();

    @Before
    public void record() {
        f.accept(ReferenceRig.settings(MKT, 1));
    }

    private ReferencePriceRefusal at(final long timeUs, final long ageUs) {
        return f.entry(A, MKT, SOURCE, STATE_LIVE, 100 * ONE, timeUs, ageUs);
    }

    // ---------------------------------------------------------------- the rules at their bounds

    @Test
    public void onlyARecordedMarketInModeRecordFromItsSourceTakesAPrice() {
        for (final int unknown : new int[] {Integer.MIN_VALUE, -1, 0, 6, Integer.MAX_VALUE}) {
            assertEquals(ReferencePriceRefusal.UNKNOWN_MARKET, f.entry(A, unknown, SOURCE, STATE_LIVE, 100 * ONE, f.r.now, 0));
        }
        assertEquals("a market is off until it is switched on", ReferencePriceRefusal.OFF,
                f.entry(A, 2, SOURCE, STATE_LIVE, 100 * ONE, f.r.now, 0));
        for (final int other : new int[] {SOURCE - 1, SOURCE + 1, 0}) {
            assertEquals(ReferencePriceRefusal.WRONG_SOURCE, f.entry(A, MKT, other, STATE_LIVE, 100 * ONE, f.r.now, 0));
        }
        assertEquals(TAKEN, f.price(A, 100 * ONE));
    }

    @Test
    public void thePriceMustLieInTheMarketsBandAndNeedNotBeOnATick() {
        final MarketDef market = f.r.engine.coreConfig().market(MKT);
        for (final long out : new long[] {Long.MIN_VALUE, -1, market.minPrice() - 1, market.maxPrice() + 1, Long.MAX_VALUE}) {
            assertEquals("" + out, ReferencePriceRefusal.OUT_OF_BAND, f.price(A, out));
        }
        assertEquals(TAKEN, f.price(A, market.minPrice()));
        f.r.advance(MAX_AGE + 1); // stale: the next price is no step
        assertEquals(TAKEN, f.price(A, market.maxPrice()));
        f.r.advance(MAX_AGE + 1);
        assertEquals("off tick", TAKEN, f.price(A, 100 * ONE + 1));
        assertEquals(100 * ONE + 1, f.stored().price);
    }

    @Test
    public void aPriceTimeMayRunAheadByTheSkewAndNoMore() {
        assertEquals(ReferencePriceRefusal.AHEAD_OF_TIME, at(f.r.now + MAX_SKEW + 1, 0));
        assertEquals(ReferencePriceRefusal.AHEAD_OF_TIME, at(Long.MAX_VALUE, 0));
        assertEquals("a refused sender is not followed", ReferencePrice.NOBODY, f.stored().followed);
        assertEquals(TAKEN, at(f.r.now + MAX_SKEW, 0));
        assertEquals("a price from ahead is not valid for longer", f.r.now + MAX_AGE, f.stored().validUntil);
    }

    @Test
    public void theAgeIsTheOlderOfTheTwoStatementsAndLeavesTheRest() {
        assertEquals("by its time", ReferencePriceRefusal.TOO_OLD, at(f.r.now - MAX_AGE - 1, 0));
        assertEquals("by its stated age", ReferencePriceRefusal.TOO_OLD, at(f.r.now, MAX_AGE + 1));
        assertEquals("the largest age of the wire", ReferencePriceRefusal.TOO_OLD, at(f.r.now, 0xFFFF_FFFEL));
        for (final long ancient : new long[] {0, -1, Long.MIN_VALUE + 1, Long.MIN_VALUE}) {
            assertEquals("" + ancient, ReferencePriceRefusal.TOO_OLD, at(ancient, 0));
        }
        assertEquals("exactly the limit is still young enough", TAKEN, at(f.r.now - MAX_AGE, 0));
        assertEquals(f.r.now, f.stored().validUntil);
        assertTrue(f.live());
        f.r.advance(1);
        assertFalse("and stale one microsecond later", f.live());

        assertEquals(TAKEN, at(f.r.now - 3 * SECOND, 4 * SECOND));
        assertEquals("the stated age is the older one", f.r.now + MAX_AGE - 4 * SECOND, f.stored().validUntil);
        f.r.advance(1);
        assertEquals(TAKEN, at(f.r.now - 2 * SECOND, SECOND));
        assertEquals("the time is the older one", f.r.now + MAX_AGE - 2 * SECOND, f.stored().validUntil);
    }

    @Test
    public void aTimeMustBeNewerThanTheStoredOneEvenWhenThatPriceIsStale() {
        final long first = f.r.now;
        assertEquals(TAKEN, at(first, 0));
        assertEquals("the same entry again", ReferencePriceRefusal.NOT_NEWER, at(first, 0));
        assertEquals(ReferencePriceRefusal.NOT_NEWER, at(first - 1, 0));
        assertEquals(TAKEN, at(first + 1, 0));

        f.r.advance(MAX_AGE);
        assertTrue("10 s after it was accepted", f.live());
        f.r.advance(1);
        assertFalse(f.live());
        assertEquals("the stored time outlives the price", first + 1, f.stored().priceTime);
        assertEquals("one microsecond too old to compete with it", ReferencePriceRefusal.TOO_OLD, at(first, 0));
        assertEquals("still refused by its time", ReferencePriceRefusal.NOT_NEWER, at(first + 1, 0));
        assertEquals(TAKEN, at(first + 2, 0));
    }

    @Test
    public void theFirstRuleThatFailsIsTheReason() {
        assertEquals(TAKEN, f.price(A, 100 * ONE));
        f.r.advance(SECOND);
        final long ahead = f.r.now + MAX_SKEW + 1;
        final long tooOld = MAX_AGE + 1;
        // each line breaks one rule less than the line above it, from the front
        assertEquals(ReferencePriceRefusal.UNKNOWN_MARKET, f.entry(B, 6, 0, STATE_LIVE, 1, ahead, tooOld));
        assertEquals(ReferencePriceRefusal.OFF, f.entry(B, 2, 0, STATE_LIVE, 1, ahead, tooOld));
        assertEquals(ReferencePriceRefusal.WRONG_SOURCE, f.entry(B, MKT, 0, STATE_LIVE, 1, ahead, tooOld));
        assertEquals(ReferencePriceRefusal.OUT_OF_BAND, f.entry(B, MKT, SOURCE, STATE_LIVE, 1, ahead, tooOld));
        assertEquals(ReferencePriceRefusal.AHEAD_OF_TIME, f.entry(B, MKT, SOURCE, STATE_LIVE, 200 * ONE, ahead, tooOld));
        final long stored = f.stored().priceTime;
        assertEquals(ReferencePriceRefusal.TOO_OLD, f.entry(B, MKT, SOURCE, STATE_LIVE, 200 * ONE, stored, tooOld));
        assertEquals(ReferencePriceRefusal.NOT_FOLLOWED, f.entry(B, MKT, SOURCE, STATE_LIVE, 200 * ONE, stored, 0));
        assertEquals(ReferencePriceRefusal.NOT_NEWER, f.entry(A, MKT, SOURCE, STATE_LIVE, 200 * ONE, stored, 0));
        assertEquals(ReferencePriceRefusal.STEP_PENDING, f.entry(A, MKT, SOURCE, STATE_LIVE, 200 * ONE, stored + 1, 0));
        assertEquals("nothing of it reached the price", 100 * ONE, f.stored().price);
        for (final ReferencePriceRefusal reason : ReferencePriceRefusal.values()) {
            assertEquals(reason.name(), reason == TAKEN ? 0L : 1L, f.r.engine.referencePrices().refusedCount(reason));
        }
    }

    @Test
    public void anAcceptedEntryIsStoredWhole() {
        f.r.orders.applyMarketTick(MKT, 1, 99 * ONE, 101 * ONE, 100 * ONE, 42, com.openexchange.core.determinism.V3Genesis.GENESIS_ID,
                f.r.now);
        assertEquals("the time of the market's own last trade", f.r.now, f.r.orders.market(MKT).lastTradeTime);
        f.r.advance(5);
        assertEquals(TAKEN, f.entry(A, MKT, SOURCE, STATE_LIVE, 100 * ONE, f.r.now - 1, 2));
        final ReferencePrice p = f.stored();
        assertEquals(STATE_LIVE, p.state);
        assertEquals(3, p.sources);
        assertEquals(100 * ONE, p.price);
        assertEquals(f.r.now - 1, p.priceTime);
        assertEquals(f.r.now + MAX_AGE - 2, p.validUntil);
        assertEquals(42L, p.acceptedTradeId);
        assertEquals(A, p.followed);
        assertEquals("a quote without a new trade moves no trade time", f.r.now - 5, f.r.orders.market(MKT).lastTradeTime);
    }

    @Test
    public void entriesOfOneFrameAreJudgedAloneAndTheFirstRefusalIsNamed() {
        f.accept(ReferenceRig.settings(3, 1));
        f.r.markNow();
        final ReferencePrices prices = f.r.engine.referencePrices();
        prices.begin(f.r.now);
        prices.entry(A, 1, SOURCE, STATE_LIVE, 3, 100 * ONE, f.r.now, 0);
        prices.entry(A, 2, SOURCE, STATE_LIVE, 3, 100 * ONE, f.r.now, 0); // off
        prices.entry(A, 3, SOURCE, STATE_LIVE, 3, 300 * ONE, f.r.now, 0);
        prices.entry(A, 6, SOURCE, STATE_LIVE, 3, 100 * ONE, f.r.now, 0); // unknown
        prices.end(77);
        assertEquals(java.util.List.of(new CoreEngineEvent.ReferencePriceAck(77, 2, 2, 2, ReferencePriceRefusal.OFF)), f.r.events());
        assertEquals(100 * ONE, f.stored(1).price);
        assertEquals(300 * ONE, f.stored(3).price);
        // the next frame starts from nothing
        f.r.advance(1);
        assertEquals(TAKEN, f.price(A, 100 * ONE));
    }

    // ---------------------------------------------------------------- NONE

    @Test
    public void noneFromTheFollowedSenderEndsThePriceAtOnce() {
        assertEquals(TAKEN, f.price(A, 100 * ONE));
        f.r.advance(1);
        assertEquals("a far price waits", ReferencePriceRefusal.STEP_PENDING, f.price(A, 110 * ONE));
        f.r.advance(1);
        assertEquals("another sender cannot end it", ReferencePriceRefusal.NOT_FOLLOWED, f.none(B));
        assertEquals("nor an older entry", ReferencePriceRefusal.NOT_NEWER, f.entry(A, MKT, SOURCE, STATE_NONE, 0, f.r.now - 2, 0));
        assertTrue(f.live());
        assertEquals(TAKEN, f.none(A));
        final ReferencePrice p = f.stored();
        assertFalse(f.live());
        assertEquals(STATE_NONE, p.state);
        assertEquals(0L, p.price);
        assertEquals(0L, p.validUntil);
        assertEquals("the time of the NONE is kept", f.r.now, p.priceTime);
        assertFalse("nothing waits any more", p.hasCandidate());

        f.r.advance(1);
        assertEquals("without a live price any sender may start", TAKEN, f.price(B, 200 * ONE));
        assertEquals(B, p.followed);
    }

    // ---------------------------------------------------------------- two senders

    @Test
    public void theSecondSenderIsRefusedUntilTheFirstOneIsStaleAndThenTheFirstOneIs() {
        assertEquals(TAKEN, f.price(A, 100 * ONE));
        final long validUntil = f.stored().validUntil;
        f.r.advance(SECOND);
        assertEquals(ReferencePriceRefusal.NOT_FOLLOWED, f.price(B, 100 * ONE));
        f.r.now = validUntil;
        assertEquals("the last live microsecond", ReferencePriceRefusal.NOT_FOLLOWED, f.price(B, 100 * ONE));
        assertEquals(A, f.stored().followed);
        f.r.now = validUntil + 1;
        assertEquals("stale: B takes over, whatever its price", TAKEN, f.price(B, 150 * ONE));
        assertEquals(B, f.stored().followed);
        assertEquals(150 * ONE, f.stored().price);
        f.r.advance(1);
        assertEquals("A returns", ReferencePriceRefusal.NOT_FOLLOWED, f.price(A, 100 * ONE));
        assertEquals(TAKEN, f.price(B, 150 * ONE));
    }

    @Test
    public void aSenderWithAFastClockIsRefusedAndNeverHoldsTheMarket() {
        f.r.advance(1);
        for (int i = 0; i < 3; i++) {
            assertEquals(ReferencePriceRefusal.AHEAD_OF_TIME, at(f.r.now + 3 * SECOND, 0));
            f.r.advance(SECOND);
        }
        assertEquals(ReferencePrice.NOBODY, f.stored().followed);
        assertEquals("the other sender serves", TAKEN, f.price(B, 100 * ONE));

        // a clock inside the skew holds the market no longer than its own prices live
        f.r.advance(MAX_AGE + 1);
        assertEquals(TAKEN, at(f.r.now + MAX_SKEW, 0));
        assertEquals(A, f.stored().followed);
        f.r.advance(MAX_AGE + 1);
        assertEquals(TAKEN, f.price(B, 100 * ONE));
        assertEquals(B, f.stored().followed);
    }

    // ---------------------------------------------------------------- steps

    @Test
    public void exactlyOneStepIsTakenAndOneMoreUnitWaits() {
        assertEquals(TAKEN, f.price(A, 100 * ONE));
        f.r.advance(1);
        assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, 101 * ONE + 1));
        f.r.advance(1);
        assertEquals("one percent up", TAKEN, f.price(A, 101 * ONE));
        f.r.advance(1);
        final long down = 101 * ONE - 101 * ONE / 100;
        assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, down - 1));
        f.r.advance(1);
        assertEquals("one percent down", TAKEN, f.price(A, down));
    }

    @Test
    public void aRealJumpIsTakenAfterItsConfirmationsAndTheOldPriceStaysUntilThen() {
        assertEquals(TAKEN, f.price(A, 100 * ONE));
        final long validUntil = f.stored().validUntil;
        for (int i = 0; i < ReferenceRig.STEP_CONFIRM; i++) { // the jump itself and all confirmations but the last
            f.r.advance(1);
            assertEquals("entry " + i, ReferencePriceRefusal.STEP_PENDING, f.price(A, (120 + i) * ONE));
            assertEquals(100 * ONE, f.stored().price);
            assertEquals("the old price does not live longer", validUntil, f.stored().validUntil);
            assertEquals(i, f.stored().candidateCount);
        }
        f.r.advance(1);
        assertEquals(TAKEN, f.price(A, 123 * ONE));
        assertEquals(123 * ONE, f.stored().price);
        assertFalse(f.stored().hasCandidate());
    }

    @Test
    public void aSingleOutlierIsNeverTaken() {
        assertEquals(TAKEN, f.price(A, 100 * ONE));
        for (int i = 0; i < 5; i++) { // an outlier, the real price, an outlier ...: the count starts again each time
            f.r.advance(1);
            assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, 150 * ONE));
            assertEquals(0, f.stored().candidateCount);
            f.r.advance(1);
            assertEquals(TAKEN, f.price(A, 100 * ONE));
            assertFalse(f.stored().hasCandidate());
        }
        f.r.advance(1);
        assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, 150 * ONE));
        f.r.advance(1);
        assertEquals("far from both: a new candidate", ReferencePriceRefusal.STEP_PENDING, f.price(A, 200 * ONE));
        assertEquals(0, f.stored().candidateCount);
        assertEquals(200 * ONE, f.stored().candidatePrice);
    }

    @Test
    public void theSameFarEntryAgainConfirmsNothing() {
        assertEquals(TAKEN, f.price(A, 100 * ONE));
        f.r.advance(1);
        assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, 150 * ONE));
        for (int i = 0; i < 5; i++) {
            assertEquals(ReferencePriceRefusal.NOT_NEWER, f.price(A, 150 * ONE));
        }
        assertEquals(0, f.stored().candidateCount);
    }

    @Test
    public void aWaitingJumpIsTakenOnceTheOldPriceIsStale() {
        assertEquals(TAKEN, f.price(A, 100 * ONE));
        f.r.advance(MAX_AGE);
        assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, 150 * ONE));
        f.r.advance(1);
        assertEquals(TAKEN, f.price(A, 150 * ONE));
        assertFalse(f.stored().hasCandidate());
    }

    @Test
    public void stepsNearTheTopOfTheRangeDoNotWrap() {
        final ReferencePriceConfigSetCommand widest = ReferenceRig.settings(MKT, 2);
        widest.stepBps = 10_000;
        f.accept(widest);
        final MarketDef market = f.r.engine.coreConfig().market(MKT);
        assertEquals(TAKEN, f.price(A, market.maxPrice()));
        f.r.advance(1);
        assertEquals("a fall of less than 100 % is one step here", TAKEN, f.price(A, market.minPrice()));
        f.r.advance(1);
        assertEquals(ReferencePriceRefusal.STEP_PENDING, f.price(A, market.maxPrice()));
    }

    @Test
    public void aValidityPastTheEndOfTimeIsRefused() {
        f.r.now = Long.MAX_VALUE - MAX_AGE + 1;
        assertEquals(ReferencePriceRefusal.TOO_OLD, f.price(A, 100 * ONE));
        assertEquals("an older entry is valid for less", TAKEN, at(f.r.now - 1, 0));
        assertEquals(Long.MAX_VALUE, f.stored().validUntil);
    }

    /** On a coarser unit a price is never younger, nor a sender allowed further ahead, than its microseconds say. */
    @Test
    public void onMillisecondsAStatedAgeIsRoundedUp() {
        final com.openexchange.cluster.time.ClusterTime ms =
                com.openexchange.cluster.time.ClusterTime.of(java.util.concurrent.TimeUnit.MILLISECONDS);
        final MarketDef market = f.r.engine.coreConfig().market(MKT);
        final ReferencePrice p = new ReferencePrice();
        p.applyConfig(ReferenceRig.settings(MKT, 1), ms);
        assertEquals(10_000L, p.maxAge);
        final long now = 1_700_000_000_000L;
        assertEquals(ReferencePriceRefusal.TOO_OLD,
                p.judge(A, market, SOURCE, STATE_LIVE, 1, 100 * ONE, now * 1000, MAX_AGE + 1, 0, now, ms));
        assertEquals(TAKEN, p.judge(A, market, SOURCE, STATE_LIVE, 1, 100 * ONE, now * 1000 + 999, 1, 0, now, ms));
        assertEquals(now, p.priceTime);
        assertEquals(now + 9_999, p.validUntil);
    }
}
