// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import org.junit.Test;

/**
 * "invariants I1-I15 as a LifecycleInvariants helper used by a seeded
 * ConservationFuzz with order verbs"; harness spec table I1-I13 plus the light form of I15). Five seeds, about
 * 300 legal operations each over three users and market 1: deposits, LIMIT creates on both sides (GTC, short
 * GTD, IOC), create outcomes (APPLIED with fresh legs, some REJECTED), trades between a resting BUY and a
 * resting SELL that both have legs (at most the smaller remaining, occasionally more to exercise OVERFILL),
 * cancels resolved by CANCEL outcomes or journal terminals (some refused), amends up and down resolved by
 * AMEND outcomes APPLIED or REJECTED, time advances with sweeps, plus replayed trades, re-delivered outcomes
 * and stale terminals. After EVERY operation {@link OrderFuzzDriver} runs {@link LifecycleInvariants}, compares
 * each live record with its model and checks that every emitted BALANCE matches the post-apply balance.
 * The failure message names the seed, the operation index and the operation.
 */
public class OrderConservationFuzzTest {

    private static final int OPS = 300;

    @Test
    public void seed1_lifecycleInvariantsHoldAfterEveryOp() {
        new OrderFuzzDriver(1).run(OPS);
    }

    @Test
    public void seed2_lifecycleInvariantsHoldAfterEveryOp() {
        new OrderFuzzDriver(2).run(OPS);
    }

    @Test
    public void seed3_lifecycleInvariantsHoldAfterEveryOp() {
        new OrderFuzzDriver(3).run(OPS);
    }

    @Test
    public void seed4_lifecycleInvariantsHoldAfterEveryOp() {
        new OrderFuzzDriver(4).run(OPS);
    }

    @Test
    public void seed5_lifecycleInvariantsHoldAfterEveryOp() {
        new OrderFuzzDriver(5).run(OPS);
    }

    // ---------------------------------------------------------------- 7 G10: reference-ME seeds

    /**
     * Behaviour 5 against the reference ME of {@link V3CoreFuzzDriver}, with releases, confirmations, LEG_LIVE and orphan
     * rounds, CAPACITY with resync re-offers, INVALID, RELEASED and leg-0 entries: the invariant set (locked ==
     * sum(holds), the 5.1/5.2 rules, no live order with remainingQty 0, the R1 counter) after every apply, a snapshot round
     * trip at random steps, and once the backlog drains no ME ledger entry of a dead order that is not PARKED.
     */
    @Test
    public void referenceMeSeedsHoldTheS8InvariantsAndDrainTheMeLedger() {
        long releases = 0, capacity = 0, invalid = 0, released = 0, legLive = 0, legZero = 0, roundTrips = 0, flagged = 0, leaks = 0;
        long parked = 0, orphans = 0, confirmed = 0;
        for (long seed = 101; seed <= 106; seed++) {
            final V3CoreFuzzDriver d = new V3CoreFuzzDriver(seed, true);
            d.run(400);
            d.drainAndCheckLedger();
            releases += d.releaseMints;
            capacity += d.capacityInjected;
            invalid += d.invalidInjected;
            released += d.releasedInjected;
            legLive += d.legLiveInjected;
            legZero += d.legZeroInjected;
            roundTrips += d.roundTrips;
            flagged += d.diedFlagged.size();
            leaks += d.flaggedLeaks();
            parked += d.r.engine.orders().parkedCount();
            orphans += d.r.engine.orders().orphanCancelCount();
            confirmed += d.r.engine.orders().releaseConfirmedCount();
        }
        System.out.println("[release-fuzz] seeds 101-106 x 400 steps: releases=" + releases + " confirmed=" + confirmed + " orphans="
                + orphans + " parked=" + parked + " capacity=" + capacity + " invalid=" + invalid + " released=" + released
                + " legLive=" + legLive + " legZero=" + legZero + " roundTrips=" + roundTrips + " diedFlagged=" + flagged
                + " flaggedLedgerLeaks=" + leaks);
        org.junit.Assert.assertEquals("review Q1 option (d): no flagged order dies owning an ME ledger entry", 0L, leaks);
        org.junit.Assert.assertTrue("the verbs were exercised: releases " + releases + " capacity " + capacity + " invalid "
                + invalid + " released " + released + " legLive " + legLive + " legZero " + legZero + " roundTrips "
                + roundTrips, releases > 100 && capacity > 0 && invalid > 0 && released > 0 && legLive > 0 && legZero > 0
                && roundTrips > 0);
    }

    /**
     * A core that lost nothing never takes itself for an older one: stops, icebergs, amends, trades journaled before the
     * outcome of their command, commands sent twice, entries delivered twice, leader changes, and cancels and expiries while
     * a check is open. The driver asserts after
     * every apply that the feed is not latched, which every proof does.
     */
    @Test
    public void aCoreThatLostNothingIsNeverProvedBehind() {
        long leaders = 0, redelivered = 0, resyncs = 0, stops = 0, creates = 0, amends = 0, later = 0, roundTrips = 0, slices = 0;
        long heldCancels = 0, heldExpiries = 0, heldEnded = 0, cancels = 0, late = 0;
        for (long seed = 301; seed <= 360; seed++) {
            final V3CoreFuzzDriver d = V3CoreFuzzDriver.story(seed);
            d.run(1_500);
            d.drainAndCheckLedger();
            org.junit.Assert.assertFalse("seed " + seed, d.r.engine.startCheck().behind());
            org.junit.Assert.assertEquals("seed " + seed, 0L, d.r.feed().coreBehindCount());
            leaders += d.leaderChanges;
            redelivered += d.redelivered;
            resyncs += d.resyncs;
            stops += d.stopsFired;
            creates += d.createLegsFirstSeenInATrade;
            amends += d.amendLegsFirstSeenInATrade;
            later += d.tradesOnALaterLeg;
            roundTrips += d.roundTrips;
            slices += d.r.engine.orders().sliceCount();
            heldCancels += d.heldByACancel;
            heldExpiries += d.heldByAnExpiry;
            heldEnded += d.heldEnded;
            cancels += d.cancelsDuringACheck;
            late += d.lastCommandAnsweredLate;
        }
        final String seen = "leader changes " + leaders + ", entries delivered again " + redelivered + ", resyncs " + resyncs
                + ", stops fired " + stops + ", slices " + slices + ", legs first seen in a trade: of a create " + creates
                + ", of an amend " + amends + ", on an order with an older leg " + later + ", round trips " + roundTrips
                + ", held by a cancel " + heldCancels + ", by an expiry " + heldExpiries + ", held ones ended " + heldEnded
                + ", cancels sent during a check " + cancels + ", last commands answered late " + late;
        System.out.println("[story-fuzz] seeds 301-360 x 1500 steps: " + seen);
        org.junit.Assert.assertTrue(seen, leaders > 100 && redelivered > 500 && resyncs > leaders && stops > 100 && slices > 100
                && creates > 100 && amends > 30 && later > 100 && heldCancels > 100 && heldExpiries > 20 && heldEnded > 100
                && cancels > 50 && late > 100);
    }

    /**
     * A core that lost the end of its log is proved older, or it missed nothing at the ME. {@code -DlostTail.seeds} sets how
     * many stories run.
     */
    @Test
    public void aCoreThatLostItsTailIsProvedOlderOrMissedNothing() {
        final int seeds = Integer.getInteger("lostTail.seeds", 300);
        int proved = 0;
        for (int i = 1; i <= seeds; i++) {
            if (V3CoreFuzzDriver.story(50_000 + i).loseATail(50 + i % 400) == V3CoreFuzzDriver.Loss.PROVED) {
                proved++;
            }
        }
        System.out.println("[lost-tail-fuzz] " + seeds + " stories: proved older " + proved + ", missed nothing " + (seeds - proved));
        org.junit.Assert.assertTrue("proved " + proved + " of " + seeds, proved > seeds / 10 && proved < seeds);
    }

    // ---------------------------------------------------------------- behaviour 5: retries across gate closes and deadlines

    /**
     * Behaviour 5 against the same reference ME, with the retry verbs on: retried requestIds interleaved with ADMIN closes of
     * the market and GLOBAL gates and with jumps past GTD deadlines. The same invariant set runs after every apply, the same
     * drain and ledger check close each seed, and every retry of a remembered requestId mints nothing, creates nothing,
     * moves no balance and is answered with exactly the stored decision.
     */
    @Test
    public void v4SeedsWithRetriesAcrossGateClosesAndGtdDeadlinesHoldTheInvariants() {
        runRetrySeeds(5);
    }

    private static void runRetrySeeds(final long behavior) {
        long checked = 0, underClosedGate = 0, pastDeadline = 0, closes = 0, leaks = 0, roundTrips = 0;
        for (long seed = 201; seed <= 206; seed++) {
            final V3CoreFuzzDriver d = new V3CoreFuzzDriver(seed, true, behavior, true);
            org.junit.Assert.assertEquals("precondition: the recorded behaviour", behavior,
                    d.r.engine.coreConfig().behaviorVersion());
            d.run(400);
            d.drainAndCheckLedger();
            checked += d.retriesChecked;
            underClosedGate += d.retriesUnderClosedGate;
            pastDeadline += d.retriesPastDeadline;
            closes += d.gateCloses;
            leaks += d.flaggedLeaks();
            roundTrips += d.roundTrips;
        }
        System.out.println("[retry-fuzz] behaviour " + behavior + " seeds 201-206 x 400 steps: retriesChecked=" + checked
                + " underClosedGate=" + underClosedGate + " pastGtdDeadline=" + pastDeadline + " gateCloses=" + closes
                + " roundTrips=" + roundTrips + " flaggedLedgerLeaks=" + leaks);
        org.junit.Assert.assertEquals("no flagged order dies owning an ME ledger entry", 0L, leaks);
        org.junit.Assert.assertTrue("the retry verbs were exercised: retries " + checked + " under a closed gate " + underClosedGate
                + " past a GTD deadline " + pastDeadline + " gate closes " + closes,
                checked > 50 && underClosedGate > 0 && pastDeadline > 0 && closes > 0);
    }
}
