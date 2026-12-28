// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

/**
 * Random traffic against the reference match engine of {@link V3CoreFuzzDriver}, held three times: lifted twice, then
 * sealed; every second hold begins right after the first trade of a large order. The driver checks after each entry that no create or amend is minted, that only a settled trade moves the money
 * sequence, and that locked is the sum of the holds; at the end of each hold that every trade of the match engine is booked
 * and that nothing which still lies around adds one.
 */
public class ExchangeHoldFuzzTest {

    @Test
    public void everyTradeIsBookedBeforeNothingIsMissing() {
        long trades = 0, afterCommands = 0, legLive = 0, capacity = 0, leaders = 0;
        for (long seed = 1; seed <= 60; seed++) {
            final V3CoreFuzzDriver d = V3CoreFuzzDriver.story(seed);
            d.moneyJournalOn();
            d.run(150);
            for (int round = 1; round <= 3; round++) {
                final String id = "restore-" + seed + "-" + round;
                if ((seed + round) % 2 == 0) {
                    d.aTakerJustBegan();
                }
                d.holdUntilDrained(id);
                if (round == 3) {
                    d.seal(id);
                } else {
                    d.lift(id);
                    d.run(100);
                }
            }
            assertTrue("seed " + seed + ": lifted " + d.lifts + ", drained " + d.drains + ", refused " + d.refusedWhileHeld,
                    d.lifts == 2 && d.drains == 3 && d.refusedWhileHeld > 0);
            trades += d.tradesWhileHeld;
            afterCommands += d.holdsWithATradeAfterTheCommands;
            legLive += d.legLiveInjected;
            capacity += d.capacityInjected;
            leaders += d.leaderChanges;
        }
        System.out.println("[hold-fuzz] trades booked while held " + trades + ", holds with a trade after the last command's answer "
                + afterCommands + ", leg live " + legLive + ", capacity " + capacity + ", leader changes " + leaders);
        assertTrue("trades were booked while held: " + trades, trades > 50);
        assertTrue("without the releases a hold would have ended too early: " + afterCommands, afterCommands >= 10);
        assertTrue("the faults ran", legLive > 0 && capacity > 0 && leaders > 0);
    }

    @Test
    public void nothingThatExpiredWhileHeldIsGivenByAnOpeningWithoutASweep() {
        long expired = 0, lifts = 0;
        for (long seed = 1; seed <= 60; seed++) {
            final V3CoreFuzzDriver d = V3CoreFuzzDriver.story(seed);
            d.moneyJournalOn();
            d.run(100);
            for (int round = 1; round <= 4; round++) {
                d.liftedAndOpenedAtOnce("restore-" + seed + "-" + round);
                d.run(60);
            }
            d.drainAndCheckLedger();
            expired += d.expiredWhileHeld;
            lifts += d.lifts;
        }
        System.out.println("[hold-fuzz] lifted and opened at once " + lifts + ", creates that were over by then " + expired);
        assertTrue("creates that were over: " + expired, expired > 50 && lifts == 240);
    }
}
