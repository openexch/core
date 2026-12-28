// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

/**
 * Random traffic against the reference match engine of {@link V3CoreFuzzDriver}, with times in which the exchange only
 * cancels. The driver checks after each entry that locked is the sum of the holds, that no create and no amend is given,
 * and that a command the match engine was told to forget is never given again, also after the opening. At the end every
 * order has ended and the match engine remembers no command of one.
 */
public class CancelsOnlyFuzzTest {

    @Test
    public void nothingTradesBeforeTheOpeningAndNothingIsLeftBehind() {
        long forgets = 0, keptBack = 0, after = 0, ended = 0, leaders = 0;
        for (long seed = 1; seed <= 80; seed++) {
            final V3CoreFuzzDriver d = V3CoreFuzzDriver.story(seed);
            d.moneyJournalOn();
            d.run(120);
            for (int round = 0; round < 3; round++) {
                d.onlyCancels(80, (seed + round) % 2 == 0);
                d.run(60);
            }
            d.drainAndCheckLedger();
            forgets += d.forgets;
            keptBack += d.keptBack;
            after += d.keptBackAfterTheOpening;
            ended += d.endedByTheConfirmation;
            leaders += d.leaderChanges;
        }
        System.out.println("[cancels-only-fuzz] commands forgotten " + forgets + ", kept back " + keptBack
                + ", of them after the opening " + after + ", orders ended by an entry " + ended + ", leader changes " + leaders);
        assertTrue("forgotten " + forgets + ", kept back " + keptBack + ", after the opening " + after,
                forgets > 300 && keptBack > 1_000 && after > 20 && ended > 100 && leaders > 50);
    }
}
