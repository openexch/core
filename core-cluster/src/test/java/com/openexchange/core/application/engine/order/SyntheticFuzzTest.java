// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import org.junit.Test;

/**
 * "fuzz extension with stop/trailing/iceberg operations and invariants I1-I8,
 * I11, I13 after every op"). Three seeds, about 300 legal operations each over three users on market 1:
 * deposits, LIMIT creates, STOP_LOSS / STOP_LIMIT / TRAILING_STOP creates on both sides with the stop placed
 * away from the current quote, occasional ICEBERG creates, MarketTicks (increasing bookVersion, non-crossed
 * random walk, plus a few stale and crossed ones), CREATE outcomes for every kind of pending create (parents,
 * triggered children, slices), trades between resting legs, cancels resolved by outcomes or journal terminals,
 * quarantine of armed and of any orders, exits from it with refusals by the matching engine, pending-dispatch replays and sweeps. {@link SyntheticFuzzDriver} checks the
 * events each operation owes and, after EVERY operation, {@link LifecycleInvariants} plus the record and
 * book invariants. Failure messages carry the seed and the operation index.
 */
public class SyntheticFuzzTest {

    private static final int OPS = 300;

    @Test
    public void seed1_syntheticInvariantsHoldAfterEveryOp() {
        new SyntheticFuzzDriver(1).run(OPS);
    }

    @Test
    public void seed2_syntheticInvariantsHoldAfterEveryOp() {
        new SyntheticFuzzDriver(2).run(OPS);
    }

    @Test
    public void seed3_syntheticInvariantsHoldAfterEveryOp() {
        new SyntheticFuzzDriver(3).run(OPS);
    }

    /** Twelve more seeds; together they answer exits in every way, so the exit's checks are not vacuous. */
    @Test
    public void exitsOfEveryKindAreDriven() {
        final OrderEngine.ExitResult[] results = OrderEngine.ExitResult.values();
        final long[] total = new long[results.length];
        int unknownLeg = 0;
        final int[] halts = new int[4];
        for (long seed = 4; seed <= 15; seed++) {
            final SyntheticFuzzDriver d = new SyntheticFuzzDriver(seed);
            d.run(2 * OPS);
            for (int i = 0; i < total.length; i++) {
                total[i] += d.exits[i];
            }
            unknownLeg += d.unknownLeg.size();
            halts[0] += d.reopenings;
            halts[1] += d.firedAfterAReopening;
            halts[2] += d.refilledByAReopening;
            halts[3] += d.endedWhileWaiting;
        }
        for (final OrderEngine.ExitResult result : results) {
            org.junit.Assert.assertTrue("exits answered " + result + ": " + java.util.Arrays.toString(total), total[result.ordinal()] > 5);
        }
        for (final int seen : halts) {
            org.junit.Assert.assertTrue("reopenings, stops fired after one, icebergs refilled by one, cancelled while waiting: "
                    + java.util.Arrays.toString(halts), seen > 2);
        }
        org.junit.Assert.assertTrue("orders with a leg the core does not know", unknownLeg > 0);
    }
}
