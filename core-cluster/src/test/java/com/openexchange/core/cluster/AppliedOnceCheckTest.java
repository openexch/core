// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.TestClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.loadgen.CoreOrderLoadGenerator;
import org.junit.Test;

import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The negative controls of the election row's money check ({@link CoreOrderLoadGeneratorSmokeTest#appliedOnce}): a
 * state of two prefunded users with one resting buy each passes, and each break of "every command applied once" in it
 * is caught with its reason: a hold applied twice, a duplicate client order id, a hold whose order is gone, and a
 * balance that is not the deposits.
 */
public class AppliedOnceCheckTest {

    private static final long HOLD = 5_000 * CoreOrderLoadGenerator.ONE;
    private static final int USD = 0;

    private static CoreOrderLoadGenerator.Settings settings() {
        final CoreOrderLoadGenerator.Settings s = new CoreOrderLoadGenerator.Settings();
        s.firstUser = 1;
        s.users = 2;
        s.markets = 5;
        s.openOrders = 2;
        return s;
    }

    /** Users 1 and 2 hold their prefund deposits and one resting buy each (order 100 + u, client id 7/u). */
    private static CoreEngine state(final CoreOrderLoadGenerator.Settings s) {
        final CoreEngine e = new CoreEngine(TestClusterTime.US);
        for (long u = s.firstUser; u < s.firstUser + s.users; u++) {
            final Account a = e.getOrCreateAccount(u);
            assertEquals(RejectReason.NONE, a.deposit(USD, s.prefundUsd));
            assertEquals(RejectReason.NONE, a.deposit(1 + (int)(u % s.markets), s.prefundBase));
            final CoreOrder o = e.orders().orders().acquire();
            o.orderId = 100 + u;
            o.userId = u;
            o.clientOrderIdHigh = 7;
            o.clientOrderIdLow = u;
            o.holdAssetId = USD;
            o.holdAmount = HOLD;
            e.orders().orders().add(o);
            assertEquals(RejectReason.NONE, a.hold(o.orderId, USD, HOLD));
        }
        return e;
    }

    private static String checked(final Consumer<CoreEngine> tamper) {
        final CoreOrderLoadGenerator.Settings s = settings();
        final CoreEngine e = state(s);
        tamper.accept(e);
        return CoreOrderLoadGeneratorSmokeTest.appliedOnce(e, s);
    }

    private static void caught(final String result, final String reason) {
        assertTrue("not caught: " + result, !result.startsWith("OK"));
        assertTrue("caught without the reason '" + reason + "': " + result, result.contains(reason));
    }

    @Test
    public void theUntamperedStatePasses() {
        final String result = checked(e -> { });
        assertTrue(result, result.startsWith("OK"));
    }

    @Test
    public void aHoldAppliedTwiceIsCaught() {
        // the second application of the create tops the same order's hold up: locked 2x, the order's amount 1x
        caught(checked(e -> assertEquals(RejectReason.NONE, e.account(1).hold(101, USD, HOLD))),
                "user 1: hold 101 asset 0 remaining " + 2 * HOLD + ", the order's hold asset 0 amount " + HOLD);
    }

    @Test
    public void aDuplicateClientOrderIdIsCaught() {
        // user 1 gets a second live order of client id 7/1 (renamed after the store indexed it as 7/9)
        caught(checked(e -> {
            final CoreOrder dup = e.orders().orders().acquire();
            dup.orderId = 201;
            dup.userId = 1;
            dup.clientOrderIdHigh = 7;
            dup.clientOrderIdLow = 9;
            dup.holdAssetId = USD;
            e.orders().orders().add(dup);
            dup.clientOrderIdLow = 1;
        }), "user 1: two live orders of client order id 7/1");
    }

    @Test
    public void aHoldWhoseOrderIsGoneIsCaught() {
        caught(checked(e -> e.orders().orders().remove(e.orders().orders().get(102))),
                "user 2: hold 102 (" + HOLD + ") without a live order");
    }

    @Test
    public void aBalanceThatIsNotTheDepositsIsCaught() {
        // a deposit applied twice: available + locked is twice the prefund
        caught(checked(e -> assertEquals(RejectReason.NONE, e.account(2).deposit(USD, settings().prefundUsd))),
                "user 2 asset 0: available " + (2 * settings().prefundUsd - HOLD) + " + locked " + HOLD
                        + " != the prefund " + settings().prefundUsd);
    }
}
