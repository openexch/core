// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Three real member processes are down for longer than the core remembers a request. A deposit repeated after the restart is
 * not booked again, and it is forgotten once the cluster has run for the rest of the time.
 */
public class OutageRequestsProcessTest {

    private static final long USER = 1, ONE = HoldMembers.ONE, REQUEST = 0x7001;
    private static final long REMEMBERED_MS = 60_000, DOWN_MS = 75_000;

    @Rule(order = 0)
    public final StartOver startOver = new StartOver();

    @Rule(order = 1)
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test(timeout = 600_000)
    public void aDepositRepeatedAfterALongOutageIsNotBookedAgain() throws Exception {
        try (HoldMembers m = new HoldMembers(tmp.getRoot().toPath())) {
            m.startAll();
            m.connectAll();
            m.genesis(REMEMBERED_MS);
            assertEquals("DEPOSITED", m.deposit(USER, CoreRestoreRig.usd(), ONE, REQUEST));
            final long money = money(m);
            assertTrue(money > 0);

            m.killAll();
            Thread.sleep(DOWN_MS);
            m.startAll();
            m.connectAll();
            Thread.sleep(2_000); // twenty times the sweep period
            assertEquals("DEPOSITED", m.deposit(USER, CoreRestoreRig.usd(), ONE, REQUEST));
            assertEquals("booked once", money, money(m));

            m.disconnect(); // a silent client loses its session
            Thread.sleep(REMEMBERED_MS + 1_000);
            m.connectAll();
            assertEquals("a new request waits for the money database", "REJECT START_CHECK",
                    m.deposit(USER, CoreRestoreRig.usd(), ONE, REQUEST));
            m.passStartCheck(0, money);
            assertEquals("DEPOSITED", m.deposit(USER, CoreRestoreRig.usd(), ONE, REQUEST));
            assertEquals("the cluster ran for the whole time: a new request", money + 1, money(m));
        }
    }

    /** The metrics are published every 500 ms: what they show now has the last command in it. */
    private static long money(final HoldMembers m) throws InterruptedException {
        Thread.sleep(2_000);
        return m.metric("core_journal_seq");
    }
}
