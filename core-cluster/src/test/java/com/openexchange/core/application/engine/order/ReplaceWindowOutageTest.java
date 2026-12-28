// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.time.DeadlineIndex;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import org.junit.Test;

import static com.openexchange.core.application.engine.feed.V3Rig.EPOCH;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Log time jumps over an outage while replaces are open: each window counts once, and no GTD order waits for them. */
public class ReplaceWindowOutageTest {

    private static final long PX = 100 * ONE;
    private static final long WINDOW_US = OrderEngine.REPLACE_DEADLINE_MS * 1_000L;
    private static final long HOUR_US = 3_600_000_000L;

    private static V3Rig withOpenReplaces(final int n) {
        final V3Rig r = V3Rig.openWithCapacity(1_000_000);
        for (long u = 1; u <= 40; u++) {
            r.deposit(u, USD, 1_000_000 * ONE);
        }
        r.tick(1, PX, PX + ONE, EPOCH);
        for (int i = 0; i < n; i++) {
            if (i % 40 == 0) {
                r.now += 1_000_000;
            }
            final long id = r.create(r.limit(1 + i % 40, 0, PX, ONE));
            assertTrue(r.ack(id, 0, 1_000 + id));
            r.now += 100;
            r.amend(1 + i % 40, id, PX - ONE, 0);
            assertTrue(r.order(id).replaceDeadlineUs > r.now);
        }
        return r;
    }

    private static long gtd(final V3Rig r, final long expiresAtUs) {
        final CreateOrderCommand c = r.limit(2, 0, PX, ONE);
        c.timeInForce = 3;
        c.expiresAtUs = expiresAtUs;
        final long id = r.create(c);
        assertEquals(expiresAtUs, r.order(id).expiresAtUs);
        r.ack(id, 0, 999);
        return id;
    }

    @Test
    public void aGtdOrderEndsInTheFirstSweepAfterAnOutage() {
        for (final long outage : new long[] {11_000_000L, HOUR_US, 8 * HOUR_US}) {
            for (final int n : new int[] {1, 100, 1_000}) {
                final String row = n + " open replaces, " + outage / 1_000_000 + " s";
                final V3Rig r = withOpenReplaces(n);
                final long id = gtd(r, r.now + outage - 1_000_000);
                final long[] armed = new long[n + 1];
                for (int i = 1; i <= n; i++) {
                    armed[i] = r.order(i).replaceDeadlineUs;
                }
                r.now += outage;
                r.engine.sweep(r.now);
                assertTrue(row, r.order(id).has(CoreOrder.F_EXPIRY_REQUESTED));
                int sweeps = 1;
                while (r.engine.sweepIsBehind()) {
                    r.engine.sweep(r.now);
                    sweeps++;
                }
                // n replaces and the order; the request TTLs have a limit of their own and are through before
                assertEquals(row, n / DeadlineIndex.MOST_ORDERS + 1, sweeps);
                assertEquals(row + ": every window counts once", n, r.engine.orders().replaceSlowCount());
                for (int i = 1; i <= n; i++) {
                    final long next = r.order(i).replaceDeadlineUs;
                    assertTrue(row, next > r.now && next <= r.now + WINDOW_US);
                    assertEquals(row + ": the same phase", 0, (next - armed[i]) % WINDOW_US);
                }
            }
        }
    }

    /** The first window end after now, not at it: a sweep exactly on a window end arms the next one. */
    @Test
    public void aSweepOnAWindowEndArmsTheNextOne() {
        for (final long late : new long[] {0, 1, WINDOW_US - 1, WINDOW_US, WINDOW_US + 1}) {
            final V3Rig r = withOpenReplaces(1);
            final long armed = r.order(1).replaceDeadlineUs;
            r.now = armed + late;
            r.engine.sweep(r.now);
            assertEquals(armed + (late / WINDOW_US + 1) * WINDOW_US, r.order(1).replaceDeadlineUs);
            assertFalse(r.engine.sweepIsBehind());
            assertEquals(1, r.engine.orders().replaceSlowCount());
        }
    }

    /** More due replaces than a sweep takes, and an engine restored in between: both go on with the same entries. */
    @Test
    public void aRestoreBetweenTwoSweepsChangesNothing() {
        final V3Rig a = withOpenReplaces(300);
        a.now += HOUR_US;
        a.engine.sweep(a.now);
        assertTrue(a.engine.sweepIsBehind());
        final V3Rig b = a.fork();
        for (int i = 0; i < 4; i++) {
            assertEquals(a.engine.sweep(a.now), b.engine.sweep(a.now));
        }
        assertFalse(b.engine.sweepIsBehind());
        for (int i = 1; i <= 300; i++) {
            assertEquals(a.order(i).replaceDeadlineUs, b.order(i).replaceDeadlineUs);
        }
        assertEquals(300, a.engine.orders().replaceSlowCount());
    }
}
