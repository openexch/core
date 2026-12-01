// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.order.UserRisk;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The per-user rate windows (one second, one minute of log time) on milliseconds and on microseconds. With 2 orders
 * per second and 4 per minute: the third create inside the same second is RATE_LIMIT, the next second admits again,
 * the fifth create inside the minute is RATE_LIMIT, the next minute admits again. The bucket numbers are equal on both
 * units. On microseconds a raw {@code / 1_000L} bucket would be one millisecond wide.
 */
@RunWith(Parameterized.class)
public class UserRiskWindowUnitTest {

    private static final long T0 = 1_700_000_080_000L; // a whole second, 20 s before a whole minute

    @Parameterized.Parameters(name = "{0}")
    public static Object[][] units() {
        return UnitRows.parameters();
    }

    private final UnitRows unit;

    public UserRiskWindowUnitTest(final UnitRows unit) {
        this.unit = unit;
    }

    private static String create(final int corr) {
        return "CREATE u=1 market=1 side=0 type=0 px=100.0 qty=1.0 rid=" + corr + " corr=" + corr;
    }

    private void assertAccepted(final CoreScenarioRunner r, final int corr, final String row) {
        final String ack = UnitRows.last(r, "corr=" + corr + " ", unit + " " + row);
        assertTrue(unit + " " + row + ": accepted expected: " + ack, ack.startsWith("ORDERACK") && ack.contains("dup=0"));
    }

    private void assertRateLimited(final CoreScenarioRunner r, final int corr, final String row) {
        final String reject = UnitRows.last(r, "corr=" + corr + " ", unit + " " + row);
        assertTrue(unit + " " + row + ": RATE_LIMIT expected: " + reject, reject.startsWith("ORDERREJECT")
                && reject.contains("reason=RATE_LIMIT"));
    }

    @Test
    public void theSecondAndTheMinuteWindowsAreOneSecondAndOneMinuteOfLogTime() {
        final List<String> lines = new ArrayList<>();
        lines.add("CLOCK " + T0);
        lines.add("V3GENESIS behavior=4");
        lines.add("GATE market=0 open=1");
        lines.add("RISKCFG market=1 ver=1 perSec=2 perMin=4");
        lines.add("DEPOSIT u=1 asset=0 amt=100000.0");
        lines.add(create(1));
        lines.add(create(2));
        lines.add("TICK 999");
        lines.add(create(3)); // same second: RATE_LIMIT
        lines.add("TICK 1");
        lines.add(create(4)); // next second
        lines.add(create(5)); // fourth in the minute
        lines.add("TICK 1000");
        lines.add(create(6)); // fifth in the minute: RATE_LIMIT
        final CoreScenarioRunner r = unit.run(lines);
        assertAccepted(r, 1, "first in the second");
        assertAccepted(r, 2, "second in the second");
        assertRateLimited(r, 3, "third in the same second (999 ms later)");
        assertAccepted(r, 4, "first in the next second");
        assertAccepted(r, 5, "fourth in the minute");
        assertRateLimited(r, 6, "fifth in the same minute");
        final UserRisk u = r.engine().orders().user(1);
        assertEquals(unit + ": the second bucket is the epoch second", (T0 + 2_000) / 1_000, u.secBucket);
        assertEquals(unit + ": the minute bucket is the epoch minute", (T0 + 2_000) / 60_000, u.minBucket);

        final List<String> later = new ArrayList<>(lines);
        later.add("TICK 18000"); // T0 + 20 s: the next whole minute
        later.add(create(7));
        final CoreScenarioRunner next = unit.run(later);
        assertAccepted(next, 7, "first in the next minute");
        assertEquals(unit + ": the next minute's bucket", (T0 + 20_000) / 60_000, next.engine().orders().user(1).minBucket);
    }
}
