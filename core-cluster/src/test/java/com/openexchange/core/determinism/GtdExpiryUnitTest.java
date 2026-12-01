// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.order.CoreOrder;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A client's GTD instant ({@code expiresAtMs}, epoch ms) on milliseconds and on microseconds: converted once at the
 * create, compared with log time and indexed in cluster units. An order expiring 5 s ahead is accepted and expires at
 * exactly 5 s; one at or before now is EXPIRED; one too far for the clock saturates to "never". On microseconds an
 * unconverted instant would be 1000 times in the past: every GTD create EXPIRED.
 */
@RunWith(Parameterized.class)
public class GtdExpiryUnitTest {

    private static final long T0 = 1_700_000_000_000L;
    private static final long EXP = T0 + 5_000;

    @Parameterized.Parameters(name = "{0}")
    public static Object[][] units() {
        return UnitRows.parameters();
    }

    private final UnitRows unit;

    public GtdExpiryUnitTest(final UnitRows unit) {
        this.unit = unit;
    }

    private static List<String> created(final long exp) {
        final List<String> lines = new ArrayList<>();
        lines.add("CLOCK " + T0);
        lines.add("V3GENESIS");
        lines.add("GATE market=0 open=1");
        lines.add("DEPOSIT u=1 asset=0 amt=1000.0");
        lines.add("CREATE u=1 market=1 side=0 type=0 px=100.0 qty=1.0 tif=3 exp=" + exp + " rid=1 corr=1");
        lines.add("MEOUTCOME order=1 kind=0 attempt=0 result=0 leg=101 seq=2 jseq=2 epoch=24301");
        return lines;
    }

    @Test
    public void aGtdOrderExpiresAtItsInstant() {
        final CoreScenarioRunner open = unit.run(created(EXP));
        final String ack = UnitRows.last(open, "corr=1 ", unit + " create");
        assertTrue(unit + ": GTD 5 s ahead accepted: " + ack, ack.startsWith("ORDERACK") && ack.contains("dup=0"));
        final CoreOrder o = open.engine().orders().orders().get(1);
        assertEquals(unit + ": the instant in cluster units", EXP * unit.scale, o.expiresAtMs);

        final List<String> early = created(EXP);
        early.add("TICK 4999");
        assertFalse(unit + ": expired before its instant",
                unit.run(early).engine().orders().orders().get(1).has(CoreOrder.F_EXPIRY_REQUESTED));

        final List<String> due = created(EXP);
        due.add("TICK 5000");
        assertTrue(unit + ": not expired at its instant",
                unit.run(due).engine().orders().orders().get(1).has(CoreOrder.F_EXPIRY_REQUESTED));
    }

    @Test
    public void aGtdInstantAtNowIsExpiredAndOneTooFarIsNever() {
        final CoreScenarioRunner now = unit.run(created(T0));
        final String reject = UnitRows.last(now, "corr=1 ", unit + " create at now");
        assertTrue(unit + ": GTD at now EXPIRED: " + reject, reject.startsWith("ORDERREJECT") && reject.contains("reason=EXPIRED")
                && reject.contains("detail=" + T0)); // the client's value, as sent

        final CoreScenarioRunner far = unit.run(created(Long.MAX_VALUE / 10));
        final String ack = UnitRows.last(far, "corr=1 ", unit + " create far ahead");
        assertTrue(unit + ": GTD far ahead accepted: " + ack, ack.startsWith("ORDERACK") && ack.contains("dup=0"));
        assertEquals(unit + ": an instant too far for the clock is never (saturated)",
                unit.time.fromEpochMillis(Long.MAX_VALUE / 10), far.engine().orders().orders().get(1).expiresAtMs);
    }
}
