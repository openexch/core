// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.OrderEngine;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The replace window (10 s of log time, {@link OrderEngine#REPLACE_DEADLINE_MS}) on milliseconds and on microseconds:
 * an amend opens it at {@code now + 10 s}; it fires (observability only, counted) exactly 10 s later, not a
 * millisecond earlier, and re-arms 10 s past its deadline while the window stays open. On microseconds a raw
 * {@code REPLACE_DEADLINE_MS} would be a 10 ms window.
 */
@RunWith(Parameterized.class)
public class ReplaceWindowUnitTest {

    private static final long T0 = 1_700_000_000_000L;

    @Parameterized.Parameters(name = "{0}")
    public static Object[][] units() {
        return UnitRows.parameters();
    }

    private final UnitRows unit;

    public ReplaceWindowUnitTest(final UnitRows unit) {
        this.unit = unit;
    }

    private List<String> amended() {
        final List<String> lines = new ArrayList<>();
        lines.add("CLOCK " + T0);
        lines.add("V3GENESIS");
        lines.add("GATE market=0 open=1");
        lines.add("DEPOSIT u=1 asset=0 amt=250.0");
        lines.add("CREATE u=1 market=1 side=0 type=0 px=100.0 qty=2.0 rid=1");
        lines.add("MEOUTCOME order=1 kind=0 attempt=0 result=0 leg=101 seq=2 jseq=2 epoch=24301");
        lines.add("AMEND u=1 order=1 qty=1.5 rid=3 corr=1"); // the window opens at T0
        return lines;
    }

    @Test
    public void theWindowIsTenSecondsOfLogTime() {
        final CoreScenarioRunner open = unit.run(amended());
        final CoreOrder o = open.engine().orders().orders().get(1);
        assertTrue(unit + ": the replace window is open", o.has(CoreOrder.F_REPLACE_PENDING));
        assertEquals(unit + ": the deadline is now + 10 s in cluster units", (T0 + OrderEngine.REPLACE_DEADLINE_MS) * unit.scale,
                o.replaceDeadlineMs);

        final List<String> early = amended();
        early.add("TICK 9999");
        assertEquals(unit + ": the replace window fired before 10 s", 0,
                unit.run(early).engine().orders().replaceSlowCount());

        final List<String> due = amended();
        due.add("TICK 10000");
        final CoreScenarioRunner fired = unit.run(due);
        assertEquals(unit + ": the replace window fires at 10 s", 1, fired.engine().orders().replaceSlowCount());
        assertEquals(unit + ": re-armed 10 s past its deadline", (T0 + 2 * OrderEngine.REPLACE_DEADLINE_MS) * unit.scale,
                fired.engine().orders().orders().get(1).replaceDeadlineMs);

        due.add("TICK 9999");
        assertEquals(unit + ": the re-armed window fired early", 1, unit.run(due).engine().orders().replaceSlowCount());
        due.add("TICK 1");
        assertEquals(unit + ": the re-armed window fires 10 s later", 2, unit.run(due).engine().orders().replaceSlowCount());
    }
}
