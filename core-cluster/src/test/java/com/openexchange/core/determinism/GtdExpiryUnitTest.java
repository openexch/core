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
 * A client's GTD instant ({@code expiresAtUs}, sent in cluster units: epoch microseconds in production) on
 * milliseconds and on microseconds: compared with log time, indexed, stored and published exactly as sent, never
 * converted. An order expiring 5 s ahead is accepted and expires at exactly 5 s; one at or before now is EXPIRED and the
 * reject's detail is the instant as sent; one far ahead, close to the top of the range, reads back as itself in the
 * order and in the OrderSnapshotBatch reply, not as a saturated Long.MAX_VALUE.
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
        assertEquals(unit + ": the instant in cluster units", EXP * unit.scale, o.expiresAtUs);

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
    public void aGtdInstantAtNowIsExpiredWithTheInstantAsSentInTheDetail() {
        final CoreScenarioRunner now = unit.run(created(T0));
        final String reject = UnitRows.last(now, "corr=1 ", unit + " create at now");
        assertTrue(unit + ": GTD at now EXPIRED: " + reject, reject.startsWith("ORDERREJECT")
                && reject.contains("reason=EXPIRED") && reject.endsWith(" detail=" + T0 * unit.scale));
    }

    /** Far ahead: 9e18 cluster units on microseconds (about the year 2255), below Long.MAX_VALUE. */
    @Test
    public void aGtdInstantFarAheadReadsBackAsSentNotSaturated() {
        final long far = 9_000_000_000_000_000L / 1_000L; // scenario ms; times 1000 on microseconds
        final List<String> lines = created(far);
        lines.add("ORDERSNAP u=1 corr=2");
        final CoreScenarioRunner r = CoreScenarioRunner.newRunner(unit.time, unit.scale);
        final WireCapture wire = r.captureWire();
        r.execAll(lines);
        final String ack = UnitRows.last(r, "corr=1 ", unit + " create far ahead");
        assertTrue(unit + ": GTD far ahead accepted: " + ack, ack.startsWith("ORDERACK") && ack.contains("dup=0"));
        final long sent = far * unit.scale;
        assertTrue("below the top of the range", sent < Long.MAX_VALUE);
        assertEquals(unit + ": the order holds the instant as sent", sent,
                r.engine().orders().orders().get(1).expiresAtUs);
        final List<Long> published = new ArrayList<>();
        for (final byte[] frame : wire.egress) {
            final org.agrona.concurrent.UnsafeBuffer b = new org.agrona.concurrent.UnsafeBuffer(frame);
            final com.openexchange.core.infrastructure.generated.MessageHeaderDecoder h =
                    new com.openexchange.core.infrastructure.generated.MessageHeaderDecoder().wrap(b, 0);
            if (h.templateId() == com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder.TEMPLATE_ID) {
                final com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder d =
                        new com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder().wrapAndApplyHeader(
                                b, 0, h);
                d.orders().forEach(o -> published.add(o.expiresAtUs()));
            }
        }
        assertEquals(unit + ": the snapshot reply publishes the instant as sent", List.of(sent), published);
    }
}
