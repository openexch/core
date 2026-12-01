// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The requestId TTL across long gaps of log time, on milliseconds and on microseconds. A retry of the same requestId
 * gets the stored decision after 2 s and after 14 min (no second order, no hold or balance change), and is a new
 * request once the TTL (15 min, named in ms on the limits record) has passed and the sweep ran. On microseconds an
 * unconverted ms TTL would expire the request after 0.9 s: the 2 s and 14 min rows would apply the retry twice.
 */
@RunWith(Parameterized.class)
public class RequestIdLongGapTest {

    private static final long T0 = 1_700_000_000_000L;
    private static final String CREATE = "CREATE u=1 market=1 side=0 type=0 px=100.0 qty=1.0 rid=7 corr=";

    @Parameterized.Parameters(name = "{0}")
    public static Object[][] units() {
        return UnitRows.parameters();
    }

    private final UnitRows unit;

    public RequestIdLongGapTest(final UnitRows unit) {
        this.unit = unit;
    }

    private static List<String> genesis() {
        final List<String> lines = new ArrayList<>();
        lines.add("CLOCK " + T0);
        lines.add("V3GENESIS behavior=4");
        lines.add("GATE market=0 open=1");
        lines.add("DEPOSIT u=1 asset=0 amt=100000.0");
        lines.add("DEPOSIT u=2 asset=1 amt=10.0");
        return lines;
    }

    /** The TTL in ms as the limits record holds it after the genesis. */
    private long ttlMs() {
        final CoreEngine e = unit.run(genesis()).engine();
        return e.limits().requestTtlMs();
    }

    private void createRow(final long gapMs, final String row, final boolean stored) {
        final List<String> lines = genesis();
        lines.add(CREATE + 1);
        lines.add("TICK " + gapMs);
        lines.add(CREATE + 2);
        final CoreScenarioRunner r = unit.run(lines);
        final String first = UnitRows.last(r, "ORDERACK corr=1 ", unit + " " + row);
        assertTrue(unit + " " + row + ": the first create is accepted: " + first, first.contains("order=1 ") && first.contains("dup=0"));
        final String retry = UnitRows.last(r, "ORDERACK corr=2 ", unit + " " + row);
        final long locked = r.engine().account(1).locked(Asset.USD.id());
        if (stored) {
            assertTrue(unit + " " + row + ": new request at " + row + " (the stored decision expected): " + retry,
                    retry.contains("order=1 ") && retry.contains("dup=1"));
            assertEquals(unit + " " + row + ": one order", 1, r.engine().orders().orders().size());
            assertEquals(unit + " " + row + ": the hold unchanged", FixedPoint.fromDouble(100.0), locked);
        } else {
            assertTrue(unit + " " + row + ": the stored decision after the TTL (a new request expected): " + retry,
                    retry.contains("order=2 ") && retry.contains("dup=0"));
            assertEquals(unit + " " + row + ": two orders", 2, r.engine().orders().orders().size());
            assertEquals(unit + " " + row + ": two holds", FixedPoint.fromDouble(200.0), locked);
        }
    }

    @Test
    public void aCreateRetriedAfterTwoSecondsGetsTheStoredDecision() {
        createRow(2_000, "2 s", true);
    }

    @Test
    public void aCreateRetriedAfterFourteenMinutesGetsTheStoredDecision() {
        createRow(14 * 60_000, "14 min", true);
    }

    @Test
    public void aCreateRetriedAfterTheTtlIsANewRequest() {
        final long ttl = ttlMs();
        assertEquals("the genesis TTL (named in ms, never scaled)", 900_000L, ttl);
        createRow(ttl + 1, "TTL + 1 ms", false);
    }

    /** Deposit then withdraw, each retried after {@code gapMs}; the balance moves once when stored, twice when new. */
    private void moneyRow(final long gapMs, final String row, final boolean stored) {
        final List<String> lines = genesis();
        lines.add("DEPOSIT u=3 asset=0 amt=10.0 rid=11 corr=31");
        lines.add("TICK " + gapMs);
        lines.add("DEPOSIT u=3 asset=0 amt=10.0 rid=11 corr=32");
        lines.add("WITHDRAW u=3 asset=0 amt=4.0 rid=12 corr=41");
        lines.add("TICK " + gapMs);
        lines.add("WITHDRAW u=3 asset=0 amt=4.0 rid=12 corr=42");
        final CoreScenarioRunner r = unit.run(lines);
        final String deposit = UnitRows.last(r, "DEPOSITACK corr=32 ", unit + " " + row);
        final String withdraw = UnitRows.last(r, "WITHDRAWACK corr=42 ", unit + " " + row);
        final long available = r.engine().account(3).available(Asset.USD.id());
        if (stored) {
            assertTrue(unit + " " + row + ": new deposit at " + row + ": " + deposit, deposit.endsWith(" dup=1"));
            assertTrue(unit + " " + row + ": new withdrawal at " + row + ": " + withdraw, withdraw.endsWith(" dup=1"));
            assertEquals(unit + " " + row + ": the balance moved once each way", FixedPoint.fromDouble(6.0), available);
        } else {
            assertFalse(unit + " " + row + ": a stored deposit after the TTL: " + deposit, deposit.endsWith(" dup=1"));
            assertFalse(unit + " " + row + ": a stored withdrawal after the TTL: " + withdraw, withdraw.endsWith(" dup=1"));
            assertEquals(unit + " " + row + ": the balance moved twice each way", FixedPoint.fromDouble(12.0), available);
        }
    }

    @Test
    public void depositAndWithdrawRetriedAfterTwoSecondsGetTheStoredDecision() {
        moneyRow(2_000, "2 s", true);
    }

    @Test
    public void depositAndWithdrawRetriedAfterFourteenMinutesGetTheStoredDecision() {
        moneyRow(14 * 60_000, "14 min", true);
    }

    @Test
    public void depositAndWithdrawRetriedAfterTheTtlAreNewRequests() {
        moneyRow(ttlMs() + 1, "TTL + 1 ms", false);
    }
}
