// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The fork timeout watchdog of {@link ForkDiagnosticsListener}: when it fires and what it prints. */
public class ForkDiagnosticsListenerTest {

    @Test
    public void theWatchdogFiresAMarginBeforeTheForkTimeout() {
        // 1800 s: a 60 s margin, measured from the fork's start
        assertEquals(1_740_000 - 5_000, ForkDiagnosticsListener.watchdogDelayMs(1800, 5_000));
        // a short timeout: a tenth of it as the margin
        assertEquals(90_000, ForkDiagnosticsListener.watchdogDelayMs(100, 0));
        // already past the point: fire now
        assertEquals(0, ForkDiagnosticsListener.watchdogDelayMs(100, 200_000));
    }

    @Test
    public void theReportNamesTheClassAndDumpsEveryThreadsStack() {
        final Thread me = Thread.currentThread();
        final String report = ForkDiagnosticsListener.timeoutReport("com.example.SlowTest", 4242, 1745, 1800,
                Map.of(me, me.getStackTrace()));
        assertTrue(report, report.startsWith("[ci-diagnostics] FORK TIMEOUT: com.example.SlowTest still running in"
                + " fork 4242 after 1745 s of the 1800 s surefire allows one test class"));
        assertTrue(report, report.contains("\"" + me.getName() + "\""));
        assertTrue(report, report.contains("theReportNamesTheClassAndDumpsEveryThreadsStack"));
        assertTrue(report, report.endsWith("end of the fork timeout report of com.example.SlowTest\n"));
    }
}
