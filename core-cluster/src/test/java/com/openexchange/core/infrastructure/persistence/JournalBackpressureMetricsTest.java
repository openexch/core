// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.journal.MoneyJournal;
import org.junit.Test;

import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Both journals' full-ring counters are on {@code /metrics}, by the exact names monitoring collects. */
public class JournalBackpressureMetricsTest {

    @Test(timeout = 30_000)
    public void aMoneyRecordThatFoundTheRingFullIsCounted() throws Exception {
        final ServiceEgressRig rig = new ServiceEgressRig();
        final MoneyJournal journal = new MoneyJournal(4096);
        rig.service.setMoneyJournal(journal);
        assertEquals(0L, rig.series("core_money_journal_backpressure_events"));
        final Thread service = new Thread(() -> {
            for (long seq = 1; seq <= 100; seq++) {
                journal.onDeposit(seq, 1, 0, 5, 5, 1_000, 64, 0, seq);
            }
        }, "service");
        service.setDaemon(true);
        service.start();
        while (journal.backpressureEvents() == 0) {
            Thread.sleep(1);
        }
        Thread.sleep(20);
        assertTrue("records wait for an archive that is not there: " + rig.metrics(), Pattern.compile(
                "(?m)^core_money_journal_recording_stalled_seconds [0-9.]*[1-9]").matcher(rig.metrics()).find());
        assertEquals("one record waits", 1L, rig.series("core_money_journal_backpressure_events"));
        while (service.isAlive()) {
            journal.ringBuffer().read((type, buffer, index, length) -> { });
            service.join(1);
        }
        assertFalse(service.isAlive());
        assertEquals("a member without an order journal reads 0", 0L,
                rig.series("core_order_journal_backpressure_events"));
    }
}
