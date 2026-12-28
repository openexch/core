// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.testkit.RecordedLog;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * After a journal was cut, the member compares what is left of it with the state it loads, on every way a state is
 * loaded and before it replays anything. The state is above the journal here: the member stops with 78, at every start,
 * until its state is one the journal reaches.
 */
public class JournalCutClusterTest {

    private enum Way { FULL, EQUAL, SKIP }

    private static File archiveDir(final StubStory s) {
        return s.m.cfg.archiveContext().archiveDir();
    }

    private static Path mark(final StubStory s, final String journal) {
        return archiveDir(s).toPath().resolve("oe-journal-cut").resolve(journal + ".cut");
    }

    private static void cutLeaving(final StubStory s, final String journal, final long lastRecord) throws Exception {
        Files.createDirectories(mark(s, journal).getParent());
        Files.writeString(mark(s, journal), "recording=9\nposition=4096\nbytes=96\nlast_record=" + lastRecord + "\nend\n");
    }

    private static void journalsBelowTheState(final int port, final Way way) throws Exception {
        try (StubStory s = new StubStory(port, "journal-cut-" + way, way == Way.FULL ? StubStory.off()
                : StubStory.shadow()); MoneyJournalRestoreClusterTest.Wiring w = new MoneyJournalRestoreClusterTest.Wiring(s)) {
            final List<String> refusals = w.refusals;
            final java.util.function.Consumer<ShadowClusterRig.Member> writer = s.m.beforeContainer;
            s.m.beforeContainer = m -> {
                ServiceProbe.journalCuts(m.service, m.cfg.archiveContext().archiveDir());
                writer.accept(m);
            };
            s.start(true);
            s.rig.armMoneyJournal(s.admin);
            final OrderJournalRestoreClusterTest.Orders orders = new OrderJournalRestoreClusterTest.Orders(s);
            orders.open();
            orders.place(5);
            final long p = s.snapshot();
            if (way == Way.EQUAL) {
                s.produce(s.log(), p);
            } else if (way == Way.SKIP) {
                orders.place(5);
                s.deposits(5);
                final RecordedLog log = s.log();
                final long above = log.positions()[log.positions().length - 1];
                assertTrue(above > p);
                s.produce(log, above);
            }
            final long money = s.m.service.engine().getJournalSeq();
            final long order = s.m.service.engine().getEventSeq();
            assertTrue(money > 1 && order > 1);
            MoneyJournalRestoreClusterTest.awaitRecorded(s); // a SKIP needs a journal that reaches the image
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();

            for (final String journal : new String[] {"money", "order"}) {
                final long state = "money".equals(journal) ? money : order;
                cutLeaving(s, journal, state - 1);
                for (int start = 0; start < 2; start++) {
                    refusals.clear();
                    s.restart();
                    s.rig.await(() -> !refusals.isEmpty(), 60_000, () -> "no refusal: " + s.rig.errTee.lines);
                    assertEquals("not the exit that is restarted", List.of(), s.m.halts);
                    final String line = StubStory.line(s.rig.errTee.lines, "FATAL JOURNAL CUT BELOW THE STATE");
                    assertNotNull(s.rig.errTee.lines.toString(), line);
                    assertTrue(line, line.contains("this member's " + journal + " journal") && line.contains(
                            "holds records up to " + (state - 1) + " ") && line.contains("at record " + state + ":")
                            && line.contains("What to do"));
                    assertTrue("the next start compares again", Files.exists(mark(s, journal)));
                    w.stopWriter();
                    s.kill();
                }
                cutLeaving(s, journal, state); // control: it reaches the state
                refusals.clear();
                s.restart();
                s.awaitReady();
                assertEquals(List.of(), refusals);
                if (way != Way.FULL) {
                    assertTrue(s.pathLine(), s.pathLine().contains("path=" + way));
                }
                assertFalse("compared", Files.exists(mark(s, journal)));
                s.rig.forgetAll();
                w.stopWriter();
                s.kill();
            }
        }
    }

    @Test(timeout = 300_000)
    public void aFullImageAboveACutJournalIsRefused() throws Exception {
        journalsBelowTheState(27_600, Way.FULL);
    }

    @Test(timeout = 300_000)
    public void anEqualShadowAboveACutJournalIsRefused() throws Exception {
        journalsBelowTheState(27_700, Way.EQUAL);
    }

    @Test(timeout = 300_000)
    public void aShadowAboveTheSnapshotAndACutJournalIsRefused() throws Exception {
        journalsBelowTheState(27_800, Way.SKIP);
    }

    /**
     * Without a snapshot the replay writes every record again. The mark goes at that start: left behind, it would stop
     * the member at the next one, whose state is above the records the cut had left.
     */
    @Test(timeout = 300_000)
    public void aStartWithoutASnapshotClearsTheMark() throws Exception {
        try (StubStory s = new StubStory(27_900, "journal-cut-none", StubStory.off());
             MoneyJournalRestoreClusterTest.Wiring w = new MoneyJournalRestoreClusterTest.Wiring(s)) {
            final java.util.function.Consumer<ShadowClusterRig.Member> writer = s.m.beforeContainer;
            s.m.beforeContainer = m -> {
                ServiceProbe.journalCuts(m.service, m.cfg.archiveContext().archiveDir());
                writer.accept(m);
            };
            s.start(true);
            s.rig.armMoneyJournal(s.admin);
            s.deposits(5);
            assertTrue(s.m.service.engine().getJournalSeq() > 1);
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            cutLeaving(s, "money", 1);
            s.restart();
            s.awaitReady();
            assertFalse("compared", Files.exists(mark(s, "money")));

            s.snapshot();
            MoneyJournalRestoreClusterTest.awaitRecorded(s);
            s.rig.forgetAll();
            w.stopWriter();
            s.kill();
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
        }
    }
}
