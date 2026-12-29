// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.journal.MoneyJournalTail;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail.Holes;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail.Range;
import org.junit.Test;

import java.io.File;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Which holes of a member's money journal refuse its start, and what the setting that accepts one is worth. */
public class MoneyJournalRestoreRuleTest {

    private static final File DIR = new File("/state/cluster");

    /** A journal of 1..50 and 71..{@code newest} against the restored {@code seq}. */
    private static MoneyJournalRestoreRule.Outcome check(final long newest, final long seq, final String accepted) {
        final Holes holes = newest <= 50 ? new Holes(1, newest, List.of())
                : new Holes(1, newest, List.of(new Range(51, 70)));
        return check(new MoneyJournalTail.Known(newest, 2, 0), holes, seq, accepted);
    }

    private static MoneyJournalRestoreRule.Outcome check(final MoneyJournalTail.Result tail, final Holes holes,
                                                         final long seq, final String accepted) {
        return MoneyJournalRestoreRule.check(tail, () -> {
            if (holes == null) {
                throw new IllegalStateException("unreadable");
            }
            return holes;
        }, seq, "full image", MoneyJournalRestoreRule.parseAccepted(accepted), () -> "OLDER.");
    }

    private static String refused(final org.junit.function.ThrowingRunnable start) {
        return assertThrows(MoneyJournalRestoreRule.Refused.class, start).getMessage();
    }

    @Test
    public void onlyTheExactHoleIsAccepted() {
        final String unset = refused(() -> check(50, 70, null));
        assertTrue(unset, unset.contains("(50, 70]") && unset.contains("MONEY_JOURNAL_ACCEPT_HOLE=51-70 on this member"));
        assertTrue("the way that loses nothing comes first: " + unset, unset.indexOf("(1) go back") < unset.indexOf("OLDER.")
                && unset.indexOf("OLDER.") < unset.indexOf("(2) Reseed")
                && unset.indexOf("(2) Reseed") < unset.indexOf("(3) Only when"));
        for (final String wrong : List.of("50-70", "51-69", "51-71", "52-70", "1-70")) {
            final String line = refused(() -> check(50, 70, wrong));
            assertTrue(line, line.contains("MONEY_JOURNAL_ACCEPT_HOLE=" + wrong + " is not this hole"));
        }
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 20), check(50, 70, "51-70"));
        final String later = refused(() -> check(50, 71, "51-70"));
        assertTrue("another restored state is another hole: " + later, later.contains("(50, 71]"));
    }

    @Test
    public void aHoleInTheMiddleIsCountedWithTheSettingAndWithoutIt() {
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 20), check(90, 80, "51-70"));
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 20), check(90, 80, null));
        final String other = refused(() -> check(90, 80, "51-69"));
        assertTrue(other, other.contains("NOT FOUND") && other.contains("lacks [51-70]"));
        final String next = refused(() -> check(90, 100, "51-70"));
        assertTrue("a second hole needs its own word: " + next, next.contains("(90, 100]"));
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 30), check(90, 100, "91-100"));
    }

    @Test
    public void aSettingWithoutAHoleRefuses() {
        assertTrue(refused(() -> check(50, 50, "51-70")).contains("has no hole"));
        assertTrue(refused(() -> check(new MoneyJournalTail.NoJournal(0), null, 70, "51-70")).contains("NOT FOUND"));
        assertTrue(refused(() -> MoneyJournalRestoreRule.checkWithoutRestore(new Range(51, 70))).contains("NOT FOUND"));
        MoneyJournalRestoreRule.checkWithoutRestore(null);
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 0), check(50, 50, null));
    }

    /** An empty newest recording says from which record on this member was to write. */
    @Test
    public void anEmptyRecordingAtOrBelowTheStateIsAHole() {
        final String unset = refused(() -> check(new MoneyJournalTail.NoJournal(3, 1), null, 70, null));
        assertTrue(unset, unset.contains("(0, 70]") && unset.contains("empty") && unset.contains("=1-70 on this member"));
        assertTrue(refused(() -> check(new MoneyJournalTail.NoJournal(3, 70), null, 70, null)).contains("(69, 70]"));
        assertTrue(refused(() -> check(new MoneyJournalTail.NoJournal(3, 1), null, 70, "51-70")).contains("not this hole"));
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 70),
                check(new MoneyJournalTail.NoJournal(3, 1), new Holes(0, 0, List.of()), 70, "1-70"));
        // a member that only ever started from an image opened its journal above it
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 0),
                check(new MoneyJournalTail.NoJournal(1, 71), null, 70, null));
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 0),
                check(new MoneyJournalTail.NoJournal(0), null, 70, null));
    }

    @Test
    public void aHoleThatRetentionRemovedRefusesNothing() {
        assertEquals(new MoneyJournalRestoreRule.Outcome(true, 0),
                check(new MoneyJournalTail.Known(90, 1, 0), new Holes(71, 90, List.of()), 80, "51-70"));
    }

    @Test
    public void whatCannotBeReadIsSaidAndProvesNothing() {
        assertEquals(new MoneyJournalRestoreRule.Outcome(false, -1),
                check(new MoneyJournalTail.Unknown("closed"), null, 70, "51-70"));
        assertEquals(new MoneyJournalRestoreRule.Outcome(false, -1),
                check(new MoneyJournalTail.Known(90, 1, 0), null, 80, null));
    }

    @Test
    public void theSettingIsTwoNumbersOrRefused() {
        assertNull(MoneyJournalRestoreRule.parseAccepted(null));
        assertEquals(new Range(7, 7), MoneyJournalRestoreRule.parseAccepted("7-7"));
        for (final String bad : List.of("", "51", "51-", "-70", "70-51", "0-70", "51-70 ", "051-70", "51..70", "all")) {
            assertThrows(bad, IllegalArgumentException.class, () -> MoneyJournalRestoreRule.parseAccepted(bad));
        }
    }

    @Test
    public void anOlderStateIsOfferedOnlyWhenTheLogHoldsEverythingSinceIt() {
        final String older = MoneyJournalRestoreRule.olderState(DIR, 100, 900, 800, List.of(50L, 300L));
        assertTrue(older, older.startsWith("possible here") && older.contains("older snapshots at [300]")
                && older.contains("ClusterTool /state/cluster invalidate-latest-snapshot"));
        assertTrue(MoneyJournalRestoreRule.olderState(DIR, 0, 900, 800, List.of()).contains("replays the whole log"));
        assertTrue(MoneyJournalRestoreRule.olderState(DIR, 100, 900, 800, List.of(50L)).startsWith("not possible"));
        final String lost = MoneyJournalRestoreRule.olderState(DIR, 0, 799, 800, List.of(300L));
        assertTrue("the snapshot holds what the log lost: " + lost, lost.contains("never invalidate"));
    }
}
