// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.JournalRetention;
import org.junit.Test;

import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/**
 * The core's rules on the kit's journal retention settings: {@code JOURNAL_RETENTION_REQUIRED_READERS_MONEY} and
 * {@code _ORDER} may not say {@code none} (alone, in any case, or as one entry of the list), and may not be unset or
 * empty while the journal's mode is not {@code off}; everything else is the kit's parse.
 */
public class CoreJournalRetentionSettingsTest {

    private static JournalRetention.Settings read(final Map<String, String> env) {
        return CoreJournalProfiles.retentionSettings((name, prop) -> env.get(name));
    }

    private static String refused(final Map<String, String> env) {
        return assertThrows(IllegalArgumentException.class, () -> read(env)).getMessage();
    }

    @Test
    public void namedReadersAndAnUnsetListAreTheKitsParse() {
        final JournalRetention.Settings s = read(Map.of("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "money-projector",
                "JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "oe-projector,rail"));
        assertEquals(Set.of("money-projector"), s.requiredReaders(CoreJournalProfiles.MONEY_NAME));
        assertEquals(Set.of("oe-projector", "rail"), s.requiredReaders(CoreJournalProfiles.ORDER_NAME));
        assertEquals(Set.of(), read(Map.of()).requiredReaders(CoreJournalProfiles.MONEY_NAME));
    }

    @Test
    public void noneIsRefusedForTheMoneyJournal() {
        assertEquals("JOURNAL_RETENTION_REQUIRED_READERS_MONEY=none: the money journal's readers must be named (its"
                        + " projector at least); none is refused",
                refused(Map.of("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "none")));
        assertEquals("JOURNAL_RETENTION_REQUIRED_READERS_MONEY=None: the money journal's readers must be named (its"
                        + " projector at least); none is refused",
                refused(Map.of("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", " None ")));
    }

    @Test
    public void noneIsRefusedForTheOrderJournalAloneOrInTheList() {
        assertEquals("JOURNAL_RETENTION_REQUIRED_READERS_ORDER=oe-projector, NONE: the order journal's readers must be"
                        + " named (its projector at least); none is refused",
                refused(Map.of("JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "oe-projector, NONE")));
        assertEquals("JOURNAL_RETENTION_REQUIRED_READERS_ORDER=none: the order journal's readers must be named (its"
                        + " projector at least); none is refused",
                refused(Map.of("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "money-projector",
                        "JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "none")));
    }

    @Test
    public void aPruningModeWithoutRequiredReadersIsRefused() {
        assertEquals("JOURNAL_RETENTION_REQUIRED_READERS_MONEY is required with JOURNAL_RETENTION_MONEY=readers: the"
                        + " money journal is pruned only behind its required readers; name them",
                refused(Map.of("JOURNAL_RETENTION_MONEY", "readers")));
        assertEquals("JOURNAL_RETENTION_REQUIRED_READERS_ORDER is required with JOURNAL_RETENTION_ORDER=report: the"
                        + " order journal is pruned only behind its required readers; name them",
                refused(Map.of("JOURNAL_RETENTION_ORDER", "report", "JOURNAL_RETENTION_REQUIRED_READERS_ORDER", " ")));
        assertEquals("JOURNAL_RETENTION_REQUIRED_READERS_ORDER is required with JOURNAL_RETENTION_ORDER=readers: the"
                        + " order journal is pruned only behind its required readers; name them",
                refused(Map.of("JOURNAL_RETENTION_MONEY", "readers", "JOURNAL_RETENTION_REQUIRED_READERS_MONEY",
                        "money-projector", "JOURNAL_RETENTION_ORDER", "readers")));
    }

    @Test
    public void modeOffMayLeaveTheReadersUnsetAndAPruningModeTakesNamedOnes() {
        final JournalRetention.Settings off = read(Map.of("JOURNAL_RETENTION_MONEY", "off"));
        assertEquals(JournalRetention.Mode.OFF, off.mode(CoreJournalProfiles.MONEY_NAME));
        assertEquals(JournalRetention.Mode.OFF, off.mode(CoreJournalProfiles.ORDER_NAME));
        final JournalRetention.Settings on = read(Map.of("JOURNAL_RETENTION_MONEY", "readers",
                "JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "money-projector", "JOURNAL_RETENTION_ORDER", "report",
                "JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "oe-projector"));
        assertEquals(JournalRetention.Mode.READERS, on.mode(CoreJournalProfiles.MONEY_NAME));
        assertEquals(Set.of("oe-projector"), on.requiredReaders(CoreJournalProfiles.ORDER_NAME));
    }

    @Test
    public void aReaderWhoseNameOnlyContainsNoneIsAName() {
        assertEquals(Set.of("nonesuch"), read(Map.of("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "nonesuch"))
                .requiredReaders(CoreJournalProfiles.MONEY_NAME));
    }
}
