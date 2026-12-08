// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.JournalRetention;
import org.junit.Test;

import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/**
 * The core's rule on the kit's journal retention settings: {@code JOURNAL_RETENTION_REQUIRED_READERS_MONEY} and
 * {@code _ORDER} may not say {@code none} (alone, in any case, or as one entry of the list); everything else is the
 * kit's parse.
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
    public void aReaderWhoseNameOnlyContainsNoneIsAName() {
        assertEquals(Set.of("nonesuch"), read(Map.of("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "nonesuch"))
                .requiredReaders(CoreJournalProfiles.MONEY_NAME));
    }
}
