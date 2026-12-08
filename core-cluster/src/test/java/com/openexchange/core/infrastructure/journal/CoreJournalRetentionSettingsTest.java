// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.JournalRetention;
import com.openexchange.core.KitTestSettings;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The core's rules on the kit's journal retention settings: the money journal's required readers name
 * {@code money-projector} and the order journal's {@code oe-projector}, in every mode ({@code none} and a list without
 * the projector are refused); every setting is required (the kit's parse, no default). The environment value against
 * the {@code -D} property is a process row ({@code MembershipRefusalProcessTest}).
 */
public class CoreJournalRetentionSettingsTest {

    /** Every journal retention setting at its test value, then {@code overrides} (a null value removes the key). */
    private static Map<String, String> env(final String... overrides) {
        final Map<String, String> env = new HashMap<>();
        KitTestSettings.MEMBER.forEach((k, v) -> {
            if (k.startsWith("JOURNAL_RETENTION_")) {
                env.put(k, v);
            }
        });
        for (int i = 0; i < overrides.length; i += 2) {
            if (overrides[i + 1] == null) {
                env.remove(overrides[i]);
            } else {
                env.put(overrides[i], overrides[i + 1]);
            }
        }
        return env;
    }

    private static JournalRetention.Settings read(final Map<String, String> env) {
        return CoreJournalProfiles.retentionSettings((name, prop) -> env.get(name));
    }

    private static String refused(final Map<String, String> env) {
        return assertThrows(IllegalArgumentException.class, () -> read(env)).getMessage();
    }

    @Test
    public void theProjectorsAndMoreReadersAreAccepted() {
        final JournalRetention.Settings s = read(env("JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "oe-projector,rail",
                "JOURNAL_RETENTION_ORDER", "readers", "JOURNAL_RETENTION_MONEY", "report"));
        assertEquals(Set.of("money-projector"), s.requiredReaders(CoreJournalProfiles.MONEY_NAME));
        assertEquals(Set.of("oe-projector", "rail"), s.requiredReaders(CoreJournalProfiles.ORDER_NAME));
        assertEquals(JournalRetention.Mode.READERS, s.mode(CoreJournalProfiles.ORDER_NAME));
        assertEquals(JournalRetention.Mode.REPORT, s.mode(CoreJournalProfiles.MONEY_NAME));
    }

    @Test
    public void theMoneyJournalMustNameTheMoneyProjectorInEveryMode() {
        for (final String mode : new String[] {"off", "report", "readers"}) {
            assertEquals(mode, "JOURNAL_RETENTION_REQUIRED_READERS_MONEY=none: the money journal's required readers"
                            + " must include money-projector (the money projector)",
                    refused(env("JOURNAL_RETENTION_MONEY", mode, "JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "none")));
            assertEquals(mode, "JOURNAL_RETENTION_REQUIRED_READERS_MONEY=oe-projector,rail: the money journal's"
                            + " required readers must include money-projector (the money projector)",
                    refused(env("JOURNAL_RETENTION_MONEY", mode, "JOURNAL_RETENTION_REQUIRED_READERS_MONEY",
                            "rail,oe-projector")));
        }
    }

    @Test
    public void theOrderJournalMustNameTheOrderProjectorInEveryMode() {
        for (final String mode : new String[] {"off", "report", "readers"}) {
            assertEquals(mode, "JOURNAL_RETENTION_REQUIRED_READERS_ORDER=none: the order journal's required readers"
                            + " must include oe-projector (the order projector)",
                    refused(env("JOURNAL_RETENTION_ORDER", mode, "JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "none")));
            assertEquals(mode, "JOURNAL_RETENTION_REQUIRED_READERS_ORDER=money-projector: the order journal's"
                            + " required readers must include oe-projector (the order projector)",
                    refused(env("JOURNAL_RETENTION_ORDER", mode, "JOURNAL_RETENTION_REQUIRED_READERS_ORDER",
                            "money-projector")));
        }
    }

    @Test
    public void aNameThatOnlyLooksLikeTheProjectorIsNotIt() {
        assertTrue(refused(env("JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "money-projector-2"))
                .contains("must include money-projector"));
    }

    @Test
    public void everySettingIsRequired() {
        for (final String key : KitTestSettings.MEMBER.keySet()) {
            if (key.startsWith("JOURNAL_RETENTION_")) {
                assertTrue(key, refused(env(key, null)).startsWith(key));
            }
        }
    }

    @Test
    public void theProcessSourceReadsThePropertyWhenTheEnvironmentIsUnset() {
        // the surefire value; the environment of this JVM does not set it
        assertEquals(null, System.getenv("JOURNAL_RETENTION_STALE_MS"));
        assertEquals("3600000", CoreJournalProfiles.PROCESS.get("JOURNAL_RETENTION_STALE_MS",
                "journal.retention.stale.ms"));
    }
}
