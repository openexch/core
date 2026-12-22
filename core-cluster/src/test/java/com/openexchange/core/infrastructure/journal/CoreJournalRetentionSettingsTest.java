// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.JournalReaderTool;
import com.openexchange.cluster.journal.JournalReaders;
import com.openexchange.cluster.journal.JournalRetention;
import com.openexchange.core.KitTestSettings;
import org.junit.After;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The core's rules on the kit's journal retention settings: the money journal's required readers name
 * {@code money-projector} and the order journal's {@code oe-projector}, in every mode ({@code none} and a list without
 * the projector are refused); every setting is required (the kit's parse, no default). Both projectors are declared
 * release-forbidden in code: an operator's release on one of them holds its journal instead of purging what the
 * projector has not applied, while another reader may still be released. The environment value against the
 * {@code -D} property is a process row ({@code MembershipRefusalProcessTest}).
 */
public class CoreJournalRetentionSettingsTest {

    private static final long GENESIS = 17;
    private static final long TAIL = 160;

    private File clusterDir;

    @After
    public void tearDown() {
        if (clusterDir != null) {
            org.agrona.IoUtil.delete(clusterDir, true);
        }
    }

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

    @Test
    public void bothProjectorsAreReleaseForbiddenInCodeWhateverTheEnvironmentSays() {
        for (final String mode : new String[] {"off", "report", "readers"}) {
            final JournalRetention.Settings s = read(env("JOURNAL_RETENTION_MONEY", mode, "JOURNAL_RETENTION_ORDER",
                    mode, "JOURNAL_RETENTION_REQUIRED_READERS_ORDER", "oe-projector,rail"));
            assertEquals(mode, Set.of("money-projector"),
                    s.releaseForbiddenReaders(CoreJournalProfiles.MONEY_NAME));
            assertEquals(mode, Set.of("oe-projector"), s.releaseForbiddenReaders(CoreJournalProfiles.ORDER_NAME));
        }
    }

    @Test
    public void aReleaseOnTheMoneyProjectorHoldsTheMoneyJournal() throws Exception {
        final JournalRetention.Settings s = read(env("JOURNAL_RETENTION_MONEY", "readers"));
        clusterDir = Files.createTempDirectory("core-release-forbidden-").toFile();
        tool(0, "set", "--cluster-dir", dir(), "--engine", "core", "--cluster-id", "0", "--genesis-id",
                String.valueOf(GENESIS), "--journal", "money", "--reader", "money-projector",
                "--applied-journal-seq", "50", "--source", "test");
        // before the member's first pass there is no declaration on disk: the tool writes the release, the pass holds
        tool(0, "release", "--cluster-dir", dir(), "--genesis-id", String.valueOf(GENESIS), "--journal", "money",
                "--reader", "money-projector", "--up-to-journal-seq", "120", "--reason", "test");
        JournalRetention.Evaluation e = evaluate(s, CoreJournalProfiles.MONEY_NAME);
        assertEquals(JournalRetention.State.RELEASE_FORBIDDEN, e.state);
        assertEquals(11, e.state.code());
        assertEquals("money-projector", e.subject);
        assertEquals("nothing is purged", -1, e.safeSeq);

        // with the declaration the member writes on every pass, the tool refuses the next release
        declare(s, CoreJournalProfiles.MONEY);
        tool(JournalReaderTool.EXIT_REFUSED, "release", "--cluster-dir", dir(), "--genesis-id",
                String.valueOf(GENESIS), "--journal", "money", "--reader", "money-projector", "--up-to-journal-seq",
                "130", "--reason", "test");

        // clear-release keeps what it applied: the bound is applied alone
        tool(0, "clear-release", "--cluster-dir", dir(), "--genesis-id", String.valueOf(GENESIS), "--journal",
                "money", "--reader", "money-projector", "--reason", "test");
        e = evaluate(s, CoreJournalProfiles.MONEY_NAME);
        assertEquals(JournalRetention.State.VALID, e.state);
        assertEquals(50, e.safeSeq);
    }

    @Test
    public void anotherReadersReleaseIsStillHonoured() throws Exception {
        final JournalRetention.Settings s = read(env("JOURNAL_RETENTION_MONEY", "readers",
                "JOURNAL_RETENTION_REQUIRED_READERS_MONEY", "money-projector,rail"));
        clusterDir = Files.createTempDirectory("core-release-forbidden-").toFile();
        declare(s, CoreJournalProfiles.MONEY);
        for (final String[] reader : new String[][] {{"money-projector", "150"}, {"rail", "40"}}) {
            tool(0, "set", "--cluster-dir", dir(), "--engine", "core", "--cluster-id", "0", "--genesis-id",
                    String.valueOf(GENESIS), "--journal", "money", "--reader", reader[0], "--applied-journal-seq",
                    reader[1], "--source", "test");
        }
        assertEquals(40, evaluate(s, CoreJournalProfiles.MONEY_NAME).safeSeq);
        tool(0, "release", "--cluster-dir", dir(), "--genesis-id", String.valueOf(GENESIS), "--journal", "money",
                "--reader", "rail", "--up-to-journal-seq", "100", "--reason", "test");
        final JournalRetention.Evaluation e = evaluate(s, CoreJournalProfiles.MONEY_NAME);
        assertEquals(JournalRetention.State.VALID, e.state);
        assertEquals("rail's release moves the bound", 100, e.safeSeq);
    }

    /**
     * One member pass of the money journal over an archive with no recording: it writes the engine's declaration where
     * the tool reads it, as every pass of a member does, and purges nothing.
     */
    private void declare(final JournalRetention.Settings s, final com.openexchange.cluster.journal.JournalProfile p) {
        final JournalRetention.Archive empty = new JournalRetention.Archive() {
            @Override
            public java.util.List<JournalRetention.Recording> list() {
                return java.util.List.of();
            }

            @Override
            public JournalRetention.Peek first(final JournalRetention.Recording r, final long position,
                                               final long deadlineNs) {
                throw new AssertionError("no recording");
            }

            @Override
            public JournalRetention.Peek last(final JournalRetention.Recording r, final long deadlineNs) {
                throw new AssertionError("no recording");
            }

            @Override
            public void purgeSegments(final long recordingId, final long newStartPosition) {
                throw new AssertionError("no purge");
            }

            @Override
            public void purgeRecording(final long recordingId) {
                throw new AssertionError("no purge");
            }
        };
        new JournalRetention(p, clusterDir, JournalReaders.ENGINE_CORE, 0, s.mode(p.journal()),
                s.requiredReaders(p.journal()), s.releaseForbiddenReaders(p.journal()), s.alarmBytes(), s.staleMs(),
                s.pollMs(),
                org.agrona.concurrent.SystemNanoClock.INSTANCE, line -> { }, line -> { })
                .pass(empty, GENESIS, JournalRetention.OffBox.NONE, 1L, System.nanoTime() + 10_000_000_000L);
        assertEquals(s.releaseForbiddenReaders(p.journal()),
                JournalReaders.readReleaseForbidden(clusterDir, p.journal()).readers());
    }

    private String dir() {
        return clusterDir.getAbsolutePath();
    }

    private JournalRetention.Evaluation evaluate(final JournalRetention.Settings s, final String journal)
            throws Exception {
        return JournalRetention.evaluate(s.mode(journal), journal, JournalReaders.ENGINE_CORE, 0, GENESIS,
                JournalReaders.list(clusterDir, journal), s.requiredReaders(journal), s.releaseForbiddenReaders(journal),
                true, new JournalRetention.TailKnown(TAIL), JournalRetention.OffBox.NONE);
    }

    private static void tool(final int expected, final String... args) {
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final int exit = JournalReaderTool.run(args, new PrintStream(new ByteArrayOutputStream()),
                new PrintStream(err), () -> 1_764_000_000_000L);
        assertEquals(String.join(" ", args) + ": " + err, expected, exit);
    }
}
