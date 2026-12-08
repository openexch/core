// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * An invalid or missing setting on the real entry point ({@code ProjectorMain} in a child JVM) exits 78 (a refused
 * setting, which the units never restart) with the one line naming it, before any driver, pool or Postgres connection
 * exists; an unreadable password file is the state of the host, exit 1.
 */
public class ProjectorSettingRefusalProcessTest {

    /** Every required setting, valid (nothing listens at the endpoint or the database): each row breaks one. */
    private static java.util.Map<String, String> valid() {
        final java.util.Map<String, String> e = new java.util.HashMap<>(ProjectorProcesses.KIT);
        e.put("PROJECTOR_CORE_JOURNAL_ARCHIVES", "localhost:1");
        e.put("PROJECTOR_CORE_ARCHIVE_CONTROL_STREAM_ID", "10");
        e.put("PROJECTOR_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:1/core");
        e.put("PROJECTOR_POSTGRES_USER", "core");
        e.put("PROJECTOR_METRICS_PORT", "0");
        e.put("PROJECTOR_LOCAL_HOST", "localhost");
        e.put(ProjectorConfig.GENESIS_ID_ENV, "1");
        return e;
    }

    /** {@link #valid} with {@code key} set to {@code value}, or removed when {@code value} is null. */
    private static java.util.Map<String, String> with(final String key, final String value) {
        final java.util.Map<String, String> e = valid();
        if (value == null) {
            e.remove(key);
        } else {
            e.put(key, value);
        }
        return e;
    }

    private static void assertRefused(final Run r, final String line) {
        assertEquals("exit code; output=" + r.out, 78, r.exit);
        assertTrue("one line naming the setting: " + r.out, r.out.contains("[PROJECTOR] setting refused: " + line));
        assertFalse("nothing started: " + r.out, r.out.contains("[PROJECTOR] driver mode"));
    }

    @Test(timeout = 120_000)
    public void anUnsetJournalArchiveListExits78BeforeAnythingStarts() throws Exception {
        assertRefused(run(with("PROJECTOR_CORE_JOURNAL_ARCHIVES", null)), "PROJECTOR_CORE_JOURNAL_ARCHIVES is required");
    }

    @Test(timeout = 120_000)
    public void anUnsetLocalHostExits78BeforeAnythingStarts() throws Exception {
        assertRefused(run(with("PROJECTOR_LOCAL_HOST", null)), "PROJECTOR_LOCAL_HOST is required");
    }

    /** The core genesis id is required and in 1..2^63-1: unset or out of range exits 78 naming it. */
    @Test(timeout = 240_000)
    public void anUnsetOrOutOfRangeGenesisIdExits78BeforeAnythingStarts() throws Exception {
        assertRefused(run(with(ProjectorConfig.GENESIS_ID_ENV, null)), ProjectorConfig.GENESIS_ID_ENV + " is required");
        assertRefused(run(with(ProjectorConfig.GENESIS_ID_ENV, "0")),
                ProjectorConfig.GENESIS_ID_ENV + "=0 is not a genesis id");
        assertRefused(run(with(ProjectorConfig.GENESIS_ID_ENV, "g7")), ProjectorConfig.GENESIS_ID_ENV + "=g7: not an integer");
    }

    /** The connection settings that had a default have none: each one unset exits 78 naming it. */
    @Test(timeout = 240_000)
    public void anUnsetConnectionSettingExits78BeforeAnythingStarts() throws Exception {
        for (final String key : List.of("PROJECTOR_CORE_ARCHIVE_CONTROL_STREAM_ID", "PROJECTOR_POSTGRES_URL",
                "PROJECTOR_POSTGRES_USER", "PROJECTOR_METRICS_PORT")) {
            assertRefused(run(with(key, null)), key + " is required");
        }
    }

    /** The kit's lifecycle settings have no default: each one unset exits 78 naming it, before anything starts. */
    @Test(timeout = 240_000)
    public void anUnsetLifecycleSettingExits78BeforeAnythingStarts() throws Exception {
        for (final String key : ProjectorProcesses.KIT.keySet()) {
            final Run r = run(with(key, null));
            assertEquals("exit code; output=" + r.out, 78, r.exit);
            assertTrue("one line naming the setting: " + r.out, r.out.contains(
                    "[money-projector] REFUSED (exit 78): [LIFECYCLE] REFUSED " + key + " (or -D"));
            assertFalse("nothing started: " + r.out, r.out.contains("[PROJECTOR] driver mode"));
        }
    }

    /** A number that does not parse is refused as {@code <NAME>=<value>: not an integer}. */
    @Test(timeout = 240_000)
    public void aNumberThatDoesNotParseExits78NamingTheSetting() throws Exception {
        assertRefused(run(with("PROJECTOR_CORE_ARCHIVE_CONTROL_STREAM_ID", "ten")),
                "PROJECTOR_CORE_ARCHIVE_CONTROL_STREAM_ID=ten: not an integer");
        assertRefused(run(with("PROJECTOR_METRICS_PORT", "96o1")), "PROJECTOR_METRICS_PORT=96o1: not an integer");
        final java.util.Map<String, String> park = valid();
        park.put("PROJECTOR_GAP_UNFILLED_PARK_MS", "1m");
        assertRefused(run(park), "PROJECTOR_GAP_UNFILLED_PARK_MS=1m: not an integer");
    }

    @Test(timeout = 120_000)
    public void anUnreadablePasswordFileIsTheHostsStateExit1() throws Exception {
        final Run r = run(with("PROJECTOR_POSTGRES_PASSWORD_FILE", "/nonexistent/projector-pw"));
        assertEquals("exit code; output=" + r.out, 1, r.exit);
        assertTrue("names the file: " + r.out, r.out.contains(
                "Cannot read PROJECTOR_POSTGRES_PASSWORD_FILE /nonexistent/projector-pw"));
        assertFalse("nothing started: " + r.out, r.out.contains("[PROJECTOR] driver mode"));
    }

    private record Run(int exit, String out) { }

    private static Run run(final java.util.Map<String, String> env) throws Exception {
        final Path dir = Files.createTempDirectory("projector-setting-refusal-");
        final Path log = dir.resolve("out.txt");
        final ProcessBuilder pb = new ProcessBuilder(List.of(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), ProjectorMain.class.getName()))
                .directory(dir.toFile()).redirectErrorStream(true).redirectOutput(log.toFile());
        // a clean child: no projector, transport or engine setting from the developer's shell, then the row's
        pb.environment().keySet().removeIf(k -> k.startsWith("PROJECTOR_") || k.startsWith("ENGINE_")
                || k.startsWith("TRANSPORT_") || k.startsWith("AERON_") || k.startsWith("CORE_"));
        pb.environment().putAll(env);
        final Process p = pb.start();
        if (!p.waitFor(60, TimeUnit.SECONDS)) {
            p.destroyForcibly();
            throw new AssertionError("the child did not exit: it started instead of refusing; " + Files.readString(log));
        }
        return new Run(p.exitValue(), Files.readString(log));
    }

    @Test(timeout = 120_000)
    public void anUnknownIdleModeExits78BeforeAnythingStarts() throws Exception {
        // the required settings read before the idle mode are valid, so the refusal is the idle mode's
        assertRefused(run(with("PROJECTOR_IDLE_MODE", "yield")),
                "Invalid PROJECTOR_IDLE_MODE 'yield' (expected busy_spin|backoff|sleep)");
    }
}
