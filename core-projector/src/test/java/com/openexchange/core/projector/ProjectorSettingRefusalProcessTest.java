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
 * An invalid setting on the real entry point ({@code ProjectorMain} in a child JVM): {@code PROJECTOR_IDLE_MODE=yield}
 * exits 78 (a refused setting, which the units never restart) with the one line naming it, before any driver, pool or
 * Postgres connection exists.
 */
public class ProjectorSettingRefusalProcessTest {

    @Test(timeout = 120_000)
    public void anUnsetJournalArchiveListExits78BeforeAnythingStarts() throws Exception {
        final Run r = run(java.util.Map.of("PROJECTOR_LOCAL_HOST", "localhost"));
        assertEquals("exit code; output=" + r.out, 78, r.exit);
        assertTrue("one line naming the setting: " + r.out, r.out.contains("[PROJECTOR] setting refused:"
                + " PROJECTOR_CORE_JOURNAL_ARCHIVES is required"));
        assertFalse("nothing started: " + r.out, r.out.contains("[PROJECTOR] driver mode"));
    }

    @Test(timeout = 120_000)
    public void anUnsetLocalHostExits78BeforeAnythingStarts() throws Exception {
        final Run r = run(java.util.Map.of("PROJECTOR_CORE_JOURNAL_ARCHIVES", "localhost:1"));
        assertEquals("exit code; output=" + r.out, 78, r.exit);
        assertTrue("one line naming the setting: " + r.out, r.out.contains("[PROJECTOR] setting refused:"
                + " PROJECTOR_LOCAL_HOST is required"));
        assertFalse("nothing started: " + r.out, r.out.contains("[PROJECTOR] driver mode"));
    }

    @Test(timeout = 120_000)
    public void anUnreadablePasswordFileIsTheHostsStateExit1() throws Exception {
        final Run r = run(java.util.Map.of("PROJECTOR_CORE_JOURNAL_ARCHIVES", "localhost:1",
                "PROJECTOR_LOCAL_HOST", "localhost", "PROJECTOR_POSTGRES_PASSWORD_FILE", "/nonexistent/projector-pw"));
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
        pb.environment().keySet().removeIf(k -> k.startsWith("PROJECTOR_") || k.startsWith("ENGINE_")
                || k.startsWith("TRANSPORT_") || k.startsWith("AERON_") || k.startsWith("CORE_"));
        pb.environment().putAll(env);
        final Process p = pb.start();
        if (!p.waitFor(60, TimeUnit.SECONDS)) {
            p.destroyForcibly();
            throw new AssertionError("the child did not exit: " + Files.readString(log));
        }
        return new Run(p.exitValue(), Files.readString(log));
    }

    @Test(timeout = 120_000)
    public void anUnknownIdleModeExits78BeforeAnythingStarts() throws Exception {
        final Path dir = Files.createTempDirectory("projector-setting-refusal-");
        final Path log = dir.resolve("out.txt");
        final ProcessBuilder pb = new ProcessBuilder(List.of(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), ProjectorMain.class.getName()))
                .directory(dir.toFile()).redirectErrorStream(true).redirectOutput(log.toFile());
        // a clean child: no projector, transport or engine setting from the developer's shell, then the row's
        pb.environment().keySet().removeIf(k -> k.startsWith("PROJECTOR_") || k.startsWith("ENGINE_")
                || k.startsWith("TRANSPORT_") || k.startsWith("AERON_") || k.startsWith("CORE_"));
        // the required settings read before the idle mode, so the refusal is the idle mode's
        pb.environment().put("PROJECTOR_CORE_JOURNAL_ARCHIVES", "localhost:1");
        pb.environment().put("PROJECTOR_LOCAL_HOST", "localhost");
        pb.environment().put("PROJECTOR_IDLE_MODE", "yield");
        final Process p = pb.start();
        if (!p.waitFor(60, TimeUnit.SECONDS)) {
            p.destroyForcibly();
            throw new AssertionError("the child did not exit: it started instead of refusing; " + Files.readString(log));
        }
        final String out = Files.readString(log);
        assertEquals("exit code; output=" + out, 78, p.exitValue());
        assertTrue("one line naming the setting: " + out, out.contains(
                "[PROJECTOR] setting refused: Invalid PROJECTOR_IDLE_MODE 'yield' (expected busy_spin|backoff|sleep)"));
        assertFalse("nothing started: " + out, out.contains("[PROJECTOR] driver mode"));
    }
}
