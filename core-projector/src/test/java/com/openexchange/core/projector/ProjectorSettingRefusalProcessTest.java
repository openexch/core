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
