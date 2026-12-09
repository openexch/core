// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/** The CoreDump driver choice without a cluster: strict parsing and the refused starts. */
public class CoreDumpDriverTest {

    @Test
    public void parsesBothModesCaseInsensitively() {
        final CoreDumpDriver embedded = CoreDumpDriver.parse("Embedded", null);
        assertEquals(CoreDumpDriver.Mode.EMBEDDED, embedded.mode);
        assertNull(embedded.aeronDir);

        final CoreDumpDriver external = CoreDumpDriver.parse(" EXTERNAL ", " /dev/shm/aeron-x ");
        assertEquals(CoreDumpDriver.Mode.EXTERNAL, external.mode);
        assertEquals("/dev/shm/aeron-x", external.aeronDir);
    }

    @Test
    public void missingModeRefuses() {
        for (final String missing : new String[] {null, "", "  "}) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> CoreDumpDriver.parse(missing, null));
            assertTrue(e.getMessage(), e.getMessage().startsWith("COREDUMP_DRIVER_MODE is not set"));
        }
    }

    @Test
    public void unknownModeRefuses() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> CoreDumpDriver.parse("shared", null));
        assertEquals("Invalid COREDUMP_DRIVER_MODE 'shared' (expected external|embedded)", e.getMessage());
    }

    @Test
    public void externalWithoutAeronDirRefuses() {
        for (final String dir : new String[] {null, "", "  "}) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> CoreDumpDriver.parse("external", dir));
            assertTrue(e.getMessage(), e.getMessage().startsWith("COREDUMP_DRIVER_MODE=external needs AERON_DIR"));
        }
    }

    @Test
    public void embeddedWithAeronDirRefuses() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> CoreDumpDriver.parse("embedded", "/dev/shm/aeron"));
        assertTrue(e.getMessage(), e.getMessage().startsWith("AERON_DIR='/dev/shm/aeron' is set but"));
    }

    /** The real entry point: with no mode in the environment the tool exits 78 (a refused setting), no driver. */
    @Test
    public void entryPointWithoutModeExits78AndStartsNoDriver() {
        assumeTrue("needs COREDUMP_DRIVER_MODE unset in the test environment",
                System.getenv(CoreDumpDriver.MODE_ENV) == null);
        final File embeddedDir = new File("/dev/shm/aeron-aedump-" + ProcessHandle.current().pid());

        assertEquals(78, CoreDump.run(new String[0]));
        assertFalse("no embedded driver directory after a refused start", embeddedDir.exists());
    }

    /** External mode with no live driver at AERON_DIR refuses at once (exit 1), never launching its own. */
    @Test
    public void externalWithNoActiveDriverExitsOne() {
        final File dir = new File(System.getProperty("java.io.tmpdir"), "coredump-no-driver-" + ProcessHandle.current().pid());
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final BridgeConfig config = new BridgeConfig(List.of("localhost"), 24600, "localhost:0", "localhost");

        final int exit = CoreDump.run(CoreDumpDriver.parse("external", dir.getAbsolutePath()), config,
                CoreDumpDriverModeTest.TOOL_ENV::get, ctx -> {
                    throw new AssertionError(CoreDumpDriverModeTest.EMBEDDED_IN_EXTERNAL);
                },
                new PrintStream(out, true, StandardCharsets.UTF_8));

        assertEquals("no active driver is the host's state: exit 1", 1, exit);
        assertEquals("nothing on stdout", "", out.toString(StandardCharsets.UTF_8));
    }

    /**
     * The tool's credential is checked before anything else: unset, malformed, or set as the -Dcore.auth.credential
     * property beside a valid environment value, the dump exits 78 and starts no driver (neither its embedded one nor
     * a probe of an external one), prints nothing on stdout and never echoes the secret.
     */
    @Test
    public void aRefusedCredentialExits78BeforeAnyDriver() {
        final BridgeConfig config = new BridgeConfig(List.of("localhost"), 24600, "localhost:0", "localhost");
        final String secret = "c2VjcmV0LW5vdC10by1lY2hv";
        final java.util.Map<String, java.util.Map<String, String>> cases = new java.util.LinkedHashMap<>();
        cases.put("unset", java.util.Map.of());
        cases.put("malformed", java.util.Map.of("CORE_AUTH_CREDENTIAL", "2-TOOL-" + secret));
        cases.put("property set", CoreDumpDriverModeTest.TOOL_ENV);
        final PrintStream err = System.err;
        try {
            for (final var c : cases.entrySet()) {
                if (c.getKey().equals("property set")) {
                    System.setProperty("core.auth.credential", "2:TOOL:" + secret);
                }
                final ByteArrayOutputStream out = new ByteArrayOutputStream();
                final ByteArrayOutputStream errText = new ByteArrayOutputStream();
                System.setErr(new PrintStream(errText, true, StandardCharsets.UTF_8));
                final java.util.concurrent.atomic.AtomicInteger launched = new java.util.concurrent.atomic.AtomicInteger();
                final int exit;
                try {
                    exit = CoreDump.run(CoreDumpDriver.parse("embedded", null), config, c.getValue()::get, ctx -> {
                        launched.incrementAndGet();
                        throw new AssertionError("a driver was launched for a refused credential");
                    }, new PrintStream(out, true, StandardCharsets.UTF_8));
                } finally {
                    System.setErr(err);
                    System.clearProperty("core.auth.credential");
                }
                final String stderr = errText.toString(StandardCharsets.UTF_8);
                assertEquals(c.getKey() + ": " + stderr, 78, exit);
                assertEquals(c.getKey(), 0, launched.get());
                assertEquals(c.getKey() + ": nothing on stdout", "", out.toString(StandardCharsets.UTF_8));
                assertTrue(c.getKey() + ": " + stderr, stderr.startsWith("CoreDump: refusing to start: "));
                assertFalse(c.getKey() + ": the secret is not echoed: " + stderr, stderr.contains(secret));
            }
        } finally {
            System.setErr(err);
            System.clearProperty("core.auth.credential");
        }
    }
}
