// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import org.agrona.IoUtil;
import org.junit.After;
import org.junit.Test;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * An embedded member runs its driver in {@code AERON_DIR}, not in the name the configuration derives from Aeron's own
 * directory ({@code -Daeron.dir} + {@code -core-<id>-driver}): a one-member cluster on the real entry point
 * ({@code Main member}, embedded driver) with an {@code AERON_DIR} unlike the derived name becomes ready, its
 * {@code cnc.dat} is in {@code AERON_DIR}, and nothing exists at the derived name.
 */
public class EmbeddedMemberAeronDirProcessTest {

    private Process process;
    private Path base;

    @After
    public void cleanUp() throws Exception {
        if (process != null) {
            process.destroyForcibly();
            process.waitFor(10, TimeUnit.SECONDS);
        }
        if (base != null) {
            IoUtil.delete(base.toFile(), true);
        }
    }

    @Test(timeout = 180_000)
    public void theEmbeddedDriverRunsInAeronDirNotTheDerivedName() throws Exception {
        base = Files.isWritable(Path.of("/dev/shm"))
                ? Files.createTempDirectory(Path.of("/dev/shm"), "member-aeron-dir-")
                : Files.createTempDirectory("member-aeron-dir-");
        final Path aeronProperty = base.resolve("aeron");
        final Path derived = Path.of(aeronProperty + "-core-0-driver");
        final Path aeronDir = base.resolve("own-driver");
        final Path log = base.resolve("member.log");
        final int portBase = com.openexchange.core.TestPorts.base();
        final int probePort = portBase + com.openexchange.cluster.ClusterPorts.NODE_ENDPOINT_OFFSET; // node 0, stride 0
        final List<String> cmd = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java")
                        .toString(), "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                "--add-opens=java.base/java.util.zip=ALL-UNNAMED", "-Xmx512m", "-Daeron.threading.mode=SHARED",
                "-Daeron.archive.threading.mode=SHARED", "-Daeron.archive.segment.file.length=1048576",
                "-Daeron.dir=" + aeronProperty, "-XX:ErrorFile=" + base.resolve("hs_err_pid%p.log"), "-cp",
                System.getProperty("java.class.path"), "com.openexchange.core.Main", "member"));
        final ProcessBuilder pb = new ProcessBuilder(cmd);
        final Map<String, String> e = pb.environment();
        e.putAll(com.openexchange.core.KitTestSettings.MEMBER);
        e.put("BASE_DIR", base.resolve("state").toString());
        e.put("AERON_DIR", aeronDir.toString());
        e.put("TRANSPORT_DRIVER_MODE", "embedded");
        e.put("TRANSPORT_IDLE_MODE", "backoff");
        e.put("TRANSPORT_LOG_TERM_LENGTH", "4m");
        e.put("TRANSPORT_LOG_RCV_WINDOW", "2m");
        e.put("TRANSPORT_LOG_SO_RCVBUF", "2m");
        e.put("TRANSPORT_LOG_SO_SNDBUF", "2m");
        e.put("TRANSPORT_SNAPSHOT_TERM_LENGTH", "4m");
        e.put("CLUSTER_NODE", "0");
        e.put("CLUSTER_ADDRESSES", "localhost");
        e.put("CLUSTER_PORT_BASE", String.valueOf(portBase));
        e.put("CLUSTER_PORT_STRIDE", "0");
        process = pb.redirectErrorStream(true).redirectOutput(log.toFile()).start();

        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (!ready(probePort)) {
            if (!process.isAlive()) {
                throw new AssertionError("the member exited " + process.exitValue() + ": " + Files.readString(log));
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the member never became ready: " + Files.readString(log));
            }
            Thread.sleep(200);
        }
        assertTrue("cnc.dat in AERON_DIR " + aeronDir, Files.exists(aeronDir.resolve("cnc.dat")));
        assertFalse("nothing at the derived name " + derived, Files.exists(derived));
    }

    private static boolean ready(final int port) {
        try {
            final HttpURLConnection c = (HttpURLConnection)URI.create("http://127.0.0.1:" + port + "/ready").toURL()
                    .openConnection();
            c.setConnectTimeout(500);
            c.setReadTimeout(1_000);
            return c.getResponseCode() == 200;
        } catch (final IOException notYet) {
            return false;
        }
    }
}
