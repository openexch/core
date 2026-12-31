// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.ClusterPorts;
import com.openexchange.core.KitTestSettings;
import com.openexchange.core.cluster.CoreRestoreRig.Encoders;
import com.openexchange.core.cluster.CoreRestoreRig.Listener;
import com.openexchange.core.cluster.CoreRestoreRig.Session;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.CloseHelper;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Counts how often three members that have just started change their leader, on a machine that is short of CPU. Three member
 * processes start on empty directories, a client sends the first command as soon as one of them leads, and the lead is
 * watched for {@link #WATCH_MS} more; then they are killed and three new ones start. It runs for as many minutes as
 * {@code OPEN_LEAD_MINUTES} says, and not at all without it.
 */
public class OpenLeadCountTest {

    private static final int PORT_BASE = 29_400;
    private static final int STRIDE = 100;
    private static final long WATCH_MS = 8_000;

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    private final Process[] members = new Process[3];
    private final int[] runs = new int[3];
    private final List<Session> sessions = new ArrayList<>();
    private String shm;
    private Path work;
    private MediaDriver driver;

    @Test
    public void count() throws Exception {
        final String minutes = System.getenv("OPEN_LEAD_MINUTES");
        Assume.assumeTrue("OPEN_LEAD_MINUTES is not set", minutes != null && !minutes.isBlank());
        final long t0 = System.nanoTime();
        int opens = 0, changed = 0, closed = 0, unanswered = 0, failed = 0;
        while (ms(t0) < TimeUnit.MINUTES.toMillis(Long.parseLong(minutes.strip()))) {
            opens++;
            work = tmp.newFolder("open-" + opens).toPath();
            shm = "/dev/shm/aeron-open-lead-" + System.nanoTime();
            driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(shm + "-client")
                    .threadingMode(ThreadingMode.SHARED).termBufferSparseFile(true)
                    .dirDeleteOnStart(true).dirDeleteOnShutdown(true));
            try {
                final long begin = System.nanoTime();
                for (int i = 0; i < 3; i++) {
                    launch(i);
                }
                await("a leader", () -> leader() >= 0);
                final long ledMs = ms(begin);
                final int first = leader();
                final Session admin = session(SessionClass.ADMIN);
                final long firstTerm = admin.client.leadershipTermId(); // 0 in a cluster that has had one leader
                final long sessionMs = ms(begin);
                final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);
                CoreRestoreRig.offer(admin, buf, ShadowClusterRig.encodeAdopt(buf), sessions);
                long ackMs = -1;
                long closedMs = -1;
                final long watch = System.nanoTime();
                while (ms(watch) < WATCH_MS) {
                    admin.poll();
                    if (ackMs < 0 && admin.in.count(f -> f.startsWith("ADMINACK ref=70 result=ADOPTED")) > 0) {
                        ackMs = ms(begin);
                    }
                    if (closedMs < 0 && admin.closed()) {
                        closedMs = ms(begin);
                    }
                    java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
                }
                final long term = admin.client.leadershipTermId();
                final boolean moved = term > 0 || leader() != first;
                changed += moved ? 1 : 0;
                closed += closedMs >= 0 ? 1 : 0;
                unanswered += ackMs < 0 ? 1 : 0;
                System.out.println("[OPEN] " + opens + " led " + ledMs + " ms, session " + sessionMs + " ms, answered " + ackMs
                        + " ms, closed " + closedMs + " ms (" + admin.in.closedBy + "), member " + first + " in term " + firstTerm
                        + ", now member " + leader() + " in term " + term);
                if (moved || closedMs >= 0 || ackMs < 0) {
                    System.out.println("[OPEN] members' words of " + opens + ":" + tail(0) + tail(1) + tail(2));
                    for (int i = 0; i < 3; i++) {
                        pauses(i);
                    }
                }
            } catch (final AssertionError | RuntimeException stuck) {
                failed++;
                System.out.println("[OPEN] " + opens + " failed: " + stuck + tail(0) + tail(1) + tail(2));
            } finally {
                stop();
            }
        }
        System.out.println("[OPEN] totals: opens=" + opens + " changed=" + changed + " closed=" + closed + " unanswered="
                + unanswered + " failed=" + failed);
    }

    /** Safepoints of a member that took longer than 100 ms. */
    private void pauses(final int i) throws IOException {
        for (final String line : Files.readAllLines(work.resolve("safepoints-" + i + ".log"))) {
            final Matcher x = Pattern.compile("Total:\\s+(\\d+) ns").matcher(line);
            if (x.find() && Long.parseLong(x.group(1)) > 100_000_000L) {
                System.out.println("[OPEN] pause of member " + i + ": " + line);
            }
        }
    }

    private void stop() throws Exception {
        sessions.forEach(s -> CloseHelper.quietClose(s.client));
        sessions.clear();
        for (final Process p : members) {
            if (p != null) {
                p.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }
        CloseHelper.quietClose(driver);
        for (int i = 0; i < 3; i++) {
            org.agrona.IoUtil.delete(new java.io.File(shm + "-" + i), true); // a killed member leaves it
        }
        org.agrona.IoUtil.delete(work.toFile(), true);
    }

    // ------------------------------------------------------------------------------------------------ the exchange

    private static String endpoints() {
        final StringBuilder endpoints = new StringBuilder();
        for (int i = 0; i < 3; i++) {
            endpoints.append(i == 0 ? "" : ",").append(i).append("=localhost:")
                    .append(PORT_BASE + i * STRIDE + ClusterConfig.CLIENT_FACING_PORT_OFFSET);
        }
        return endpoints.toString();
    }

    private Session session(final SessionClass cls) throws InterruptedException {
        final Listener in = new Listener();
        RuntimeException last = null;
        for (final long t0 = System.nanoTime(); ms(t0) < 60_000; Thread.sleep(250)) {
            try {
                final Session s = new Session(AeronCluster.connect(new AeronCluster.Context()
                        .credentialsSupplier(TestAuth.credentials(cls)).egressListener(in)
                        .egressChannel("aeron:udp?endpoint=localhost:0").ingressChannel("aeron:udp")
                        .aeronDirectoryName(driver.aeronDirectoryName()).ingressEndpoints(endpoints())
                        .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5))
                        .newLeaderTimeoutNs(TimeUnit.SECONDS.toNanos(10))), in);
                sessions.add(s);
                return s;
            } catch (final RuntimeException notYet) {
                last = notYet;
            }
        }
        throw new AssertionError("no " + cls + " session", last);
    }

    private void await(final String what, final BooleanSupplier done) {
        final long t0 = System.nanoTime();
        while (!done.getAsBoolean()) {
            if (ms(t0) > 90_000) {
                throw new AssertionError(what + tail(0) + tail(1) + tail(2));
            }
            for (final Session s : sessions) {
                s.client.pollEgress();
                s.client.sendKeepAlive();
            }
            java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
        }
    }

    // ------------------------------------------------------------------------------------------------ the members

    private static int jdwpPort(final int member) {
        return PORT_BASE + member * STRIDE + 90;
    }

    private Path log(final int member, final int run) {
        return work.resolve("member-" + member + "-" + run + ".log");
    }

    private void launch(final int i) throws IOException {
        final ProcessBuilder pb = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-XX:+UseSerialGC", "-Xms512m", "-Xmx1g", "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.util.zip=ALL-UNNAMED",
                "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:" + jdwpPort(i),
                "-Xlog:safepoint=info:file=" + work.resolve("safepoints-" + i + ".log"),
                "-Dsnapshot.interval.minutes=0", "-XX:ErrorFile=" + work.resolve("hs_err_pid%p.log"),
                "-cp", System.getProperty("java.class.path"), "com.openexchange.core.Main", "member");
        final Map<String, String> env = pb.environment();
        env.putAll(KitTestSettings.MEMBER);
        env.put("BASE_DIR", Files.createDirectories(work.resolve("state-" + i)).toString());
        env.put("AERON_DIR", shm + "-" + i);
        env.put("TRANSPORT_DRIVER_MODE", "embedded");
        env.put("TRANSPORT_DRIVER_THREADING", "dedicated"); // the production threading: the recorder has its own thread
        env.put("TRANSPORT_IDLE_MODE", "backoff");
        env.put("CLUSTER_NODE", String.valueOf(i));
        env.put("CLUSTER_ADDRESSES", "localhost,localhost,localhost");
        env.put("CLUSTER_PORT_BASE", String.valueOf(PORT_BASE));
        env.put("CLUSTER_PORT_STRIDE", String.valueOf(STRIDE));
        env.put("CLUSTER_TIME_UNIT", "us");
        env.put("SNAPSHOT_MODE", "off");
        members[i] = pb.redirectErrorStream(true).redirectOutput(log(i, ++runs[i]).toFile()).start();
    }

    private int leader() {
        int found = -1;
        for (int i = 0; i < 3; i++) {
            if (members[i].isAlive() && metric(i, "core_cluster_role") == 2) {
                found = found < 0 ? i : 3; // two: an old leader has not noticed yet
            }
        }
        return found == 3 ? -1 : found;
    }

    private static long metric(final int member, final String name) {
        final String body = get(member, "/metrics");
        if (body == null) {
            return -1;
        }
        final Matcher x = Pattern.compile("(?m)^" + name + "(?:\\{[^}]*})? (\\S+)$").matcher(body);
        return x.find() ? (long) Double.parseDouble(x.group(1)) : -1;
    }

    private static HttpURLConnection connection(final int member, final String path) throws IOException {
        final HttpURLConnection c = (HttpURLConnection) URI.create("http://127.0.0.1:"
                + (PORT_BASE + member * STRIDE + ClusterPorts.NODE_ENDPOINT_OFFSET) + path).toURL().openConnection();
        c.setConnectTimeout(500);
        c.setReadTimeout(1_000);
        return c;
    }

    private static String get(final int member, final String path) {
        try {
            final HttpURLConnection c = connection(member, path);
            return c.getResponseCode() != 200 ? null
                    : new String(c.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException notYet) {
            return null;
        }
    }

    private static long ms(final long sinceNs) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sinceNs);
    }

    private String tail(final int member) {
        try {
            final List<String> lines = Files.readAllLines(log(member, runs[member]));
            return "\n--- member " + member + "\n"
                    + String.join("\n", lines.subList(Math.max(0, lines.size() - 60), lines.size()));
        } catch (final IOException unreadable) {
            return "\n" + unreadable;
        }
    }
}
