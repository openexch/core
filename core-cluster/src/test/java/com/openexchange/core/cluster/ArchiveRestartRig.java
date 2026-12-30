// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.ClusterPorts;
import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Clients;
import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import io.aeron.cluster.ClusterControl;
import org.agrona.concurrent.status.AtomicCounter;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Test rig of the archive restart stories: a three-member core cluster, each member the production entry point in a
 * child JVM, on embedded media drivers or on driver processes of their own. Member 0 is the appointed leader; member 2
 * is the one killed with SIGKILL, edited while it is down, and started again on the same directories.
 *
 * <p>Small log terms and archive segments (128 KiB), so a few thousand deposits span several terms and segments. Load
 * is deposits from a TOOL session after the CoreConfig ADOPT; every deposit is acknowledged, i.e. committed.</p>
 */
final class ArchiveRestartRig implements AutoCloseable {

    static final int VICTIM = 2;
    static final int TERM = 128 * 1024;
    static final String LOSS_TEXT = "rejoined after host restart with possible loss of acknowledged data";
    static final String GAUGE = "core_archive_host_restart_loss_unacked{archive=\"core\"}";

    final ShadowRestoreExternalDriverProcessTest procs = new ShadowRestoreExternalDriverProcessTest();
    final boolean embedded;
    final List<Node> nodes = new ArrayList<>();
    final Map<String, String> env = new HashMap<>();
    final Map<String, String> victimEnv = new HashMap<>();
    final List<String> jvmArgs = new ArrayList<>(List.of("-Daeron.cluster.appointed.leader.id=0"));
    Clients clients;

    ArchiveRestartRig(final String prefix, final int portBase, final boolean embedded) throws Exception {
        System.setProperty("cluster.port.stride", Integer.toString(ClusterPorts.SHARED_HOST_STRIDE));
        ClusterPorts.resetStrideForTest();
        this.embedded = embedded;
        env.put("SNAPSHOT_MODE", "off"); // full images: equal state is one state hash at one position
        env.put("ARCHIVE_SEGMENT_LENGTH", "128k");
        env.put("TRANSPORT_LOG_TERM_LENGTH", "128k");
        env.put("TRANSPORT_LOG_RCV_WINDOW", "64k");
        env.put("TRANSPORT_LOG_SO_RCVBUF", "64k");
        env.put("TRANSPORT_LOG_SO_SNDBUF", "64k");
        final String mode = embedded ? "embedded-" : "external-";
        for (int id = 0; id < 3; id++) {
            nodes.add(procs.new Node(prefix + mode + id + "-", portBase, id, 3, embedded));
        }
    }

    Node victim() {
        return nodes.get(VICTIM);
    }

    File victimState() {
        return victim().base.resolve("state").toFile();
    }

    File archiveDir() {
        return ArchiveFiles.archiveDir(victimState());
    }

    static File state(final Node n) {
        return n.base.resolve("state").toFile();
    }

    /** Every member started; waits for each {@code /ready}, then the ADOPT. */
    void start() throws Exception {
        for (final Node n : nodes) {
            if (!embedded) {
                n.startDriver();
            }
            n.startEngine(envOf(n), jvmArgs);
        }
        for (final Node n : nodes) {
            n.awaitReady(180_000);
        }
        clients = procs.new Clients(nodes);
        clients.adopt();
    }

    private Map<String, String> envOf(final Node n) {
        final Map<String, String> e = new HashMap<>(env);
        if (n.nodeId == VICTIM) {
            e.putAll(victimEnv);
        }
        return e;
    }

    /** {@code n} GTC buy limit orders on market 1 through a GATEWAY session (opened at the first call), each acked. */
    void orders(final int n) throws Exception {
        if (gateway == null) {
            gateway = clients.openOrders();
        } else {
            gateway = clients.renewIfExpired(gateway, com.openexchange.core.infrastructure.generated.SessionClass.GATEWAY);
        }
        final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
        final int before = gateway.in.acks;
        for (int i = 0; i < n; i++, request++) {
            CoreRestoreRig.offer(gateway, enc.buf, enc.limit(0x6000L + request, 1 + (request % 5), request, 1, true,
                    ShadowClusterRig.ONE / 10, ShadowClusterRig.ONE,
                    com.openexchange.core.infrastructure.generated.TimeInForce.GTC, 0L), clients.all);
        }
        CoreRestoreRig.await(clients.all, () -> gateway.in.acks >= before + n, System.currentTimeMillis() + 60_000,
                "order acks " + gateway.in.acks + " first reject " + gateway.in.firstReject);
    }

    private CoreRestoreRig.Session gateway;
    private long request = 1;

    /**
     * Load until member 2's newest log segment holds at least {@code pages} pages of data, and at most two more: in
     * small steps, so the test knows how much still fits before the next segment begins. A segment that already holds
     * more is filled, and the next one counts.
     */
    void loadUntilNewestSegmentHolds(final int pages) throws Exception {
        for (int i = 0; i < 160; i++) {
            awaitVictimCaughtUp();
            final int data = ArchiveFiles.newestLogSegment(victimState()).endOfData();
            if (data >= pages * ArchiveFiles.PAGE && data <= (pages + 2) * ArchiveFiles.PAGE) {
                return;
            }
            load(50);
        }
        throw new AssertionError("member 2's newest log segment never held " + pages + " pages");
    }

    /** {@code n} deposits, each acknowledged (committed). */
    void load(final int n) {
        clients.deposits(n);
    }

    /** SIGKILL member 2 (its driver process stays up in external mode, as a driver outlives its engine). */
    void killVictim() throws Exception {
        kill(victim());
    }

    /**
     * SIGKILL each of {@code targets}, then the wait for their driver resources (external) or stale driver dirs. The
     * appointed leader dies last: no other member may nominate itself, so none may hold more of the log than it does.
     */
    void kill(final Node... targets) throws Exception {
        final List<Node> leaderLast = new ArrayList<>(List.of(targets));
        leaderLast.sort(java.util.Comparator.comparingInt((Node n) -> n.nodeId).reversed());
        for (final Node n : leaderLast) {
            n.closeAeron();
            n.engine.destroyForcibly();
            assertTrue("member " + n.nodeId + " died", n.engine.waitFor(20, TimeUnit.SECONDS));
        }
        Thread.sleep(12_000);
        for (final Node n : targets) {
            if (!n.embedded) {
                awaitReceiveEndpointsClosed(n);
            }
        }
        // the client sessions were not polled during the wait: new ones (a session may have timed out)
        if (clients != null) {
            reconnect();
        }
    }

    /**
     * External mode: the driver process outlives the killed engine and closes the engine's receive channel endpoints
     * only after it times the client out. A member launched while one of them is still CLOSING fails its consensus
     * subscription ({@code ReceiveChannelEndpoint found in CLOSING state, please retry}), so the restart waits until the
     * driver holds no receive channel at all (the node's driver serves that engine only).
     */
    static void awaitReceiveEndpointsClosed(final Node n) throws Exception {
        try (io.aeron.Aeron probe = io.aeron.Aeron.connect(new io.aeron.Aeron.Context()
                .aeronDirectoryName(n.aeronDir.toString()))) {
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (true) {
                final List<String> open = new ArrayList<>();
                probe.countersReader().forEach((id, typeId, key, label) -> {
                    if (typeId == io.aeron.AeronCounters.DRIVER_RECEIVE_CHANNEL_STATUS_TYPE_ID) {
                        open.add(label);
                    }
                });
                if (open.isEmpty()) {
                    return;
                }
                assertTrue("member " + n.nodeId + "'s driver still holds receive channels: " + open,
                        System.nanoTime() < deadline);
                Thread.sleep(100);
            }
        }
    }

    /**
     * Make the newest DATA frames of the log straddle page boundaries: deposits are 128-byte frames, so a log whose
     * frames start on a multiple of 128 has no frame across a page (a killed write could not tear one). One ADMIN
     * message of another size (a gate OPEN, logged whether or not the engine accepts it) shifts every later frame.
     */
    void straddlePages() throws Exception {
        for (int i = 0; i < 8; i++) {
            if (ArchiveFiles.tearable(ArchiveFiles.newestLogSegment(victimState()))) {
                return;
            }
            final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
            clients.admin = clients.renewIfExpired(clients.admin,
                    com.openexchange.core.infrastructure.generated.SessionClass.ADMIN);
            CoreRestoreRig.offer(clients.admin, enc.buf, enc.gateOpen(0x7100L + i), clients.all);
            load(60);
            awaitVictimCaughtUp();
        }
        throw new AssertionError("the newest log segment has no frame a killed write could tear");
    }

    /** Start member 2 again on its directories (a new process run). */
    Process launchVictim() throws Exception {
        return launch(victim());
    }

    Process launch(final Node n) throws Exception {
        return n.startEngine(envOf(n), jvmArgs);
    }

    /** Waits for each {@code /ready}; a failure shows what every member logged, as one alone cannot tell why. */
    void awaitAllReady() throws Exception {
        for (final Node n : nodes) {
            try {
                n.awaitReady(180_000);
            } catch (final AssertionError e) {
                final StringBuilder all = new StringBuilder("member " + n.nodeId + " is not ready");
                for (final Node m : nodes) {
                    all.append("\n--- member ").append(m.nodeId).append(m.engine.isAlive() ? " runs"
                            : " exited with " + m.engine.exitValue()).append('\n')
                            .append(ShadowRestoreExternalDriverProcessTest.tail(m.log()));
                }
                throw new AssertionError(all.toString(), e);
            }
        }
    }

    /** New client sessions (after a quorum loss), continuing the deposit correlation ids. */
    void reconnect() throws Exception {
        final long corr = clients == null ? 1 : clients.corr;
        if (clients != null) {
            clients.close();
        }
        clients = procs.new Clients(nodes);
        clients.corr = corr;
    }

    void restartVictimAndAwaitReady() throws Exception {
        launchVictim();
        victim().awaitReady(180_000);
    }

    /** Member 2's exit status after it stopped by itself (a refusal). */
    int awaitVictimExit(final long timeoutMs) throws Exception {
        assertTrue("member 2 exited within " + timeoutMs + " ms: " + ShadowRestoreExternalDriverProcessTest.tail(
                victim().log()), victim().engine.waitFor(timeoutMs, TimeUnit.MILLISECONDS));
        return victim().engine.exitValue();
    }

    String metrics(final Node n) {
        final String[] r = ArchiveFiles.get(n.probePort, "/metrics");
        assertNotNull("member " + n.nodeId + " /metrics answers", r);
        assertEquals("member " + n.nodeId + " /metrics status", "200", r[0]);
        return r[1];
    }

    String victimMetrics() {
        return metrics(victim());
    }

    String victimHealth() {
        final String[] r = ArchiveFiles.get(victim().probePort, "/health");
        assertNotNull("member 2 /health answers", r);
        return r[1];
    }

    static void await(final BooleanSupplier done, final long timeoutMs, final String what) throws Exception {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (!done.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(200);
        }
    }

    /** Member 2 applied the log as far as members 0 and 1 ({@code core_log_position} equal on all three). */
    long awaitVictimCaughtUp() throws Exception {
        final long[] seen = new long[3];
        try {
            await(() -> {
                for (int i = 0; i < 3; i++) {
                    final String[] r = ArchiveFiles.get(nodes.get(i).probePort, "/metrics");
                    if (r == null || !"200".equals(r[0])) {
                        return false;
                    }
                    final Long p = ArchiveFiles.series(r[1], "core_log_position");
                    seen[i] = p == null ? -1 : p;
                }
                return seen[0] > 0 && seen[0] == seen[1] && seen[1] == seen[2];
            }, 120_000, "member 2 applied the log as far as members 0 and 1");
        } catch (final AssertionError e) {
            throw new AssertionError(e.getMessage() + ": core_log_position " + java.util.Arrays.toString(seen), e);
        }
        return seen[0];
    }

    /** The newest valid service snapshot position in a member's recording log, -1 when none. */
    static long newestSnapshot(final Node n) {
        return n.latestSnapshot();
    }

    /** A cluster snapshot through member 0's control toggle; waits until every running member recorded it. */
    long snapshot() throws Exception {
        final Node leader = nodes.get(0);
        final long before = newestSnapshot(leader);
        final AtomicCounter toggle = ClusterControl.findControlToggle(leader.aeron().countersReader(),
                leader.layout.consensusModuleContext().clusterId());
        assertNotNull("a control toggle on member 0's driver", toggle);
        await(() -> ClusterControl.ToggleState.SNAPSHOT.toggle(toggle), 30_000, "the SNAPSHOT toggle");
        await(() -> newestSnapshot(leader) > before, 60_000, "a new snapshot on member 0");
        final long p = newestSnapshot(leader);
        for (final Node n : nodes) {
            if (n.engine != null && n.engine.isAlive()) {
                await(() -> newestSnapshot(n) >= p, 60_000, "member " + n.nodeId + "'s snapshot at " + p);
            }
        }
        return p;
    }

    /**
     * The equal-state checks after member 2 caught up: a snapshot at one log position has the same state hash on all
     * three members, and the log recordings of member 0 and member 2 hold the same bytes up to the position all three
     * applied.
     */
    void assertEqualState() throws Exception {
        final long applied = awaitVictimCaughtUp();
        final long p = snapshot();
        final long[] hash = new long[3];
        for (int i = 0; i < 3; i++) {
            final Node n = nodes.get(i);
            final long[] got = {-1, -1};
            await(() -> {
                final String[] r = ArchiveFiles.get(n.probePort, "/metrics");
                if (r == null) {
                    return false;
                }
                final Long at = ArchiveFiles.series(r[1], "core_snapshot_last_log_position");
                final Long h = ArchiveFiles.series(r[1], "core_snapshot_state_hash");
                got[0] = at == null ? -1 : at;
                got[1] = h == null ? -1 : h;
                return got[0] == p;
            }, 60_000, "member " + i + " renders the snapshot at " + p);
            hash[i] = got[1];
        }
        assertTrue("a state hash was rendered: " + hash[0], hash[0] >= 0);
        assertEquals("member 1 state hash at " + p, hash[0], hash[1]);
        assertEquals("member 2 state hash at " + p, hash[0], hash[2]);
        assertLogBytesEqual(applied);
    }

    /** The log recordings of member 0 and member 2 hold the same bytes in {@code [max(starts), upTo)}. */
    void assertLogBytesEqual(final long upTo) throws Exception {
        assertLogBytesEqual(nodes.get(0), victim(), upTo);
    }

    /** The log recordings of {@code x} and {@code y} hold the same bytes in {@code [max(starts), upTo)}. */
    static void assertLogBytesEqual(final Node x, final Node y, final long upTo) throws Exception {
        final File s0 = state(x);
        final File s2 = state(y);
        final long r0 = ArchiveFiles.logRecordingId(s0);
        final long r2 = ArchiveFiles.logRecordingId(s2);
        final long from = Math.max(firstSegmentBase(ArchiveFiles.archiveDir(s0), r0),
                firstSegmentBase(ArchiveFiles.archiveDir(s2), r2));
        final byte[] a = ArchiveFiles.read(ArchiveFiles.archiveDir(s0), r0, from, upTo);
        final byte[] b = ArchiveFiles.read(ArchiveFiles.archiveDir(s2), r2, from, upTo);
        for (int i = 0; i < a.length; i++) {
            if (a[i] != b[i]) {
                throw new AssertionError("log bytes differ between member " + x.nodeId + " and member " + y.nodeId
                        + " at position " + (from + i)
                        + " (compared " + from + ".." + upTo + ")");
            }
        }
    }

    private static long firstSegmentBase(final File archiveDir, final long recordingId) {
        return ArchiveFiles.segments(archiveDir, recordingId).firstKey();
    }

    /** The kit's acknowledgement command, run as an operator runs it: a process of its own. */
    static void ack(final File archiveDir, final String note) throws Exception {
        final List<String> cmd = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx64m", "-cp",
                System.getProperty("java.class.path"), "com.openexchange.cluster.ArchiveLossAck",
                archiveDir.getAbsolutePath(), "--operator", "test", "--note", note));
        final Path out = Files.createTempFile("loss-ack-", ".log");
        try {
            final Process p = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(out.toFile()).start();
            assertTrue("the acknowledgement finished", p.waitFor(60, TimeUnit.SECONDS));
            assertEquals("ArchiveLossAck: " + Files.readString(out), 0, p.exitValue());
        } finally {
            Files.deleteIfExists(out);
        }
    }

    static String lineWith(final String text, final String marker) {
        for (final String line : text.split("\n")) {
            if (line.contains(marker)) {
                return line;
            }
        }
        return "";
    }

    @Override
    public void close() throws Exception {
        try {
            procs.cleanUp();
        } finally {
            com.openexchange.core.KitTestSettings.restore("cluster.port.stride");
            ClusterPorts.resetStrideForTest();
        }
    }
}
