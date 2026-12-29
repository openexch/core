// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.KitTestSettings;
import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Clients;
import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import com.openexchange.core.infrastructure.persistence.ErrorHandlerMain;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.cluster.client.AeronCluster;
import org.agrona.CloseHelper;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Test;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A production member that is sent the same refused archive request, or the same malformed frame, hundreds of times in a
 * row stays up and still applies deposits and serves its archive; what it was sent is counted and logged a few times. The same error repeated by a component of the member itself still ends it.
 */
public class ClientInputErrorsProcessTest {

    /** More than the 200 consecutive identical errors that end a member. */
    private static final int REPEATS = 300;
    private static final int PORT_BASE = 32_200;
    /** The exit status of the member after 200 consecutive identical errors. */
    private static final int HOT_LOOP = 2;
    /** The exit status of the member after an Error in one of its agents. */
    private static final int AGENT_ERROR = 4;
    private static final String REFUSED_TOTAL = "core_archive_refused_requests_total";
    private static final String MALFORMED_TOTAL = "core_malformed_client_frames_total";
    /** A channel the driver refuses with a generic error, not as an invalid channel. */
    private static final String NO_PORT = "aeron:udp?endpoint=localhost:0";
    private static final int ARCHIVE_SCHEMA = io.aeron.archive.codecs.MessageHeaderDecoder.SCHEMA_ID;
    private static final int CLUSTER_SCHEMA = io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_ID;

    private final ShadowRestoreExternalDriverProcessTest rig = new ShadowRestoreExternalDriverProcessTest();
    private final List<AutoCloseable> open = new ArrayList<>();
    private Node node;
    private Clients clients;
    private Aeron sender;

    @After
    public void cleanUp() throws Exception {
        CloseHelper.quietCloseAll(open);
        rig.cleanUp();
    }

    private long metric(final String series) throws IOException {
        final HttpURLConnection c = (HttpURLConnection) URI.create("http://127.0.0.1:" + node.probePort
                + "/metrics").toURL().openConnection();
        c.setConnectTimeout(1_000);
        c.setReadTimeout(2_000);
        final String body = new String(c.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        return body.lines().filter(l -> l.startsWith(series + " "))
                .mapToLong(l -> Long.parseLong(l.substring(series.length() + 1).trim())).findFirst().orElse(-1);
    }

    private void await(final String what, final Callable<Boolean> done) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (true) {
            assertUp(what);
            if (done.call()) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("no " + what + " within 60 s; refused " + metric(REFUSED_TOTAL)
                        + ", malformed " + metric(MALFORMED_TOTAL) + ": " + node.log());
            }
            Thread.sleep(50);
        }
    }

    private void assertUp(final String after) throws IOException {
        if (!node.engine.isAlive()) {
            throw new AssertionError("the member ended with " + node.engine.exitValue() + " after " + after + ": "
                    + tail(node.log()));
        }
    }

    private static String tail(final String log) {
        return log.substring(Math.max(0, log.length() - 1_500));
    }

    private int port(final int offset) {
        return PORT_BASE + offset;
    }

    /** A member on an external media driver that has applied ten deposits. */
    private void startMember() throws Exception {
        startMember(false, null);
    }

    /** On an embedded driver or an external one; {@code interrupted} names the file {@link InterruptedAgentMain} reads. */
    private void startMember(final boolean embedded, final Path interrupted) throws Exception {
        node = rig.new Node("client-input-", PORT_BASE, 0, 1, embedded);
        if (!embedded) {
            node.startDriver();
        }
        if (interrupted == null) {
            node.startEngine(Map.of(), List.of());
        } else {
            node.startEngine(Map.of(InterruptedAgentMain.AGENT_FILE, interrupted.toString()), List.of(),
                    InterruptedAgentMain.class.getName());
        }
        node.awaitReady(120_000);
        clients = rig.new Clients(List.of(node));
        clients.adopt();
        clients.deposits(10);
        sender = Aeron.connect(new Aeron.Context().aeronDirectoryName(node.aeronDir.toString())
                .errorHandler(t -> System.out.println("[client input] test client: " + t)));
        open.add(0, sender);
    }

    /** Ten more deposits are acknowledged, and a peer still reads the archive. */
    private void stillServes() {
        clients.deposits(10);
        assertTrue("the log grew", node.archive().getRecordingPosition(node.logRecordingId()) > 0);
    }

    /** {@link #REPEATS} requests on one session, each answered with a refusal. */
    private void refused(final String what, final Runnable request) throws Exception {
        for (int i = 1; i <= REPEATS; i++) {
            try {
                request.run();
            } catch (final RuntimeException e) {
                if (e instanceof ArchiveException a && a.errorCode() == ArchiveException.UNAUTHORISED_ACTION) {
                    continue;
                }
                node.engine.waitFor(10, TimeUnit.SECONDS); // an ending member closes its archives first
                assertUp(i + " " + what);
                throw e;
            }
            throw new AssertionError(what + " was granted");
        }
    }

    @Test(timeout = 300_000)
    public void aMemberOutlivesRequestsItsArchiveRefuses() throws Exception {
        startMember();
        final AeronArchive peer = node.archive();
        refused("purges of the member archive", () -> peer.purgeSegments(0, 0));
        // a refusal the archive answers with nothing: no such session
        final long before = metric(REFUSED_TOTAL);
        for (int i = 0; i < REPEATS; i++) {
            assertTrue(peer.archiveProxy().stopReplay(1, i, Long.MAX_VALUE));
        }
        await("count of the unanswered refusals", () -> metric(REFUSED_TOTAL) == before + REPEATS);

        assertEquals("every refusal is counted", 2 * REPEATS, metric(REFUSED_TOTAL));
        assertEquals("none is an error of the member", 0, metric("core_aeron_errors_total"));
        final long lines = node.log().lines().filter(l -> l.contains("refused archive request: ")).count();
        assertTrue("logged, a few times only: " + lines, lines >= 1 && lines <= 10);
        stillServes();
    }

    /** One message: the SBE header, the fixed block and the variable fields; an Integer field is a bare length. */
    private static UnsafeBuffer message(final int schemaId, final int templateId, final int version,
                                        final long[] block, final Object... fields) {
        final ByteBuffer b = ByteBuffer.allocate(2048).order(ByteOrder.LITTLE_ENDIAN);
        b.putShort((short) (block.length * Long.BYTES)).putShort((short) templateId).putShort((short) schemaId)
                .putShort((short) version);
        for (final long value : block) {
            b.putLong(value);
        }
        for (final Object field : fields) {
            if (field instanceof Integer length) {
                b.putInt(length);
            } else {
                final byte[] text = field.toString().getBytes(StandardCharsets.US_ASCII);
                b.putInt(text.length).put(text);
            }
        }
        return new UnsafeBuffer(b.array(), 0, b.position());
    }

    /** {@link #REPEATS} times the same frame to one of the member's remote subscriptions, each one counted. */
    private void malformed(final String what, final int port, final int stream, final UnsafeBuffer frame)
            throws Exception {
        final long before = metric(MALFORMED_TOTAL);
        try (ExclusivePublication out = sender.addExclusivePublication(
                "aeron:udp?term-length=64k|endpoint=localhost:" + port, stream)) {
            for (int i = 0; i < REPEATS; i++) {
                await("offer of a " + what, () -> {
                    final long result = out.offer(frame);
                    return result > 0;
                });
            }
            await("count of every " + what, () -> metric(MALFORMED_TOTAL) == before + REPEATS);
        }
    }

    /**
     * At least {@link #REPEATS} connects to an archive whose response channel the driver refuses. The archive also cuts
     * the connection such a request came on, with the requests it has not read yet, so the client connects again.
     */
    private void refusedChannels(final String what, final int port, final int stream, final UnsafeBuffer frame)
            throws Exception {
        final long target = metric(MALFORMED_TOTAL) + REPEATS;
        await("count of every " + what, () -> {
            try (ExclusivePublication out = sender.addExclusivePublication(
                    "aeron:udp?term-length=64k|endpoint=localhost:" + port, stream)) {
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
                for (int sent = 0; sent < 50 && System.nanoTime() < deadline;) {
                    if (out.offer(frame) > 0) {
                        sent++;
                    } else {
                        Thread.sleep(1);
                    }
                }
                Thread.sleep(50); // the frames are read before the publication is gone
            }
            return metric(MALFORMED_TOTAL) >= target;
        });
        // the last of them can still be on their way, and the next case counts from here
        final long[] seen = {-1, System.nanoTime()};
        await("end of the counts of every " + what, () -> {
            final long now = metric(MALFORMED_TOTAL) + metric(REFUSED_TOTAL);
            if (now != seen[0]) {
                seen[0] = now;
                seen[1] = System.nanoTime();
            }
            return System.nanoTime() - seen[1] > TimeUnit.SECONDS.toNanos(2);
        });
    }

    @Test(timeout = 300_000)
    public void aMemberOutlivesFramesItCannotRead() throws Exception {
        startMember();
        final UnsafeBuffer otherSchema = message(999, 1, 1, new long[] {1});
        final int archiveVersion = io.aeron.archive.codecs.MessageHeaderDecoder.SCHEMA_VERSION;
        final int archiveConnect = io.aeron.archive.codecs.AuthConnectRequestDecoder.TEMPLATE_ID;
        final long[] connect = {1, 900 | (long) AeronArchive.Configuration.PROTOCOL_SEMANTIC_VERSION << 32};
        final int[] archive = {port(ClusterConfig.ARCHIVE_CONTROL_PORT_OFFSET),
            node.layout.archiveContext().controlStreamId()};
        malformed("frame of another schema", archive[0], archive[1], otherSchema);
        malformed("connect with no channel", archive[0], archive[1], message(ARCHIVE_SCHEMA, archiveConnect,
                archiveVersion, connect, "not a channel\n".repeat(50), "x", "test"));
        malformed("connect with a negative length", archive[0], archive[1], message(ARCHIVE_SCHEMA,
                archiveConnect, archiveVersion, connect, -16));
        malformed("connect with a bad channel parameter", archive[0], archive[1], message(ARCHIVE_SCHEMA,
                archiveConnect, archiveVersion, connect, "aeron:udp?endpoint=localhost:9|mtu=33", "x", "test"));
        malformed("connect with a bad term length", archive[0], archive[1], message(ARCHIVE_SCHEMA,
                archiveConnect, archiveVersion, connect, "aeron:udp?endpoint=localhost:9|term-length=64", "x", "test"));
        refusedChannels("connect with no port", archive[0], archive[1], message(ARCHIVE_SCHEMA,
                archiveConnect, archiveVersion, connect, NO_PORT, "x", "test"));
        malformed("connect with a long client name", archive[0], archive[1], message(ARCHIVE_SCHEMA,
                archiveConnect, archiveVersion, connect, "aeron:udp?endpoint=localhost:9", "x", "name".repeat(200)));
        // control session, correlation, recording, position, length, stream and io length, token
        malformed("replay with an unknown token", archive[0], archive[1], message(ARCHIVE_SCHEMA,
                io.aeron.archive.codecs.ReplayRequestDecoder.TEMPLATE_ID, archiveVersion,
                new long[] {77, 1, 0, 0, 100, 5, 1234}, "aeron:udp?control-mode=response|control=localhost:9"));

        final int clusterVersion = io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_VERSION;
        final long[] session = {1, 900 | (long) AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION << 32};
        final long[] query = {session[0], session[1], 0};
        final int[] ingress = {port(ClusterConfig.CLIENT_FACING_PORT_OFFSET), AeronCluster.Configuration.ingressStreamId(),
                io.aeron.cluster.codecs.SessionConnectRequestDecoder.TEMPLATE_ID};
        final int[] consensus = {port(ClusterConfig.MEMBER_FACING_PORT_OFFSET),
                io.aeron.cluster.ConsensusModule.Configuration.consensusStreamId(),
                io.aeron.cluster.codecs.BackupQueryDecoder.TEMPLATE_ID};
        for (final int[] cluster : new int[][] {ingress, consensus}) {
            final String at = " on cluster stream " + cluster[1];
            final long[] block = cluster == ingress ? session : query;
            malformed("frame of another schema" + at, cluster[0], cluster[1], otherSchema);
            malformed("connect with no channel" + at, cluster[0], cluster[1], message(CLUSTER_SCHEMA, cluster[2],
                    clusterVersion, block, "not a channel\n".repeat(50), "x", "test"));
            malformed("connect with a negative length" + at, cluster[0], cluster[1], message(CLUSTER_SCHEMA,
                    cluster[2], clusterVersion, block, -16));
            malformed("connect with an invalid endpoint" + at, cluster[0], cluster[1], message(CLUSTER_SCHEMA,
                    cluster[2], clusterVersion, block, "aeron:udp?endpoint=nocolon", "x", "test"));
            malformed("connect with no port" + at, cluster[0], cluster[1], message(CLUSTER_SCHEMA,
                    cluster[2], clusterVersion, block, NO_PORT, "x", "test"));
        }
        malformed("connect with a long client name", ingress[0], ingress[1], message(CLUSTER_SCHEMA, ingress[2],
                clusterVersion, session, "aeron:udp?endpoint=localhost:9", "x", "name".repeat(200)));

        // a login whose response channel nobody listens on: the archive ends the session and says so
        final long ended = metric(REFUSED_TOTAL);
        try (ExclusivePublication out = sender.addExclusivePublication(
                "aeron:udp?term-length=64k|endpoint=localhost:" + archive[0], archive[1])) {
            final UnsafeBuffer login = message(ARCHIVE_SCHEMA, archiveConnect, archiveVersion, connect,
                    "aeron:udp?endpoint=localhost:9", "x", "test");
            await("offer of a login", () -> out.offer(login) > 0);
            await("count of the ended session", () -> metric(REFUSED_TOTAL) == ended + 1);
        }

        final long lines = node.log().lines().filter(l -> l.contains("malformed client frame: ")).count();
        assertTrue("logged, a few times only: " + lines, lines >= 1 && lines <= 20);
        assertTrue("a logged line is bounded", node.log().lines()
                .filter(l -> l.contains("malformed client frame: ")).allMatch(l -> l.length() < 600));
        assertTrue("and is one line", node.log().lines().noneMatch(l -> l.startsWith("not a channel")));
        assertTrue("errors of the member: " + metric("core_aeron_errors_total"),
                metric("core_aeron_errors_total") < 10);
        stillServes();
    }

    /** One login that asks the archive for more memory than there is: the member ends, and is never left half running. */
    @Test(timeout = 300_000)
    public void anArchiveThatRanOutOfMemoryEndsTheMember() throws Exception {
        startMember();
        final long[] connect = {1, 900 | (long) AeronArchive.Configuration.PROTOCOL_SEMANTIC_VERSION << 32};
        try (ExclusivePublication out = sender.addExclusivePublication("aeron:udp?term-length=64k|endpoint=localhost:"
                + port(ClusterConfig.ARCHIVE_CONTROL_PORT_OFFSET), node.layout.archiveContext().controlStreamId())) {
            final UnsafeBuffer login = message(ARCHIVE_SCHEMA,
                    io.aeron.archive.codecs.AuthConnectRequestDecoder.TEMPLATE_ID,
                    io.aeron.archive.codecs.MessageHeaderDecoder.SCHEMA_VERSION, connect,
                    "aeron:udp?endpoint=localhost:9", Integer.MAX_VALUE);
            await("offer of a login", () -> out.offer(login) > 0);
            assertTrue("still up: " + tail(node.log()), node.engine.waitFor(20, TimeUnit.SECONDS));
        }
        assertEquals(tail(node.log()), AGENT_ERROR, node.engine.exitValue());
        assertTrue(node.log(), node.log().contains("FATAL (exit 4): agent archive-conductor"));
    }

    /** Sends {@code times} different messages to one of the member's remote subscriptions, each one counted. */
    private void varied(final String series, final int port, final int stream, final int times,
                        final java.util.function.IntFunction<UnsafeBuffer> message) throws Exception {
        final long before = metric(series);
        try (ExclusivePublication out = sender.addExclusivePublication(
                "aeron:udp?term-length=1m|endpoint=localhost:" + port, stream)) {
            for (int i = 0; i < times; i++) {
                final UnsafeBuffer next = message.apply(i);
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (out.offer(next) <= 0) {
                    assertUp("message " + i);
                    assertTrue("message " + i + " not taken", System.nanoTime() < deadline);
                    Thread.sleep(1);
                }
            }
            await("count of " + times + " in " + series, () -> metric(series) == before + times);
        }
    }

    /**
     * What a client sends to the member's own driver, {@link #REPEATS} times the same: it takes the stream the member
     * opened to it and refuses it, and it opens one that the driver cannot take.
     */
    @Test(timeout = 300_000)
    public void aMemberOutlivesFramesItsDriverReports() throws Exception {
        startMember(true, null);
        final String series = "core_driver_refused_channels_total";
        final long[] session = {1, 900 | (long) AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION << 32};
        try (DatagramSocket receiver = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"));
             ExclusivePublication out = sender.addExclusivePublication("aeron:udp?term-length=64k|endpoint=localhost:"
                     + port(ClusterConfig.CLIENT_FACING_PORT_OFFSET), AeronCluster.Configuration.ingressStreamId())) {
            final UnsafeBuffer connect = message(CLUSTER_SCHEMA,
                    io.aeron.cluster.codecs.SessionConnectRequestDecoder.TEMPLATE_ID,
                    io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_VERSION, session,
                    "aeron:udp?endpoint=127.0.0.1:" + receiver.getLocalPort(), "x", "test");
            await("offer of a connect", () -> out.offer(connect) > 0);
            receiver.setSoTimeout(20_000);
            final DatagramPacket packet = new DatagramPacket(new byte[2048], 2048);
            final ByteBuffer setup = ByteBuffer.wrap(packet.getData()).order(ByteOrder.LITTLE_ENDIAN);
            do {
                receiver.receive(packet);
            } while (setup.getShort(6) != 5); // session at 12, stream at 16, active term at 24
            final ByteBuffer status = ByteBuffer.allocate(36).order(ByteOrder.LITTLE_ENDIAN);
            status.putInt(36).putShort((short) 0).putShort((short) 3).putInt(setup.getInt(12)).putInt(setup.getInt(16))
                    .putInt(setup.getInt(24)).putInt(0).putInt(65_536).putLong(77);
            final byte[] why = "not wanted".getBytes(StandardCharsets.US_ASCII);
            final ByteBuffer refusal = ByteBuffer.allocate(40 + why.length).order(ByteOrder.LITTLE_ENDIAN);
            refusal.putInt(40 + why.length).putShort((short) 0).putShort((short) 4).putInt(setup.getInt(12))
                    .putInt(setup.getInt(16)).putLong(77).putLong(0).putInt(13).putInt(why.length).put(why);
            for (int i = 0; i < REPEATS; i++) {
                receiver.send(new DatagramPacket(status.array(), status.capacity(), packet.getSocketAddress()));
                receiver.send(new DatagramPacket(refusal.array(), refusal.capacity(), packet.getSocketAddress()));
                if (i % 20 == 19) {
                    Thread.sleep(1);
                }
            }
            await("count of the refusals", () -> metric(series) >= REPEATS * 9 / 10);

            // a stream whose packets are longer than its window: a first data frame, then its setup
            final long before = metric(MALFORMED_TOTAL);
            final ByteBuffer data = ByteBuffer.allocate(64).order(ByteOrder.LITTLE_ENDIAN);
            data.putInt(64).put((byte) 0).put((byte) 0xC0).putShort((short) 1).putInt(0).putInt(555)
                    .putInt(AeronCluster.Configuration.ingressStreamId()).putInt(1);
            final ByteBuffer opening = ByteBuffer.allocate(40).order(ByteOrder.LITTLE_ENDIAN);
            opening.putInt(40).putShort((short) 0).putShort((short) 5).putInt(0).putInt(555)
                    .putInt(AeronCluster.Configuration.ingressStreamId()).putInt(1).putInt(1).putInt(65_536)
                    .putInt(65_504).putInt(0);
            await("count of the openings", () -> {
                for (int i = 0; i < 20; i++) {
                    final ByteBuffer frame = i % 2 == 0 ? data : opening;
                    receiver.send(new DatagramPacket(frame.array(), frame.capacity(),
                            InetAddress.getByName("127.0.0.1"), port(ClusterConfig.CLIENT_FACING_PORT_OFFSET)));
                    Thread.sleep(1);
                }
                return metric(MALFORMED_TOTAL) >= before + REPEATS;
            });
        }
        assertEquals("none is an error of the member", 0, metric("core_aeron_errors_total"));
        stillServes();
    }

    /** What a client sends can differ every time and hold line breaks: the log stays small and has no line of its own. */
    @Test(timeout = 300_000)
    public void theLogStaysSmallWhateverAClientSends() throws Exception {
        startMember(true, null);
        final int[] archive = {port(ClusterConfig.ARCHIVE_CONTROL_PORT_OFFSET),
            node.layout.archiveContext().controlStreamId()};
        final int before = node.log().length();
        varied(REFUSED_TOTAL, archive[0], archive[1], 12_000, i -> message(ARCHIVE_SCHEMA,
                io.aeron.archive.codecs.StopReplayRequestDecoder.TEMPLATE_ID,
                io.aeron.archive.codecs.MessageHeaderDecoder.SCHEMA_VERSION, new long[] {1_000_000L + i, i, 5}));
        final String forged = "\nforged line ".repeat(60);
        final long[] login = {1, 900 | (long) AeronArchive.Configuration.PROTOCOL_SEMANTIC_VERSION << 32};
        varied(MALFORMED_TOTAL, archive[0], archive[1], 1_000, i -> message(ARCHIVE_SCHEMA,
                io.aeron.archive.codecs.AuthConnectRequestDecoder.TEMPLATE_ID,
                io.aeron.archive.codecs.MessageHeaderDecoder.SCHEMA_VERSION, login, i + " is no channel" + forged,
                "x", "test"));
        final long[] session = {1, 900 | (long) AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION << 32};
        for (final String channel : new String[] {" is no channel" + forged,
            "aeron:udp?endpoint=localhost:0|alias=%d" + forged}) {
            varied(MALFORMED_TOTAL, port(ClusterConfig.CLIENT_FACING_PORT_OFFSET),
                    AeronCluster.Configuration.ingressStreamId(), 1_000, i -> message(CLUSTER_SCHEMA,
                            io.aeron.cluster.codecs.SessionConnectRequestDecoder.TEMPLATE_ID,
                            io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_VERSION, session,
                            channel.contains("%d") ? channel.formatted(i) : i + channel, "x", "\nforged line"));
        }
        final String log = node.log();
        assertTrue("the log grew by " + (log.length() - before), log.length() - before < 50_000);
        assertTrue("a client wrote a line of its own", log.lines().noneMatch(l -> l.startsWith("forged line")));
        assertEquals("none is an error of the member", 0, metric("core_aeron_errors_total"));
    }

    /** An agent that ends without an Error reports nothing to anyone; the member still ends, and says which it was. */
    @Test(timeout = 300_000)
    public void anAgentOfARunningMemberThatEndedEndsIt() throws Exception {
        final Path agent = Files.createTempDirectory("core-interrupted-agent-").resolve("name");
        try {
            startMember(false, agent);
            Files.writeString(agent, "archive-conductor");
            node.engine.waitFor(30, TimeUnit.SECONDS);
        } finally {
            Files.deleteIfExists(agent);
            Files.delete(agent.getParent());
        }
        assertTrue("still up: " + tail(node.log()), node.engine.waitFor(30, TimeUnit.SECONDS));
        assertEquals(tail(node.log()), 1, node.engine.exitValue());
        assertTrue(node.log(), node.log().contains("agent archive-conductor ended while the process runs"));
    }

    /** Two reports of each failure, every one with ids of its own: no two in a row are the same. */
    @Test(timeout = 120_000)
    public void aReplayThatFailsAgainAndAgainEndsTheMember() throws Exception {
        final String log = repeated("replay-loop", 1, HOT_LOOP);
        assertTrue(tail(log), log.contains("Aeron errors of one kind within 30 s")
                && log.contains("replayPosition=# (segmentFilePosition=#"));
    }

    private String repeated(final String kind, final int times, final int expectedExit) throws Exception {
        return repeated(kind, times, expectedExit, false);
    }

    /** @param journal the child's streams are what its JOURNAL_STREAM names, as systemd connects them to its journal */
    private String repeated(final String kind, final int times, final int expectedExit, final boolean journal)
            throws Exception {
        final Path log = Files.createTempFile("core-error-handler-", ".log");
        final ProcessBuilder pb = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx48m", "-cp", System.getProperty("java.class.path"), ErrorHandlerMain.class.getName(), kind,
                Integer.toString(times));
        pb.environment().putAll(KitTestSettings.MEMBER);
        pb.environment().put("CLUSTER_PORT_STRIDE", "0");
        pb.environment().remove("JOURNAL_STREAM");
        if (journal) {
            Files.writeString(log, "");
            pb.environment().put("JOURNAL_STREAM", Files.getAttribute(log, "unix:dev") + ":"
                    + Files.getAttribute(log, "unix:ino"));
        }
        final Process p = pb.redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue("no exit: " + Files.readString(log), p.waitFor(60, TimeUnit.SECONDS));
            assertEquals(times + " of kind " + kind + ": " + tail(Files.readString(log)), expectedExit, p.exitValue());
            return Files.readString(log);
        } finally {
            p.destroyForcibly();
            Files.delete(log);
        }
    }

    @Test(timeout = 300_000)
    public void theMembersOwnRepeatedErrorStillEndsIt() throws Exception {
        repeated("exception", 150, 0);
        repeated("exception", 250, HOT_LOOP);
        // an archive's own fault has the type of a refusal's report and still counts
        repeated("event", 250, HOT_LOOP);
        // as do a fault behind a frame that was read, a driver out of space, and a bad channel of its own
        repeated("work", 250, HOT_LOOP);
        repeated("storage", 250, HOT_LOOP);
        repeated("counter", 250, HOT_LOOP);
        repeated("client-closed", 250, HOT_LOOP);
        repeated("cut", 250, 0);
        repeated("channel", 250, HOT_LOOP);
        repeated("log", 250, HOT_LOOP);
    }

    /** An agent that cannot go on ends the member at once: an Error with 4, any other end of its thread with 1. */
    @Test(timeout = 300_000)
    public void anAgentThatEndedEndsTheMember() throws Exception {
        final String line = "FATAL (exit 4): agent ";
        assertTrue(repeated("memory", 1, AGENT_ERROR).contains(line + "main ended by java.lang.OutOfMemoryError: Java heap"));
        assertTrue(repeated("no-heap", 1, AGENT_ERROR).contains(line + "main ended by java.lang.OutOfMemoryError"));
        assertTrue(repeated("agent-report-fails", 1, AGENT_ERROR).contains(line + "test-agent ended by "));
        assertTrue(repeated("agent-ends", 1, 1).contains("agent test-agent ended while the process runs"));
        repeated("agent-closed", 1, 0);
    }

    /** The line is written past System.err: with its priority in the systemd journal, with its time elsewhere. */
    @Test(timeout = 60_000)
    public void theFatalLineStartsWithItsPriorityInTheJournalAndWithItsTimeElsewhere() throws Exception {
        final String text = " node FATAL \\(exit 4\\): agent main ended by java\\.lang\\.OutOfMemoryError.*";
        final String journal = repeated("memory", 1, AGENT_ERROR, true);
        assertEquals(journal, 1, journal.lines().filter(l -> l.matches("<2>[A-Z][A-Za-z ]*" + text)).count());
        final String file = repeated("memory", 1, AGENT_ERROR, false);
        assertEquals(file, 1, file.lines().filter(l -> l.matches(
                "\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d\\.\\d{3}Z [A-Z][A-Za-z ]*" + text)).count());
    }

    /** Whatever the timing: an agent the member closes is no fault, one that ends during another's close is. */
    @Test(timeout = 300_000)
    public void aClosedAgentIsNeverTakenForOneThatEnded() throws Exception {
        repeated("agent-closed-at-once", 20_000, 0);
        assertTrue(repeated("agent-ends-in-a-close", 1, 1).contains("agent test-agent ended while the process runs"));
    }
}
