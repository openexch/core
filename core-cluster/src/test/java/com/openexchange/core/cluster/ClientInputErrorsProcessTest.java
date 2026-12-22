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
import java.net.HttpURLConnection;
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
            assertTrue("no " + what + " within 60 s: " + node.log(), System.nanoTime() < deadline);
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
        node = rig.new Node("client-input-", PORT_BASE);
        node.startDriver();
        node.startEngine(Map.of(), List.of());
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
        }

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

    private String repeated(final String kind, final int times, final int expectedExit) throws Exception {
        final Path log = Files.createTempFile("core-error-handler-", ".log");
        final ProcessBuilder pb = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx48m", "-cp", System.getProperty("java.class.path"), ErrorHandlerMain.class.getName(), kind,
                Integer.toString(times));
        pb.environment().putAll(KitTestSettings.MEMBER);
        pb.environment().put("CLUSTER_PORT_STRIDE", "0");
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
        assertTrue(repeated("agent-ends", 1, 1).contains("agent test-agent ended while the member runs"));
        repeated("agent-closed", 1, 0);
    }
}
