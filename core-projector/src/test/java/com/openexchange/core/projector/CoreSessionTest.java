// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.cluster.auth.AuthKeyTable;
import com.openexchange.cluster.auth.ClusterAuthenticator;
import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.auth.CoreAuth;
import com.openexchange.core.infrastructure.generated.AdminAckEncoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CoreBehindCause;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionDecoder;
import com.openexchange.core.infrastructure.generated.StartCheckReportDecoder;
import com.openexchange.core.infrastructure.generated.StartCheckStateEncoder;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Test;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The projector's core session against a one-member cluster whose service answers as the core does. */
public class CoreSessionTest {

    private static final String KEY = "9001:PROJECTOR:" + "cd".repeat(32);

    private final ProjectorProcesses procs = new ProjectorProcesses();
    private final ProjectorState state = new ProjectorState();
    private final AtomicInteger reads = new AtomicInteger();
    private volatile CoreSession.MoneyDatabase database = times -> {
        final long[] out = new long[times.length];
        for (int i = 0; i < out.length; i++) {
            out[i] = times[i] / 10;
        }
        return out;
    };
    private MediaDriver driver;
    private CoreSession session;
    private Thread thread;
    private Core core;

    @After
    public void cleanUp() throws Exception {
        if (session != null) {
            session.stop();
            thread.interrupt();
            thread.join(10_000);
            assertTrue("the session ends when it is told to", !thread.isAlive());
        }
        CloseHelper.quietClose(driver);
        if (core != null) {
            core.close();
        }
        procs.close();
    }

    private void startSession(final int ingressPort) {
        driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(procs.shmName("projector-session-").toString())
                .threadingMode(ThreadingMode.SHARED).termBufferSparseFile(true)
                .dirDeleteOnStart(true).dirDeleteOnShutdown(true));
        final CoreSessionSettings settings = CoreSessionSettings.from(name -> CoreSessionSettings.INGRESS_ENV.equals(name)
                ? "0=localhost:" + ingressPort : KEY);
        session = new CoreSession(settings, "localhost", driver.aeronDirectoryName(), state, times -> {
            reads.incrementAndGet();
            return database.highestBefore(times);
        }, null);
        thread = new Thread(session, "test-core-session");
        thread.start();
    }

    private static void await(final String what, final BooleanSupplier done) throws InterruptedException {
        InProcessProjector.await(done, 40_000, () -> what);
    }

    @Test(timeout = 180_000)
    public void answersEveryOpenCheckOnceASecondUntilItEnds() throws Exception {
        core = new Core(procs.dir("session-core-"), procs.shmName("session-core-").toString());
        startSession(core.ingressPort);
        await("registered", () -> state.coreConnected);
        assertEquals("the class it says is the class of its key", List.of("PROJECTOR as PROJECTOR"),
                List.copyOf(core.registrations));
        Thread.sleep(1_500);
        assertEquals("no check, no report", 0, core.reports.size());

        core.announce("3@30 5@50");
        await("the first answers", () -> core.reports.size() >= 3);
        final long first = core.reportNs.get(0);
        final long third = core.reportNs.get(2);
        assertTrue("one a second: " + (third - first), third - first > 1_800_000_000L && third - first < 4_000_000_000L);
        assertEquals("every open check, the newest last", "MONEY 3@30=3 5@50=5", core.reports.get(0));
        assertEquals(2, state.startChecksOpen);

        core.announce("3@30 5@50 6@60");
        await("the new check is in the answer", () -> core.reports.contains("MONEY 3@30=3 5@50=5 6@60=6"));

        core.announce("");
        await("the end is seen", () -> state.startChecksOpen == 0);
        final int sent = core.reports.size();
        Thread.sleep(2_500);
        assertTrue("silent after the end", core.reports.size() <= sent + 1);
    }

    @Test(timeout = 180_000)
    public void neverAnswersFromADatabaseItCouldNotReadAndGoesOnWhenItCanAgain() throws Exception {
        final CoreSession.MoneyDatabase good = database;
        database = times -> {
            throw new java.sql.SQLException("no connection");
        };
        core = new Core(procs.dir("session-core-"), procs.shmName("session-core-").toString());
        core.announce("1@10 2@20");
        startSession(core.ingressPort);
        await("it tried", () -> state.startCheckReadFailures >= 2);
        assertEquals(0, core.reports.size());

        final long before = state.startCheckReadFailures;
        database = times -> new long[] {PostgresMoneyJournalStore.CANNOT_TELL, 2};
        await("one part that cannot tell", () -> state.startCheckReadFailures >= before + 2);
        assertEquals("no half answer", 0, core.reports.size());

        final java.util.concurrent.CountDownLatch hang = new java.util.concurrent.CountDownLatch(1);
        database = times -> {
            hang.await();
            return good.highestBefore(times);
        };
        final int asked = reads.get();
        await("a read that hangs", () -> reads.get() > asked);
        Thread.sleep(12_000); // longer than the cluster keeps a silent session
        assertTrue("does not cost the session", state.coreConnected);
        assertEquals(1, core.registrations.size());
        assertEquals(0, core.reports.size());
        core.announce("1@10 2@20 3@30");
        await("the change is seen meanwhile", () -> state.startChecksOpen == 3);
        hang.countDown();
        await("answered", () -> !core.reports.isEmpty());
        assertEquals("not with the read for the checks of before", "MONEY 1@10=1 2@20=2 3@30=3", core.reports.get(0));
    }

    /** The core is away, then there, then away and there again: the session comes back by itself every time. */
    @Test(timeout = 240_000)
    public void aCoreThatIsAwayIsTriedAgainAndToldWhatItAsks() throws Exception {
        final int port = Core.portBlock();
        startSession(port);
        Thread.sleep(6_000);
        assertTrue(!state.coreConnected && thread.isAlive());
        final Path dir = procs.dir("session-core-");
        core = new Core(dir, procs.shmName("session-core-").toString(), port);
        core.announce("1@10");
        await("answered after it came", () -> !core.reports.isEmpty());

        core.close();
        await("the loss is seen", () -> !state.coreConnected);
        assertEquals("a check of a core that is away is not open here", 0, state.startChecksOpen);
        core = new Core(procs.dir("session-core-"), procs.shmName("session-core-").toString(), port);
        core.announce("7@70");
        await("answered after it came back", () -> !core.reports.isEmpty());
        assertEquals("MONEY 7@70=7", core.reports.get(0));
    }

    /** One member; its service acks a registration, tells the announced checks, and records reports. */
    private static final class Core implements ClusteredService, AutoCloseable {
        final int ingressPort;
        final List<String> registrations = new CopyOnWriteArrayList<>();
        final List<String> reports = new CopyOnWriteArrayList<>();
        final List<Long> reportNs = new CopyOnWriteArrayList<>();
        private final ConcurrentLinkedQueue<String> announcements = new ConcurrentLinkedQueue<>();
        private volatile String checks = "";
        private Cluster cluster;
        private final ClusteredMediaDriver driver;
        private final ClusteredServiceContainer container;
        private final UnsafeBuffer out = new UnsafeBuffer(new byte[512]);
        private final MessageHeaderEncoder header = new MessageHeaderEncoder();

        static int portBlock() {
            return ProjectorProcesses.freePort();
        }

        Core(final Path dir, final String aeronDir) {
            this(dir, aeronDir, portBlock());
        }

        Core(final Path dir, final String aeronDir, final int ingressPort) {
            this.ingressPort = ingressPort;
            final int archivePort = ProjectorProcesses.freePort();
            final AuthKeyTable keys = AuthKeyTable.fromSpec(KEY + "::users=*", CoreAuth.POLICY);
            driver = ClusteredMediaDriver.launch(
                    new MediaDriver.Context().aeronDirectoryName(aeronDir).threadingMode(ThreadingMode.SHARED)
                            .termBufferSparseFile(true).dirDeleteOnStart(true).dirDeleteOnShutdown(true),
                    new Archive.Context().aeronDirectoryName(aeronDir).archiveDir(dir.resolve("archive").toFile())
                            .controlChannel("aeron:udp?endpoint=localhost:" + archivePort)
                            .localControlChannel("aeron:ipc").recordingEventsEnabled(false)
                            .replicationChannel("aeron:udp?endpoint=localhost:0")
                            .threadingMode(ArchiveThreadingMode.SHARED),
                    new ConsensusModule.Context().aeronDirectoryName(aeronDir).clusterDir(dir.resolve("cluster").toFile())
                            .clusterMemberId(0).appointedLeaderId(0)
                            .clusterMembers("0,localhost:" + ingressPort + ",localhost:" + ProjectorProcesses.freePort()
                                    + ",localhost:" + ProjectorProcesses.freePort() + ",localhost:0,localhost:" + archivePort)
                            .ingressChannel("aeron:udp?term-length=64k").replicationChannel("aeron:udp?endpoint=localhost:0")
                            .authenticatorSupplier(() -> ClusterAuthenticator.forSessions(keys,
                                    ClusterAuthenticator.DEFAULT_MAX_PENDING, () -> 1_000L)));
            container = ClusteredServiceContainer.launch(new ClusteredServiceContainer.Context()
                    .aeronDirectoryName(aeronDir).clusterDir(dir.resolve("cluster").toFile()).clusteredService(this));
        }

        /** {@code term@time} of each open check, oldest first; empty: none is open. */
        void announce(final String what) {
            checks = what;
            announcements.add(what);
        }

        private void tell(final ClientSession to, final String what) {
            final String[] list = what.isEmpty() ? new String[0] : what.split(" ");
            final StartCheckStateEncoder e = new StartCheckStateEncoder().wrapAndApplyHeader(out, 0, header).atUs(1)
                    .logPosition(1).checksDropped(BoolFlag.FALSE).behindCause(CoreBehindCause.NONE).behindSeq(0)
                    .behindOrderId(0).behindSinceUs(0);
            e.openParts().clear().money(list.length > 0);
            e.olderParts().clear();
            final StartCheckStateEncoder.ChecksEncoder group = e.checksCount(list.length);
            for (final String c : list) {
                group.next().term(Long.parseLong(c.split("@")[0])).checkTimeUs(Long.parseLong(c.split("@")[1]));
            }
            offer(to, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }

        private void offer(final ClientSession to, final int length) {
            while (to.offer(out, 0, length) < 0 && !to.isClosing()) {
                cluster.idleStrategy().idle();
            }
        }

        @Override
        public void onSessionMessage(final ClientSession from, final long timestamp, final DirectBuffer buffer,
                                     final int offset, final int length, final Header h) {
            final MessageHeaderDecoder in = new MessageHeaderDecoder().wrap(buffer, offset);
            if (in.templateId() == RegisterSessionDecoder.TEMPLATE_ID) {
                final RegisterSessionDecoder r = new RegisterSessionDecoder().wrapAndApplyHeader(buffer, offset, in);
                registrations.add(r.sessionClass() + " as "
                        + ClusterPrincipal.decode(from.encodedPrincipal()).sessionClass());
                final AdminAckEncoder ack = new AdminAckEncoder().wrapAndApplyHeader(out, 0, header)
                        .correlationId(r.correlationId()).refTemplateId(RegisterSessionDecoder.TEMPLATE_ID)
                        // the core refuses a session that does not say it is resumable
                        .result(r.resumable() == BoolFlag.TRUE ? AdminResult.ACCEPTED : AdminResult.REJECTED).reason((short) 0);
                offer(from, MessageHeaderEncoder.ENCODED_LENGTH + ack.encodedLength());
                if (r.resumable() != BoolFlag.TRUE) {
                    return;
                }
                tell(from, checks);
                cluster.scheduleTimer(1, timestamp + 50);
            } else if (in.templateId() == StartCheckReportDecoder.TEMPLATE_ID) {
                final StartCheckReportDecoder r = new StartCheckReportDecoder().wrapAndApplyHeader(buffer, offset, in);
                final StringBuilder sb = new StringBuilder(r.part().name());
                for (final StartCheckReportDecoder.ChecksDecoder c : r.checks()) {
                    sb.append(' ').append(c.term()).append('@').append(c.checkTimeUs()).append('=').append(c.value());
                }
                assertEquals("the frame is exactly its length", length, MessageHeaderDecoder.ENCODED_LENGTH + r.encodedLength());
                reportNs.add(System.nanoTime());
                reports.add(sb.toString());
            } else {
                reports.add("template " + in.templateId());
            }
        }

        @Override
        public void onStart(final Cluster c, final Image snapshot) {
            cluster = c;
        }

        @Override
        public void onSessionOpen(final ClientSession s, final long timestamp) { }

        @Override
        public void onSessionClose(final ClientSession s, final long timestamp, final CloseReason reason) { }

        @Override
        public void onTimerEvent(final long correlationId, final long timestamp) {
            // a service may offer from a log entry only, so an announcement waits for the next tick
            for (String next = announcements.poll(); next != null; next = announcements.poll()) {
                final String what = next;
                cluster.forEachClientSession(s -> tell(s, what));
            }
            cluster.scheduleTimer(1, timestamp + 50);
        }

        @Override
        public void onTakeSnapshot(final ExclusivePublication p) { }

        @Override
        public void onRoleChange(final Cluster.Role role) { }

        @Override
        public void onTerminate(final Cluster c) { }

        @Override
        public void close() {
            CloseHelper.quietClose(container);
            CloseHelper.quietClose(driver);
        }
    }
}
