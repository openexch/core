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
import org.junit.After;
import org.junit.Before;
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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Three real member processes, production entry point; in one of them the archive records nothing any more while the
 * process, the consensus module and the media driver run on: its recorder thread is suspended by a debugger, which is
 * what a write that never returns looks like from outside.
 */
public class StuckArchiveProcessTest {

    private static final int PORT_BASE = 29_400;
    private static final int STRIDE = 100;
    private static final long ONE = 100_000_000L;
    private static final long DEAD_MS = 12_000;
    private static final long HOLD_MS = 90_000;
    private static final String STALLED = "core_cluster_log_recording_stalled_seconds";

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    private final Process[] members = new Process[3];
    private final int[] runs = new int[3];
    private final List<Session> sessions = new ArrayList<>();
    private final Encoders enc = new Encoders();
    private final String shm = "/dev/shm/aeron-stuck-archive-" + System.nanoTime();
    private Path work;
    private MediaDriver driver;
    private Session tool;
    private long deposits;
    private String logWindow;

    @Before
    public void driver() {
        work = tmp.getRoot().toPath();
        driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(shm + "-client")
                .threadingMode(ThreadingMode.SHARED).termBufferSparseFile(true)
                .dirDeleteOnStart(true).dirDeleteOnShutdown(true));
    }

    @After
    public void stop() throws Exception {
        sessions.forEach(s -> CloseHelper.quietClose(s.client));
        for (final Process p : members) {
            if (p != null) {
                p.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }
        CloseHelper.quietClose(driver);
        for (int i = 0; i < 3; i++) {
            org.agrona.IoUtil.delete(new java.io.File(shm + "-" + i), true); // a killed member leaves it
        }
    }

    @Test(timeout = 600_000)
    public void aLeaderWhoseArchiveRecordsNothingIsReplaced() throws Exception {
        open();
        final int leader = leader();
        final long before = acked();
        final RecorderHold hold = new RecorderHold(jdwpPort(leader));
        final long t0 = System.nanoTime();
        final List<String> seen = new ArrayList<>();
        final List<Long> stalled = new ArrayList<>();
        long nextLook = 10_000;
        while (members[leader].isAlive() && ms(t0) < HOLD_MS) {
            offerOne();
            Thread.sleep(10);
            if (ms(t0) >= nextLook) {
                nextLook += 10_000;
                stalled.add(metric(leader, STALLED));
                final StringBuilder at = new StringBuilder().append(ms(t0) / 1_000).append(" s: acked ")
                        .append(acked() - before);
                for (int i = 0; i < 3; i++) {
                    at.append(" | member ").append(i).append(i == leader ? " (held)" : "").append(" role ")
                            .append(metric(i, "core_cluster_role")).append(" log ").append(metric(i, "core_log_position"))
                            .append(" stalled ").append(metric(i, STALLED))
                            .append(" /health ").append(status(i, "/health")).append(" /ready ").append(status(i, "/ready"));
                }
                seen.add(at.toString());
                System.out.println("[stuck archive] " + at);
            }
        }
        final long exitMs = ms(t0);
        final long ackedHeld = acked() - before;
        assertTrue("the leader's archive recorded nothing for " + exitMs + " ms and it still runs: role "
                + metric(leader, "core_cluster_role") + ", deposits acknowledged meanwhile " + ackedHeld + "\n"
                + String.join("\n", seen), !members[leader].isAlive());
        final String out = Files.readString(log(leader, runs[leader]));
        hold.close();
        assertEquals("the lifecycle's fatal exit: " + tail(leader), 1, members[leader].exitValue());
        assertTrue("its own text: " + tail(leader), out.contains("CLUSTER LOG RECORDING STUCK"));
        assertTrue("not before the limit: " + exitMs, exitMs >= 29_000);
        assertTrue("the waiting time is on /metrics long before the exit: " + stalled,
                stalled.size() >= 2 && stalled.get(0) >= 5 && stalled.get(0) <= 10 && stalled.get(1) >= 15);

        await("another leader", () -> leader() >= 0 && leader() != leader);
        final long ledMs = ms(t0);
        deposit(200);
        quiet(DEAD_MS);
        launch(leader);
        await("the member returns", () -> status(leader, "/ready") == 200);
        deposit(50);
        await("every member at one position and one money sequence", this::level);
        System.out.println("GREEN stuck archive: leader " + leader + " exited 1 after " + exitMs + " ms, member "
                + leader() + " led at " + ledMs + " ms, " + acked() + " deposits acknowledged, the member returned level");
    }

    /** A follower: the exchange goes on without it, and it does not stay behind in silence. */
    @Test(timeout = 600_000)
    public void aFollowerWhoseArchiveRecordsNothingEndsAndTheExchangeGoesOn() throws Exception {
        open();
        final int follower = (leader() + 1) % 3;
        final RecorderHold hold = new RecorderHold(jdwpPort(follower));
        final long t0 = System.nanoTime();
        long longest = 0;
        while (members[follower].isAlive() && ms(t0) < HOLD_MS) {
            final long one = System.nanoTime();
            deposit(1);
            longest = Math.max(longest, ms(one));
            Thread.sleep(10);
        }
        final long exitMs = ms(t0);
        assertTrue("the follower's archive recorded nothing for " + exitMs + " ms and it still runs",
                !members[follower].isAlive());
        final String out = Files.readString(log(follower, runs[follower]));
        hold.close();
        assertEquals("the lifecycle's fatal exit: " + tail(follower), 1, members[follower].exitValue());
        assertTrue("its own text: " + tail(follower), out.contains("CLUSTER LOG RECORDING STUCK"));
        assertTrue("the follower's limit: " + exitMs, exitMs >= 9_000 && exitMs < 20_000);
        System.out.println("GREEN stuck archive: follower " + follower + " exited 1 after " + exitMs
                + " ms, the longest deposit meanwhile " + longest + " ms");
    }

    /**
     * The log does not wait for its slowest follower: one that records nothing takes no more than its receiver window, and
     * the leader goes on without it. A 64 KiB window here, so that it is full at once and the follower loses the log.
     */
    @Test(timeout = 600_000)
    public void aFollowerWhoseWindowIsFullHoldsNobodyAndEnds() throws Exception {
        logWindow = "64k";
        open();
        // a machine that stands still for a second costs the leader its lead; then this says nothing and is done again
        for (int left = 3; !aFollowerWhoseWindowIsFull(); ) {
            assertTrue("the lead changed each time, so a stuck follower costs the leader its lead", --left > 0);
        }
    }

    /** False when the lead changed meanwhile. */
    private boolean aFollowerWhoseWindowIsFull() throws Exception {
        final int leads = leader();
        final long term = tool.client.leadershipTermId();
        final int follower = (leads + 1) % 3;
        final RecorderHold hold = new RecorderHold(jdwpPort(follower));
        final long t0 = System.nanoTime();
        long longest = 0;
        long last = acked();
        long movedMs = 0;
        long exitMs = -1;
        final long logBefore = metric(leads, "core_log_position");
        while (ms(t0) < (exitMs < 0 ? HOLD_MS : exitMs + 10_000)) {
            offerOne();
            Thread.sleep(2);
            if (acked() > last) {
                longest = Math.max(longest, ms(t0) - movedMs);
                last = acked();
                movedMs = ms(t0);
            }
            if (exitMs < 0 && !members[follower].isAlive()) {
                exitMs = ms(t0);
            }
        }
        longest = Math.max(longest, ms(t0) - movedMs);
        assertTrue("the follower's archive recorded nothing for " + HOLD_MS + " ms, it still runs, and the last deposit"
                + " was acknowledged at " + movedMs + " ms", exitMs >= 0);
        hold.close();
        final long logAfter = metric(leads, "core_log_position");
        System.out.println("[stuck archive] follower " + follower + " exited after " + exitMs + " ms, no deposit was"
                + " acknowledged for " + longest + " ms, the last one at " + movedMs + " ms");
        assertEquals("the lifecycle's fatal exit: " + tail(follower), 1, members[follower].exitValue());
        await("a leader", () -> leader() >= 0);
        deposit(1); // the exchange goes on, under the same leader or the next
        final boolean oneLeader = tool.client.leadershipTermId() == term && leader() == leads;
        if (oneLeader) {
            assertTrue("the log went past the window, or this shows nothing: " + (logAfter - logBefore),
                    logAfter - logBefore > 2 * 64 * 1024);
            assertTrue("nobody waits for it: " + longest, longest < 2_000);
            assertTrue("the exchange goes on once the member ended: " + movedMs, movedMs > exitMs + 8_000);
        } else {
            System.out.println("[stuck archive] the lead changed: member " + leads + " in term " + term + ", now member " + leader()
                    + " in term " + tool.client.leadershipTermId() + tail(leads) + tail(leader()));
        }
        launch(follower);
        await("the member returns", () -> status(follower, "/ready") == 200);
        await("every member at one position and one money sequence", this::level);
        return oneLeader;
    }

    /** The third member is away: nothing is committed without the held follower, so its exit would free nobody. */
    @Test(timeout = 600_000)
    public void aFollowerTheQuorumNeedsKeepsTheLongLimit() throws Exception {
        open();
        final int follower = (leader() + 1) % 3;
        final int away = 3 - leader() - follower;
        members[away].destroyForcibly().waitFor();
        deposit(50);
        try (RecorderHold hold = new RecorderHold(jdwpPort(follower))) {
            final long exitMs = exitUnderLoad(follower);
            assertTrue("the long limit: " + exitMs, exitMs >= 29_000);
            System.out.println("GREEN stuck archive: the follower the quorum needs exited after " + exitMs + " ms");
        }
        quiet(DEAD_MS);
        launch(away);
        launch(follower);
        everybodyReturns();
    }

    /**
     * The lead is lost while the follower's time runs; then the others need it for a quorum, and no election ends it. Its
     * window is full before that and the log has ended long before the limit: it is found stuck all the same.
     */
    @Test(timeout = 600_000)
    public void aLeaderThatDiesWhileAFollowerIsStuckLeavesItTheLongLimit() throws Exception {
        logWindow = "64k";
        open();
        final int first = leader();
        final int follower = (first + 1) % 3;
        try (RecorderHold hold = new RecorderHold(jdwpPort(follower))) {
            final long t0 = System.nanoTime();
            while (ms(t0) < 6_000) {
                offerOne();
                Thread.sleep(10);
            }
            members[first].destroyForcibly().waitFor();
            final long exitMs = 6_000 + exitUnderLoad(follower);
            System.out.println("[stuck archive] the leader died at 6 s, the follower exited after " + exitMs + " ms");
            assertTrue("the long limit: " + exitMs, exitMs >= 29_000);
        }
        quiet(DEAD_MS);
        launch(first);
        launch(follower);
        everybodyReturns();
    }

    /** One slow disk under both: they end, the exchange stands as it did with them, and their return brings it back. */
    @Test(timeout = 600_000)
    public void bothFollowersStuckReturnAndTheExchangeGoesOn() throws Exception {
        open();
        final int[] held = {(leader() + 1) % 3, (leader() + 2) % 3};
        final long[] exitMs = {-1, -1};
        try (RecorderHold a = new RecorderHold(jdwpPort(held[0])); RecorderHold b = new RecorderHold(jdwpPort(held[1]))) {
            final long t0 = System.nanoTime();
            while ((exitMs[0] < 0 || exitMs[1] < 0) && ms(t0) < HOLD_MS) {
                offerOne();
                Thread.sleep(10);
                for (int i = 0; i < 2; i++) {
                    if (exitMs[i] < 0 && !members[held[i]].isAlive()) {
                        exitMs[i] = ms(t0);
                    }
                }
            }
        }
        System.out.println("[stuck archive] both followers held: exits after " + exitMs[0] + " and " + exitMs[1] + " ms");
        assertTrue("both ended", exitMs[0] >= 9_000 && exitMs[1] >= 9_000);
        quiet(DEAD_MS);
        launch(held[0]);
        launch(held[1]);
        everybodyReturns();
    }

    /** A pause of 17 s ends a follower; restarted as the unit does it, it is back by itself. */
    @Test(timeout = 600_000)
    public void aFollowerThatEndedInALongPauseComesBackByItself() throws Exception {
        open();
        final int follower = (leader() + 1) % 3;
        final RecorderHold hold = new RecorderHold(jdwpPort(follower));
        final long t0 = System.nanoTime();
        long restartMs = 2_000; // Restart=on-failure, RestartSec=2s, a backoff to 60 s
        long downSince = -1;
        boolean released = false;
        int starts = 0;
        while (ms(t0) < 17_000 || !members[follower].isAlive() || status(follower, "/ready") != 200) {
            assertTrue("back within 120 s, starts " + starts + tail(follower), ms(t0) < 120_000);
            if (!released && ms(t0) >= 17_000) {
                hold.close();
                released = true;
            }
            offerOne();
            Thread.sleep(10);
            if (members[follower].isAlive()) {
                downSince = -1;
            } else if (downSince < 0) {
                downSince = ms(t0);
            } else if (ms(t0) - downSince >= restartMs) {
                System.out.println("[stuck archive] down at " + downSince + " ms, last words:"
                        + tail(follower).lines().filter(l -> l.contains("FATAL") || l.contains("refus")
                        || l.contains("active")).reduce("", (x, y) -> x + "\n    " + y));
                launch(follower);
                starts++;
                restartMs = Math.min(60_000, restartMs * 2);
                downSince = -1;
            }
        }
        final long backMs = ms(t0);
        assertTrue("it ended and was started again", starts >= 1);
        everybodyReturns();
        System.out.println("GREEN stuck archive: after a 17 s pause the follower was ready at " + backMs + " ms, starts "
                + starts);
    }

    private long exitUnderLoad(final int member) throws InterruptedException {
        final long t0 = System.nanoTime();
        while (members[member].isAlive() && ms(t0) < HOLD_MS) {
            offerOne();
            Thread.sleep(10);
        }
        assertTrue("member " + member + " ended" + tail(member), !members[member].isAlive());
        final long exitMs = ms(t0);
        assertTrue("its own text" + tail(member), tail(member).contains("CLUSTER LOG RECORDING STUCK"));
        return exitMs;
    }

    /** A leader, three ready members, new deposits, one position. The old sessions may have run out. */
    private void everybodyReturns() throws Exception {
        sessions.forEach(x -> CloseHelper.quietClose(x.client));
        sessions.clear();
        await("three ready members", () -> leader() >= 0 && status(0, "/ready") == 200 && status(1, "/ready") == 200
                && status(2, "/ready") == 200);
        final long before = metric(0, "core_journal_seq");
        CoreRestoreRig.passStartCheck(driver.aeronDirectoryName(), endpoints()); // a majority may have been away: no projector
        tool = session(SessionClass.TOOL);
        final long until = deposits + 50;
        await("deposits taken", () -> deposits >= until || offerOne() && deposits >= until);
        await("every member at one position and one money sequence", this::level);
        assertTrue("the exchange goes on: " + before, metric(0, "core_journal_seq") > before);
    }

    /** What must end no member: a catch-up from far behind, and then a cluster in which nothing happens. */
    @Test(timeout = 600_000)
    public void aMemberThatCatchesUpAndAnIdleClusterEndNothing() throws Exception {
        open();
        final int follower = (leader() + 1) % 3;
        members[follower].destroyForcibly().waitFor();
        final long t0 = System.nanoTime();
        while (ms(t0) < DEAD_MS || deposits < 20_000) {
            deposit(100);
        }
        launch(follower);
        await("the member returns", () -> status(follower, "/ready") == 200);
        await("every member at one position and one money sequence", this::level);
        sessions.forEach(s -> CloseHelper.quietClose(s.client)); // no keep-alive, no message: nothing is logged
        sessions.clear();
        Thread.sleep(75_000);
        for (int i = 0; i < 3; i++) {
            assertTrue("member " + i + " runs: " + tail(i), members[i].isAlive());
            assertEquals("nothing waits on member " + i, 0, metric(i, STALLED));
            assertTrue("no word of a stuck archive: " + tail(i),
                    !Files.readString(log(i, runs[i])).contains("CLUSTER LOG RECORDING"));
        }
        System.out.println("GREEN stuck archive: member " + follower + " caught up " + deposits
                + " deposits and three members idled for 75 s, no exit");
    }

    // ------------------------------------------------------------------------------------------------ the exchange

    private void open() throws Exception {
        for (int i = 0; i < 3; i++) {
            launch(i);
        }
        await("a leader", () -> leader() >= 0);
        // Members that have just started may change their leader once more. That may close the session with a command
        // still on its way: everything is sent again on a new one. Core answers what it has already with DUPLICATE.
        for (int i = 1; !adopted(session(SessionClass.ADMIN)); i++) {
            System.out.println("[stuck archive] the leader changed while the exchange was opened (" + i + ")" + tail(0)
                    + tail(1) + tail(2));
            assertTrue("the leader changed " + i + " times", i < 3);
            sessions.forEach(x -> CloseHelper.quietClose(x.client));
            sessions.clear();
        }
        tool = session(SessionClass.TOOL);
        deposit(200);
        await("level", this::level);
    }

    /** The genesis, the limits and the money journal; false when the cluster closed the session before all were taken. */
    private boolean adopted(final Session admin) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);
        return taken(admin, "the CoreConfig ADOPT is acked", List.of(() -> ShadowClusterRig.encodeAdopt(buf)), buf,
                        () -> admin.in.count(f -> f.startsWith("ADMINACK ref=70 result=ADOPTED")
                                || f.startsWith("ADMINACK ref=70 result=DUPLICATE")) > 0)
                && taken(admin, "the money journal is on", List.of(() -> CoreRestoreRig.limits(buf, 0x77L),
                        () -> ShadowClusterRig.encodeArmJournal(buf)), buf,
                        () -> metric(0, "core_money_journal_enabled") == 1
                                && metric(1, "core_money_journal_enabled") == 1
                                && metric(2, "core_money_journal_enabled") == 1);
    }

    /** Offers the commands, again after every 5 s: a leader that goes can take a command or its answer with it. */
    private boolean taken(final Session admin, final String what, final List<java.util.function.IntSupplier> commands,
                          final UnsafeBuffer buf, final BooleanSupplier done) {
        final boolean[] ok = {false};
        final int[] next = {0};
        final long[] offered = {0};
        await(what, () -> {
            if (admin.closed()) {
                return true;
            }
            if (next[0] == commands.size() && ms(offered[0]) > 5_000) {
                next[0] = 0;
            }
            if (next[0] < commands.size()) {
                if (admin.client.offer(buf, 0, commands.get(next[0]).getAsInt()) > 0) {
                    next[0]++;
                    offered[0] = System.nanoTime();
                }
                return false;
            }
            return ok[0] = done.getAsBoolean();
        });
        return ok[0];
    }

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

    private long acked() {
        return tool.in.lastDepositAckCorr;
    }

    /** One deposit if the leader's ingress takes it; the sessions are polled and kept alive. */
    private boolean offerOne() {
        for (final Session s : sessions) {
            s.client.pollEgress();
            s.client.sendKeepAlive();
        }
        final long corr = deposits + 1;
        if (tool.client.offer(enc.buf, 0, enc.deposit(corr, 1 + corr % 5, CoreRestoreRig.usd(), ONE)) > 0) {
            deposits = corr;
            return true;
        }
        return false;
    }

    private void deposit(final int n) {
        final long to = deposits + n;
        await("deposits taken", () -> deposits >= to || offerOne() && deposits >= to);
        await("deposits acknowledged", () -> !tool.in.depositsWait(
                corr -> CoreRestoreRig.offer(tool, enc.buf, enc.deposit(corr, 1 + corr % 5, CoreRestoreRig.usd(), ONE), sessions),
                () -> { // the new leader closes its own check, no operator is needed
                    throw new AssertionError("the start check stays open");
                }) && acked() >= to);
    }

    /** Nothing happens but the sessions' keep-alives. */
    private void quiet(final long forMs) {
        final long t0 = System.nanoTime();
        await("time passes", () -> ms(t0) >= forMs);
    }

    private void await(final String what, final BooleanSupplier done) {
        final long t0 = System.nanoTime();
        while (!done.getAsBoolean()) {
            if (ms(t0) > 90_000) {
                throw new AssertionError(what + "; acked " + (tool == null ? -1 : acked()) + tail(0) + tail(1) + tail(2));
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
        if (logWindow != null) {
            env.put("TRANSPORT_LOG_RCV_WINDOW", logWindow);
        }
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

    private boolean level() {
        final long at = metric(0, "core_log_position");
        final long money = metric(0, "core_journal_seq");
        return at > 0 && money > 0 && metric(1, "core_log_position") == at && metric(2, "core_log_position") == at
                && metric(1, "core_journal_seq") == money && metric(2, "core_journal_seq") == money;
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

    private static int status(final int member, final String path) {
        try {
            return connection(member, path).getResponseCode();
        } catch (final IOException none) {
            return 0;
        }
    }

    private static long ms(final long sinceNs) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sinceNs);
    }

    private String tail(final int member) {
        try {
            final List<String> lines = Files.readAllLines(log(member, runs[member]));
            return "\n--- member " + member + "\n"
                    + String.join("\n", lines.subList(Math.max(0, lines.size() - 25), lines.size()));
        } catch (final IOException unreadable) {
            return "\n" + unreadable;
        }
    }

    /** Suspends the archive's recorder thread of a member, and no other thread, until closed. */
    static final class RecorderHold implements AutoCloseable {
        private final com.sun.jdi.VirtualMachine vm;

        RecorderHold(final int port) throws Exception {
            final com.sun.jdi.connect.AttachingConnector connector = com.sun.jdi.Bootstrap.virtualMachineManager()
                    .attachingConnectors().stream().filter(c -> c.name().equals("com.sun.jdi.SocketAttach"))
                    .findFirst().orElseThrow();
            final Map<String, com.sun.jdi.connect.Connector.Argument> args = connector.defaultArguments();
            args.get("hostname").setValue("127.0.0.1");
            args.get("port").setValue(Integer.toString(port));
            vm = connector.attach(args);
            final List<com.sun.jdi.ThreadReference> found = vm.allThreads().stream()
                    .filter(t -> t.name().contains("archive-recorder")).toList();
            assertEquals("one recorder thread: " + vm.allThreads(), 1, found.size());
            found.get(0).suspend();
            System.out.println("[stuck archive] suspended " + found.get(0).name());
        }

        @Override
        public void close() {
            try {
                vm.dispose();
            } catch (final com.sun.jdi.VMDisconnectedException exited) {
                // the member is gone
            }
        }
    }
}
