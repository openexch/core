// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.ClusterPorts;
import com.openexchange.core.KitTestSettings;
import com.openexchange.core.cluster.CoreRestoreRig.Encoders;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.AdminCancelOrderEncoder;
import com.openexchange.core.infrastructure.generated.CancelOrderEncoder;
import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.DepositAckDecoder;
import com.openexchange.core.infrastructure.generated.DepositRejectDecoder;
import com.openexchange.core.infrastructure.generated.ExchangeHoldAction;
import com.openexchange.core.infrastructure.generated.ExchangeHoldEncoder;
import com.openexchange.core.infrastructure.generated.ExchangeSealEncoder;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.GateReason;
import com.openexchange.core.infrastructure.generated.GateState;
import com.openexchange.core.infrastructure.generated.LedgerPageDecoder;
import com.openexchange.core.infrastructure.generated.LedgerPageEndDecoder;
import com.openexchange.core.infrastructure.generated.MeDispatchBatchDecoder;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderAckDecoder;
import com.openexchange.core.infrastructure.generated.OrderEntryGateEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.PendingDispatchEndDecoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder;
import com.openexchange.core.infrastructure.generated.RejectReason;
import com.openexchange.core.infrastructure.generated.RequestPendingDispatchEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckPart;
import com.openexchange.core.infrastructure.generated.StartCheckPassEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckReportEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckStateDecoder;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.generated.WithdrawAckDecoder;
import com.openexchange.core.infrastructure.generated.WithdrawRejectDecoder;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import io.aeron.Publication;
import io.aeron.cluster.ClusterTool;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.IOException;
import java.io.PrintStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Three real member processes that are killed with SIGKILL, and one session of each class that remembers what it was
 * told. The match engine and the money projector are the test's.
 */
final class HoldMembers implements AutoCloseable {

    static final int PORT_BASE = 29_300;
    static final int STRIDE = 100;
    static final long ONE = 100_000_000L;
    /** A killed member's driver directory and mark files must age out before its next start. */
    static final long DEAD_MS = 12_000;
    /**
     * How long a client waits for a new leader before it closes for good. Aeron's default is twice the heartbeat timeout,
     * 2 s here. An election on a loaded machine took 4.4 s, and these clients never connect again. As in ShadowClusterRig.
     */
    private static final long NEW_LEADER_NS = TimeUnit.SECONDS.toNanos(10);

    final Process[] members = new Process[3];
    final Map<SessionClass, Client> clients = new EnumMap<>(SessionClass.class);
    final Encoders enc = new Encoders();
    private final Path work;
    private int starts;
    private final Standstill standstill = new Standstill();
    private long corr = 100;
    private final MediaDriver driver;
    private final String shm = "/dev/shm/aeron-hold-" + System.nanoTime();

    /** What a test sets beside or over the environment of a member. */
    BiConsumer<Integer, Map<String, String>> settings = (member, env) -> { };
    /** What a test adds to the java command of a member, before the class. */
    java.util.function.IntFunction<List<String>> options = member -> List.of();
    /** The entry point of a member. */
    java.util.function.IntFunction<String> main = member -> "com.openexchange.core.Main";
    /** The members that may end by themselves; a wait goes on without them. */
    final java.util.Set<Integer> mayExit = new java.util.HashSet<>();

    HoldMembers(final Path work) {
        this.work = work;
        driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(shm + "-client")
                .threadingMode(ThreadingMode.SHARED).termBufferSparseFile(true)
                .dirDeleteOnStart(true).dirDeleteOnShutdown(true));
    }

    @Override
    public void close() throws Exception {
        clients.values().forEach(c -> CloseHelper.quietClose(c.client));
        for (final Process p : members) {
            if (p != null) {
                p.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }
        CloseHelper.quietClose(driver);
        standstill.interrupt();
        for (int i = 0; i < 3; i++) {
            org.agrona.IoUtil.delete(new java.io.File(shm + "-" + i), true); // a killed member leaves it
        }
    }

    // ------------------------------------------------------------------------------------------------ the members

    Path state(final int member) {
        return work.resolve("state-" + member);
    }

    String aeronDir(final int member) {
        return shm + "-" + member;
    }

    /** What the member printed since its last start. */
    String log(final int member) throws IOException {
        for (int s = starts; s > 0; s--) {
            if (Files.exists(log(member, s))) {
                return Files.readString(log(member, s));
            }
        }
        return "";
    }

    private Path log(final int member, final int start) {
        return work.resolve("member-" + member + "-" + start + ".log");
    }

    void startAll() throws Exception {
        starts++;
        for (int i = 0; i < 3; i++) {
            launch(i);
        }
    }

    void start(final int member) throws Exception {
        starts++;
        launch(member);
    }

    private void launch(final int i) throws IOException {
        final List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-XX:+UseSerialGC", "-Xms512m", "-Xmx1g", "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.util.zip=ALL-UNNAMED",
                "-Dsnapshot.interval.minutes=0",
                "-XX:ErrorFile=" + work.resolve("hs_err_pid%p.log"), "-cp", System.getProperty("java.class.path")));
        command.addAll(options.apply(i));
        command.addAll(List.of(main.apply(i), "member"));
        final ProcessBuilder pb = new ProcessBuilder(command);
        final Map<String, String> env = pb.environment();
        env.putAll(KitTestSettings.MEMBER);
        env.put("BASE_DIR", Files.createDirectories(state(i)).toString());
        env.put("AERON_DIR", shm + "-" + i);
        env.put("TRANSPORT_DRIVER_MODE", "embedded");
        env.put("TRANSPORT_IDLE_MODE", "backoff");
        env.put("CLUSTER_NODE", String.valueOf(i));
        env.put("CLUSTER_ADDRESSES", "localhost,localhost,localhost");
        env.put("CLUSTER_PORT_BASE", String.valueOf(PORT_BASE));
        env.put("CLUSTER_PORT_STRIDE", String.valueOf(STRIDE));
        env.put("CLUSTER_TIME_UNIT", "us");
        env.put("ARCHIVE_FILE_SYNC_LEVEL", "0");
        env.put("ARCHIVE_HOST_RESTART_VERIFY", "recent");
        env.put("ARCHIVE_HOST_RESTART_MIN_SEGMENTS", "2");
        env.put("ARCHIVE_EVIDENCE_MAX_BYTES", "268435456");
        env.put("SNAPSHOT_MODE", "off");
        settings.accept(i, env);
        members[i] = pb.redirectErrorStream(true).redirectOutput(log(i, starts).toFile()).start();
    }

    void kill(final int member) throws InterruptedException {
        members[member].destroyForcibly().waitFor(); // SIGKILL
        Thread.sleep(DEAD_MS);
    }

    /** A wait that keeps the sessions: a client that sends nothing for 10 s loses its one. */
    void rest(final long ms) throws InterruptedException {
        final long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms);
        while (System.nanoTime() < until) {
            poll();
            Thread.sleep(1);
        }
    }

    /**
     * A snapshot on every member. The command returns with the leader's; a follower killed then starts from its log instead.
     * A leader that loses the lead does not finish the command: then the next leader is asked, and only then.
     */
    void snapshot() throws Exception {
        int leader = -1;
        for (boolean made = false; !made; ) {
            leader = awaitLeaderOtherThan(-1);
            final long term = recordedTerm();
            final java.time.Instant asked = java.time.Instant.now();
            final java.io.ByteArrayOutputStream said = new java.io.ByteArrayOutputStream();
            final java.io.File dir = state(leader).resolve("cluster").toFile();
            final java.util.concurrent.CompletableFuture<Boolean> command = java.util.concurrent.CompletableFuture.supplyAsync(
                    () -> ClusterTool.snapshot(dir, new PrintStream(said, true, StandardCharsets.UTF_8)));
            await("the snapshot command returns", command::isDone); // it waits up to 30 s, and a session lives 10 s without a message
            made = command.get();
            if (!made) {
                awaitLeaderOtherThan(-1);
                final long after = recordedTerm();
                final String what = "asked member " + leader + " at " + asked + ", it said " + said.toString(StandardCharsets.UTF_8).strip()
                        + "; " + java.time.Instant.now() + ": " + roles() + "terms " + term + " to " + after + "; " + standstill.all();
                if (after == term) {
                    throw new AssertionError("no snapshot under one leader: " + what + "; " + keepLogs());
                }
                System.out.println("[TEST] the lead changed under a snapshot, asked again: " + what);
            }
        }
        final long taken = snapshotPosition(leader);
        assertTrue("the leader has one", taken > 0);
        System.out.println("[TEST] snapshot at " + taken + ", on the members when the command returns: " + snapshotPosition(0)
                + " " + snapshotPosition(1) + " " + snapshotPosition(2));
        for (int i = 0; i < 3; i++) {
            final int member = i;
            await("the snapshot of member " + i, () -> snapshotPosition(member) == taken);
        }
    }

    /** The log position of the member's newest snapshot, recorded by its service and its consensus module; -1 = none. */
    private long snapshotPosition(final int member) {
        try (RecordingLog log = new RecordingLog(state(member).resolve("cluster").toFile(), false)) {
            final RecordingLog.Entry service = log.getLatestSnapshot(0);
            final RecordingLog.Entry module = log.getLatestSnapshot(ConsensusModule.Configuration.SERVICE_ID);
            return service == null || module == null || service.logPosition != module.logPosition ? -1 : module.logPosition;
        }
    }

    /** SIGKILL to all three, then the wait before they may start again. */
    void killAll() throws Exception {
        clients.values().forEach(c -> CloseHelper.quietClose(c.client));
        clients.clear();
        for (final Process p : members) {
            p.destroyForcibly();
        }
        for (final Process p : members) {
            p.waitFor();
        }
        Thread.sleep(DEAD_MS);
    }

    int leader() {
        int found = -1;
        for (int i = 0; i < 3; i++) {
            if (members[i].isAlive() && metric(i, "core_cluster_role") == 2) {
                found = found < 0 ? i : 3; // two: an old leader has not noticed yet
            }
        }
        return found == 3 ? -1 : found;
    }

    /** The newest leadership term in the members' recording logs: known without a client too. */
    private long recordedTerm() {
        long newest = -1;
        for (int i = 0; i < 3; i++) {
            try (RecordingLog log = new RecordingLog(state(i).resolve("cluster").toFile(), false)) {
                final RecordingLog.Entry entry = log.findLastTerm();
                newest = Math.max(newest, entry == null ? -1 : entry.leadershipTermId);
            }
        }
        return newest;
    }

    /** The newest leadership term a client was told of. */
    private long term() {
        return clients.values().stream().mapToLong(c -> c.client.leadershipTermId()).max().orElse(-1);
    }

    private String roles() {
        final StringBuilder b = new StringBuilder();
        for (int i = 0; i < 3; i++) {
            b.append("member ").append(i).append(members[i].isAlive() ? " role " : " ended, role ").append(metric(i, "core_cluster_role"))
                    .append(" log ").append(metric(i, "core_log_position")).append("; ");
        }
        return b.toString();
    }

    int awaitLeaderOtherThan(final int old) {
        final int[] found = {-1};
        await("a new leader", () -> {
            found[0] = leader();
            return found[0] >= 0 && found[0] != old;
        });
        return found[0];
    }

    /**
     * The leader of now. One look can find none: a member that answers its metrics too late, or the lead just changing.
     * That is printed, with what each member said, and looked at again.
     */
    int awaitLeader() {
        final int now = leader();
        if (now >= 0) {
            return now;
        }
        final java.time.Instant asked = java.time.Instant.now();
        final String seen = roles();
        final int later = awaitLeaderOtherThan(-1);
        System.out.println("[TEST] no leader at " + asked + ": " + seen + "at " + java.time.Instant.now() + " member " + later
                + " leads: " + roles() + "terms seen up to " + term());
        return later;
    }

    void awaitReady(final int member) {
        await("member " + member + " ready", () -> get(member, "/ready") != null);
    }

    /** The part of a member's health text that says whether the exchange is held; null when it does not answer. */
    static String exchange(final int member) {
        final String body = get(member, "/health");
        final int at = body == null ? -1 : body.indexOf("exchange=");
        return at < 0 ? null : body.substring(at).split(" (version=|order-journal:)")[0].strip();
    }

    /** What every running member shows, once all of them show the same. */
    String everywhere(final String what, final String start) {
        final String[] shown = new String[1];
        await(what, () -> {
            shown[0] = null;
            for (int i = 0; i < 3; i++) {
                if (members[i].isAlive()) {
                    final String state = exchange(i); // without the start check behind it: each new leader opens one
                    final String one = state == null ? null : state.split(" deposits wait: ")[0];
                    if (one == null || !one.startsWith(start) || shown[0] != null && !shown[0].equals(one)) {
                        return false;
                    }
                    shown[0] = one;
                }
            }
            return shown[0] != null;
        });
        return shown[0];
    }

    /** The mark and lock files stay out, so a copy can start as another member. */
    static void copy(final Path from, final Path to) throws IOException {
        try (Stream<Path> files = Files.walk(from)) {
            for (final Path f : (Iterable<Path>) files::iterator) {
                final Path target = to.resolve(from.relativize(f).toString());
                final String name = f.getFileName().toString();
                if (Files.isDirectory(f)) {
                    Files.createDirectories(target);
                } else if (!name.endsWith(".lck") && !name.contains("mark") && !name.endsWith(".lnk")) {
                    Files.copy(f, target);
                }
            }
        }
    }

    /** From the leader; while an election runs there is none, and this waits for it. */
    long metric(final String name) {
        final long[] read = new long[1];
        await("a leader that answers for " + name, () -> {
            final int leader = leader();
            final String body = leader < 0 ? null : get(leader, "/metrics");
            read[0] = body == null ? -1 : value(body, name);
            return body != null;
        });
        return read[0];
    }

    static long metric(final int member, final String name) {
        final String body = get(member, "/metrics");
        return body == null ? -1 : value(body, name);
    }

    private static long value(final String body, final String name) {
        final Matcher x = Pattern.compile("(?m)^" + name + "(?:\\{[^}]*})? (\\S+)$").matcher(body);
        return x.find() ? (long) Double.parseDouble(x.group(1)) : -1;
    }

    static String get(final int member, final String path) {
        try {
            final HttpURLConnection c = (HttpURLConnection) URI.create("http://127.0.0.1:"
                    + (PORT_BASE + member * STRIDE + ClusterPorts.NODE_ENDPOINT_OFFSET) + path).toURL().openConnection();
            c.setConnectTimeout(500);
            c.setReadTimeout(1_000);
            return c.getResponseCode() != 200 ? null
                    : new String(c.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException notYet) {
            return null;
        }
    }

    // ------------------------------------------------------------------------------------------------ the exchange

    /** Genesis, limits, the money journal. */
    void genesis() {
        genesis(900_000);
    }

    /** With the time for which the request id of a deposit or a withdrawal is remembered. */
    void genesis(final long rememberedMs) {
        final Client admin = clients.get(SessionClass.ADMIN);
        final UnsafeBuffer big = new UnsafeBuffer(new byte[4096]);
        admin.offer(big, ShadowClusterRig.encodeAdopt(big));
        await("adopted", () -> admin.acks.containsKey(70));
        assertEquals(AdminResult.ADOPTED, admin.acks.get(70).result);
        admin.offer(enc.buf, enc.limits(0x77, 1, 600_000, rememberedMs, 1_024));
        await("the limits record", () -> admin.acks.containsKey(77));
        assertEquals(AdminResult.ACCEPTED, admin.acks.get(77).result);
        final SetMoneyJournalEncoder journal = new SetMoneyJournalEncoder()
                .wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder()).correlationId(1).enabled(BoolFlag.TRUE);
        admin.offer(enc.buf, MessageHeaderEncoder.ENCODED_LENGTH + journal.encodedLength());
        await("the money journal is on", () -> metric("core_money_journal_enabled") == 1);
    }

    void openGate() {
        assertEquals("ACCEPTED", admin(73, enc.gateOpen(0x73)));
    }

    /** The marker: the exchange only cancels. */
    String cancelsOnly() {
        return admin(73, MessageHeaderEncoder.ENCODED_LENGTH + new OrderEntryGateEncoder()
                .wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder()).correlationId(++corr).marketId(0)
                .state(GateState.SUSPENDED).reason(GateReason.CANCELS_ONLY).encodedLength());
    }

    /** The forwarder asks for every pending command from the first one; they join its {@code dispatches}. The number given. */
    int pending() {
        final long c = ++corr;
        final Client forwarder = clients.get(SessionClass.FORWARDER);
        forwarder.offer(enc.buf, MessageHeaderEncoder.ENCODED_LENGTH + new RequestPendingDispatchEncoder()
                .wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder()).correlationId(c).fromDispatchSeq(0).maxEntries(4_096)
                .encodedLength());
        await("the pending commands", () -> forwarder.answers.containsKey(c));
        return Integer.parseInt(forwarder.answers.get(c));
    }

    /** The answer to the frame in {@code enc.buf}: the result, and the reason of a refusal. */
    String admin(final int template, final int length) {
        final Client admin = clients.get(SessionClass.ADMIN);
        admin.acks.remove(template);
        final UnsafeBuffer frame = new UnsafeBuffer(new byte[length]);
        frame.putBytes(0, enc.buf, 0, length);
        final boolean again = answered(admin, "an answer to " + template, () -> admin.offer(frame, length),
                () -> admin.acks.containsKey(template));
        final Ack a = admin.acks.get(template);
        if (again && a.result == AdminResult.DUPLICATE) {
            return AdminResult.ACCEPTED.name(); // the first one was taken, and its answer went with the old leader
        }
        return a.result == AdminResult.REJECTED ? "REJECT " + CoreRejectReason.get((short) a.reason) + " " + a.version : a.result.name();
    }

    String hold(final ExchangeHoldAction action, final String id) {
        return admin(87, MessageHeaderEncoder.ENCODED_LENGTH + new ExchangeHoldEncoder()
                .wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder()).correlationId(++corr).action(action).restoreId(id)
                .encodedLength());
    }

    String seal(final String id, final String branch, final long money) {
        final ExchangeSealEncoder e = new ExchangeSealEncoder().wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder())
                .correlationId(++corr).restoreId(id).successorBranch(branch).expectedMoneySeq(money);
        e.acceptedMissing().clear();
        return admin(88, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
    }

    String order(final long user, final boolean buy, final long price, final long quantity) {
        final long c = ++corr;
        return ask(SessionClass.GATEWAY, c, () -> enc.limit(c, user, c, 1, buy, price, quantity, TimeInForce.GTC, 0L));
    }

    String cancel(final long user, final long order) {
        final long c = ++corr;
        return ask(SessionClass.GATEWAY, c, () -> {
            final CancelOrderEncoder e = new CancelOrderEncoder().wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder())
                    .correlationId(c).userId(user).orderId(order).requestIdHigh(0x100).requestIdLow(c)
                    .origClientOrderIdHigh(0).origClientOrderIdLow(0);
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        });
    }

    /** An ADMIN's cancel of a user's order. */
    String adminCancel(final long user, final long order) {
        final long c = ++corr;
        return ask(SessionClass.ADMIN, c, () -> MessageHeaderEncoder.ENCODED_LENGTH + new AdminCancelOrderEncoder()
                .wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder()).correlationId(c).userId(user).orderId(order)
                .requestIdHigh(0x300).requestIdLow(c).encodedLength());
    }

    String deposit(final long user, final int asset, final long amount) {
        return deposit(user, asset, amount, corr + 1);
    }

    /** With a request id of the caller's, so that it can be repeated. */
    String deposit(final long user, final int asset, final long amount, final long request) {
        final long c = ++corr;
        return ask(SessionClass.TOOL, c, () -> enc.deposit(c, user, asset, amount, 0x200, request));
    }

    String withdraw(final long user, final int asset, final long amount) {
        final long c = ++corr;
        return ask(SessionClass.TOOL, c, () -> enc.withdraw(c, user, asset, amount, 0x200, c));
    }

    long nextCorr() {
        return ++corr;
    }

    /** What the feed report says to this session. */
    String feed(final SessionClass from) {
        return feed(from, -1L);
    }

    /** The same, stating the count of differing duplicates the session last saw. */
    String feed(final SessionClass from, final long seen) {
        final long c = ++corr;
        return ask(from, c, () -> MessageHeaderEncoder.ENCODED_LENGTH + new QueryFeedPositionEncoder()
                .wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder()).correlationId(c).differingDuplicatesSeen(seen)
                .encodedLength());
    }

    String ask(final SessionClass from, final long c, final IntSupplier frame) {
        final Client client = clients.get(from);
        answered(client, "an answer to " + from + " " + c, () -> client.offer(enc.buf, frame.getAsInt()),
                () -> client.answers.containsKey(c));
        return client.answers.get(c);
    }

    /**
     * A change of leader loses a request that was not committed, or its answer: then, and only then, the same request is
     * sent again. True when it was.
     */
    private boolean answered(final Client client, final String what, final Runnable send, final BooleanSupplier answer) {
        for (boolean again = false; ; again = true) {
            final long term = client.client.leadershipTermId();
            send.run();
            await(what, () -> answer.getAsBoolean() || client.client.leadershipTermId() != term);
            if (answer.getAsBoolean()) {
                return again;
            }
            System.out.println("[TEST] sent again, the lead changed from term " + term + ": " + what);
        }
    }

    /**
     * Ends the start check of the running term, if one is open: the match engine and the database answer with these
     * positions, and the operator passes. His pass is refused until both answers are in, so it is sent again.
     */
    void passStartCheck(final long match, final long money) throws Exception {
        answerChecks("no check", match, money, checks -> {
            if (!checks.isEmpty() && System.nanoTime() - passedAtNs > 200_000_000L) {
                passedAtNs = System.nanoTime();
                final long[] newest = checks.get(checks.size() - 1);
                clients.get(SessionClass.ADMIN).offer(enc.buf, MessageHeaderEncoder.ENCODED_LENGTH
                        + new StartCheckPassEncoder().wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder())
                        .correlationId(++corr).term(newest[0]).checkTimeUs(newest[1]).part(StartCheckPart.OPERATOR)
                        .neverReadHead(0L).encodedLength());
            }
            return checks.isEmpty();
        });
    }

    /**
     * Answers for the match engine and the database until {@code done}, once for each newest check: a term that begins
     * meanwhile opens another one. A message can get lost at a change of leader, so the PROJECTOR registers again then and
     * is told the state anew, as a real one does.
     */
    void answerChecks(final String what, final long match, final long money, final Predicate<List<long[]>> done)
            throws Exception {
        for (Client told = clients.get(SessionClass.PROJECTOR); ; ) {
            if (told.registeredTerm != told.client.leadershipTermId()) {
                CloseHelper.quietClose(told.client);
                clients.remove(SessionClass.PROJECTOR);
                connect(SessionClass.PROJECTOR);
            }
            told = clients.get(SessionClass.PROJECTOR);
            final Client now = told;
            final long[] answered = {-1}; // an answer can be lost with the leader as well
            final boolean[] over = {false};
            await(what, () -> {
                if (now.registeredTerm != now.client.leadershipTermId()) {
                    return true;
                }
                if (now.checks == null) {
                    return false;
                }
                if (!now.checks.isEmpty() && now.checks.get(now.checks.size() - 1)[0] != answered[0]) {
                    answered[0] = now.checks.get(now.checks.size() - 1)[0];
                    report(StartCheckPart.MATCH, now.checks, match);
                    report(StartCheckPart.MONEY, now.checks, money);
                }
                return over[0] = done.test(now.checks);
            });
            if (over[0]) {
                return;
            }
        }
    }

    private long passedAtNs = System.nanoTime() - 1_000_000_000L;

    /** One answer, with the same value for every check: MATCH names the newest one, MONEY all of them. */
    void report(final StartCheckPart part, final List<long[]> checks, final long value) {
        final List<long[]> named = part == StartCheckPart.MATCH ? checks.subList(checks.size() - 1, checks.size()) : checks;
        final StartCheckReportEncoder e = new StartCheckReportEncoder()
                .wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder()).correlationId(0).part(part);
        final StartCheckReportEncoder.ChecksEncoder g = e.checksCount(named.size());
        for (final long[] c : named) {
            g.next().term(c[0]).checkTimeUs(c[1]).value(value);
        }
        clients.get(part == StartCheckPart.MATCH ? SessionClass.FORWARDER : SessionClass.PROJECTOR)
                .offer(enc.buf, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
    }

    // ------------------------------------------------------------------------------------------------ the clients

    /** What a test waited for did not come, and no member ended. */
    static final class NoAnswer extends AssertionError {
        NoAnswer(final String message) {
            super(message);
        }
    }

    /** Changes of leader while the old one was alive: no test here does that, a machine that stands still does. */
    static volatile int unasked;

    void await(final String what, final BooleanSupplier done) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!done.getAsBoolean()) {
            for (int i = 0; i < 3; i++) {
                if (members[i].isAlive() || members[i].exitValue() == 137 || mayExit.contains(i)) {
                    continue;
                }
                throw new AssertionError(what + ": member " + i + " exited " + members[i].exitValue() + "\n" + tail(i));
            }
            if (System.nanoTime() > deadline) {
                throw new NoAnswer(what + "; last state " + last() + "\n" + tail(0) + tail(1) + tail(2));
            }
            poll();
            java.util.concurrent.locks.LockSupport.parkNanos(200_000);
        }
    }

    private String last() {
        final StringBuilder b = new StringBuilder();
        for (int i = 0; i < 3; i++) {
            b.append(i).append(": ").append(exchange(i)).append("; ");
        }
        return b.toString();
    }

    private String tail(final int member) {
        for (int s = starts; s > 0; s--) {
            if (Files.exists(log(member, s))) {
                try {
                    final List<String> lines = Files.readAllLines(log(member, s));
                    return "--- member " + member + "\n"
                            + String.join("\n", lines.subList(Math.max(0, lines.size() - 15), lines.size())) + "\n";
                } catch (final IOException unreadable) {
                    return unreadable + "\n";
                }
            }
        }
        return "";
    }

    private void poll() {
        clients.values().forEach(Client::poll);
    }

    void disconnect() {
        clients.values().forEach(c -> CloseHelper.quietClose(c.client));
        clients.clear();
    }

    /** Fresh sessions with the leader of now, of every class but BRIDGE: the core admits one of those per identity. */
    void connectAll() throws Exception {
        disconnect();
        for (final SessionClass cls : new SessionClass[] {SessionClass.ADMIN, SessionClass.TOOL,
                SessionClass.GATEWAY, SessionClass.FORWARDER, SessionClass.PROJECTOR}) {
            connect(cls);
        }
    }

    void connect(final SessionClass cls) throws Exception {
        connect(cls, 0L);
    }

    void connect(final SessionClass cls, final long identity) throws Exception {
        final long until = System.nanoTime() + 60_000_000_000L;
        AdminResult result = register(cls, identity);
        while (cls == SessionClass.BRIDGE && result == AdminResult.REJECTED && System.nanoTime() < until) {
            CloseHelper.quietClose(clients.remove(cls).client); // the one of before the leader died is not timed out yet
            rest(500);
            result = register(cls, identity);
        }
        assertEquals(cls + " registers", AdminResult.ACCEPTED, result);
    }

    private AdminResult register(final SessionClass cls, final long identity) throws Exception {
        final StringBuilder endpoints = new StringBuilder();
        for (int i = 0; i < 3; i++) {
            endpoints.append(i == 0 ? "" : ",").append(i).append("=localhost:")
                    .append(PORT_BASE + i * STRIDE + ClusterConfig.CLIENT_FACING_PORT_OFFSET);
        }
        final Client c = new Client();
        RuntimeException last = null;
        for (final long until = System.nanoTime() + 120_000_000_000L; c.client == null && System.nanoTime() < until; ) {
            try {
                c.client = AeronCluster.connect(new AeronCluster.Context().credentialsSupplier(TestAuth.credentials(cls))
                        .egressListener(c).egressChannel("aeron:udp?endpoint=localhost:0").ingressChannel("aeron:udp")
                        .aeronDirectoryName(driver.aeronDirectoryName()).ingressEndpoints(endpoints.toString())
                        .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5))
                        .newLeaderTimeoutNs(NEW_LEADER_NS));
            } catch (final RuntimeException notYet) {
                last = notYet;
                if (!members[0].isAlive() && !members[1].isAlive() && !members[2].isAlive()) {
                    break; // refused to start: its log says why
                }
                poll();
                Thread.sleep(250);
            }
        }
        if (c.client == null) {
            throw new AssertionError("no " + cls + " session\n" + tail(0) + tail(1) + tail(2), last);
        }
        c.leads = members[c.client.leaderMemberId()];
        clients.put(cls, c);
        final UnsafeBuffer reg = new UnsafeBuffer(new byte[128]);
        final int length = TestAuth.encodeRegisterSession(reg, 1, cls, identity, true, cls != SessionClass.PROJECTOR, false, false,
                false, false, cls == SessionClass.FORWARDER, true);
        final boolean again = answered(c, cls + " registered", () -> {
            c.registeredTerm = c.client.leadershipTermId();
            c.offer(reg, length);
        }, () -> c.acks.containsKey(80));
        final AdminResult result = c.acks.get(80).result;
        return again && result == AdminResult.DUPLICATE ? AdminResult.ACCEPTED : result;
    }

    record Ack(AdminResult result, int reason, long version) { }

    /**
     * Notes when this process was kept from running: the same machine runs the members, and when it stands still for
     * about a second they lose each other and elect a leader again.
     */
    private static final class Standstill extends Thread {
        private static final long NOTED_NS = 200_000_000;
        private final List<String> noted = new ArrayList<>();

        Standstill() {
            super("standstill");
            setDaemon(true);
            start();
        }

        @Override
        public void run() {
            long last = System.nanoTime();
            while (!isInterrupted()) {
                java.util.concurrent.locks.LockSupport.parkNanos(10_000_000);
                final long now = System.nanoTime();
                note(now - last);
                last = now;
            }
        }

        private synchronized void note(final long gapNs) {
            if (gapNs >= NOTED_NS) {
                noted.add(gapNs / 1_000_000 + " ms until " + java.time.Instant.now());
            }
        }

        synchronized String all() {
            return "standstills of this process of 200 ms and more " + noted;
        }
    }

    private static String ago(final long atNs) {
        return String.format(java.util.Locale.ROOT, "%.1f", (System.nanoTime() - atNs) / 1e9);
    }

    /** Keeps what the members printed outside the test's directory, where a failed CI job collects it. */
    private String keepLogs() {
        final Path to = ShadowClusterRig.ERROR_LOG_ROOT.toPath().resolve("hold-members-" + System.currentTimeMillis());
        try {
            Files.createDirectories(to);
            for (int s = 1; s <= starts; s++) {
                for (int i = 0; i < 3; i++) {
                    if (Files.exists(log(i, s))) {
                        Files.copy(log(i, s), to.resolve(log(i, s).getFileName()));
                    }
                }
            }
            return "the members' logs are in " + to;
        } catch (final IOException e) {
            return "the members' logs are not kept: " + e;
        }
    }

    final class Client implements EgressListener {
        AeronCluster client;
        /** Every leader this client was told of, with its time. */
        private final List<String> leaders = new ArrayList<>();
        /** The process of the leader this client knows. */
        private Process leads;
        private long closedNs;
        final Map<Integer, Ack> acks = new HashMap<>();
        final Map<Long, String> answers = new HashMap<>();
        /** The commands for the match engine, by dispatchSeq. */
        final TreeMap<Long, byte[]> dispatches = new TreeMap<>();
        /** The rows of the ledger pages: "user U" and "U asset A available V". */
        final List<String> ledger = new ArrayList<>();
        /** {term, time} of every open start check; null before the core told it. */
        List<long[]> checks;
        /** The term in which this session registered: what the core said of its state later may be lost with the leader. */
        long registeredTerm;
        private long keepAliveNs = System.nanoTime();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();

        void poll() {
            client.pollEgress();
            if (closedNs == 0 && client.isClosed()) {
                closedNs = System.nanoTime();
            }
            if (System.nanoTime() - keepAliveNs > 1_000_000_000L) {
                client.sendKeepAlive();
                keepAliveNs = System.nanoTime();
            }
        }

        void offer(final UnsafeBuffer buffer, final int length) {
            final long deadline = System.nanoTime() + 30_000_000_000L;
            final Map<String, Integer> answers = new TreeMap<>();
            for (long result; (result = client.offer(buffer, 0, length)) <= 0; ) {
                answers.merge(Publication.errorString(result), 1, Integer::sum);
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("an offer is taken within 30 s: answers " + answers + "; the client is "
                            + (client.isClosed() ? "closed, seen " + ago(closedNs) + " s ago" : "open") + ", its leader is "
                            + client.leaderMemberId() + " in term " + client.leadershipTermId() + ", it was told " + leaders
                            + "; the members' leader is " + leader() + ", " + HoldMembers.this.last() + standstill.all()
                            + "; " + keepLogs());
                }
                poll();
            }
        }

        @Override
        public void onNewLeader(final long sessionId, final long term, final int leader, final String endpoints) {
            leaders.add(java.time.Instant.now() + " leader " + leader + " term " + term);
            if (leads != null && leads.isAlive()) {
                unasked++;
            }
            leads = members[leader];
        }

        @Override
        public void onMessage(final long sessionId, final long timestamp, final DirectBuffer in, final int offset,
                              final int length, final Header h) {
            header.wrap(in, offset);
            switch (header.templateId()) {
                case AdminAckDecoder.TEMPLATE_ID -> {
                    final AdminAckDecoder d = new AdminAckDecoder().wrapAndApplyHeader(in, offset, header);
                    acks.put(d.refTemplateId(), new Ack(d.result(), d.reason(), d.configVersion()));
                }
                case OrderAckDecoder.TEMPLATE_ID -> {
                    final OrderAckDecoder d = new OrderAckDecoder().wrapAndApplyHeader(in, offset, header);
                    answers.put(d.correlationId(), "ACK " + d.orderId());
                }
                case OrderRejectDecoder.TEMPLATE_ID -> {
                    final OrderRejectDecoder d = new OrderRejectDecoder().wrapAndApplyHeader(in, offset, header);
                    final CoreRejectReason reason = d.reason();
                    answers.put(d.correlationId(), "REJECT " + reason);
                }
                case DepositAckDecoder.TEMPLATE_ID -> answers.put(new DepositAckDecoder()
                        .wrapAndApplyHeader(in, offset, header).correlationId(), "DEPOSITED");
                case DepositRejectDecoder.TEMPLATE_ID -> {
                    final DepositRejectDecoder d = new DepositRejectDecoder().wrapAndApplyHeader(in, offset, header);
                    final RejectReason reason = d.reason();
                    answers.put(d.correlationId(), "REJECT " + reason);
                }
                case WithdrawAckDecoder.TEMPLATE_ID -> answers.put(new WithdrawAckDecoder()
                        .wrapAndApplyHeader(in, offset, header).correlationId(), "WITHDRAWN");
                case WithdrawRejectDecoder.TEMPLATE_ID -> {
                    final WithdrawRejectDecoder d = new WithdrawRejectDecoder().wrapAndApplyHeader(in, offset, header);
                    final RejectReason reason = d.reason();
                    answers.put(d.correlationId(), "REJECT " + reason);
                }
                case FeedPositionReportDecoder.TEMPLATE_ID -> {
                    final FeedPositionReportDecoder d = new FeedPositionReportDecoder().wrapAndApplyHeader(in, offset, header);
                    answers.put(d.correlationId(), "FEED cursor=" + d.lastAppliedJournalSeq() + " halted=" + d.feedHalted()
                            + " differing=" + d.differingDuplicates() + " last=" + d.lastDifferingDuplicateSeq() + " from="
                            + d.lastDifferingDuplicateIdentity() + " comparable=" + d.lastComparableJournalSeq());
                }
                case MeDispatchDecoder.TEMPLATE_ID -> {
                    final MeDispatchDecoder d = new MeDispatchDecoder().wrapAndApplyHeader(in, offset, header);
                    keep(d.dispatchSeq(), in, offset + MessageHeaderDecoder.ENCODED_LENGTH);
                }
                case MeDispatchBatchDecoder.TEMPLATE_ID -> { // an entry has the fields of the single message
                    final MeDispatchBatchDecoder batch = new MeDispatchBatchDecoder().wrapAndApplyHeader(in, offset, header);
                    for (final MeDispatchBatchDecoder.DispatchesDecoder d : batch.dispatches()) {
                        keep(d.dispatchSeq(), in, batch.limit() - MeDispatchDecoder.BLOCK_LENGTH);
                    }
                }
                case PendingDispatchEndDecoder.TEMPLATE_ID -> {
                    final PendingDispatchEndDecoder d = new PendingDispatchEndDecoder().wrapAndApplyHeader(in, offset, header);
                    answers.put(d.correlationId(), String.valueOf(d.count()));
                }
                case LedgerPageDecoder.TEMPLATE_ID -> {
                    final LedgerPageDecoder d = new LedgerPageDecoder().wrapAndApplyHeader(in, offset, header);
                    for (final LedgerPageDecoder.UsersDecoder u : d.users()) {
                        ledger.add("user " + u.userId());
                    }
                    for (final LedgerPageDecoder.BalancesDecoder b : d.balances()) {
                        ledger.add(b.userId() + " asset " + b.assetId() + " available " + b.available());
                    }
                }
                case LedgerPageEndDecoder.TEMPLATE_ID -> {
                    final LedgerPageEndDecoder d = new LedgerPageEndDecoder().wrapAndApplyHeader(in, offset, header);
                    answers.put(d.correlationId(), "PAGE users=" + d.users() + " next=" + d.nextUserId());
                }
                case StartCheckStateDecoder.TEMPLATE_ID -> {
                    final List<long[]> open = new ArrayList<>();
                    for (final StartCheckStateDecoder.ChecksDecoder c : new StartCheckStateDecoder()
                            .wrapAndApplyHeader(in, offset, header).checks()) {
                        open.add(new long[] {c.term(), c.checkTimeUs()});
                    }
                    checks = open;
                }
                default -> { }
            }
        }

        private void keep(final long seq, final DirectBuffer in, final int offset) {
            final byte[] b = new byte[MeDispatchDecoder.BLOCK_LENGTH];
            in.getBytes(offset, b);
            dispatches.put(seq, b);
        }
    }
}
