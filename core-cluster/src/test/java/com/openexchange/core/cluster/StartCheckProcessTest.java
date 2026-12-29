// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.ClusterPorts;
import com.openexchange.core.KitTestSettings;
import com.openexchange.core.cluster.CoreRestoreRig.Encoders;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CancelOrderEncoder;
import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.DepositAckDecoder;
import com.openexchange.core.infrastructure.generated.DepositRejectDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderAckDecoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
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
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.cluster.codecs.EventCode;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * The start check on three real member processes that are killed (SIGKILL). The match engine and the money projector are
 * scripted: a BRIDGE session that feeds journal entries, a FORWARDER session and a PROJECTOR session that answer.
 */
public class StartCheckProcessTest {

    private static final int PORT_BASE = 27_300;
    private static final int STRIDE = 100;
    private static final long ONE = 100_000_000L;
    private static final long USER = 1;
    /** A killed member's driver directory and mark files must age out before its next start. */
    private static final long DEAD_MS = 12_000;

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    private final Process[] members = new Process[3];
    private final Map<SessionClass, Client> clients = new HashMap<>();
    private final Encoders enc = new Encoders();
    private Path work;
    /** The members' state of now; a test that brings old state back names another one. */
    private String state = "state";
    private int starts;
    private long corr = 100;
    private long identity;
    private MediaDriver driver;
    /** Of this test alone: the killed driver of the test before counts as alive for a while. */
    private final String shm = "/dev/shm/aeron-start-check-" + System.nanoTime();

    @Before
    public void driver() {
        work = tmp.getRoot().toPath();
        driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(shm + "-client")
                .threadingMode(ThreadingMode.SHARED).termBufferSparseFile(true)
                .dirDeleteOnStart(true).dirDeleteOnShutdown(true));
    }

    @After
    public void stop() throws Exception {
        clients.values().forEach(c -> CloseHelper.quietClose(c.client));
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

    // ------------------------------------------------------------------------------------------------ the stories

    @Test(timeout = 600_000)
    public void theWholeCoreStopsAndOpensWhenBothPartsAnsweredAndTheOperatorPassed() throws Exception {
        final long[] before = trade();
        final long money = metric("core_journal_seq");
        killAll();
        final long startNs = System.nanoTime();
        startAll();
        connectAll();
        final State check = awaitState("a check with both parts", s -> s.parts.equals("MATCH MONEY") && s.checks.size() == 1);
        final long sinceStart = System.nanoTime() - startNs;
        closedToAllButCancels(before[0]);
        assertTrue(get(leader(), "/health"), get(leader(), "/health").contains(" deposits wait: START_CHECK of term "));

        report(StartCheckPart.MATCH, check.checks, 1);
        awaitState("money is missing", s -> s.parts.equals("MONEY"));
        assertEquals("REJECT START_CHECK", order());
        final long request = ++corr;
        assertEquals("REJECT START_CHECK", deposit(request));
        report(StartCheckPart.MONEY, check.checks, money);
        operatorPasses();
        final String accepted = order();
        final long openNs = System.nanoTime() - startNs;
        assertTrue(accepted, accepted.startsWith("ACK "));
        assertTrue("an id far above every one given out before", id(accepted) > before[1] + 1_000_000);
        assertEquals("WITHDRAWN", withdraw());
        final long seq = metric("core_journal_seq");
        assertEquals("the same request again", "DEPOSITED", deposit(request));
        await("booked once", () -> metric("core_journal_seq") == seq + 1);
        assertFalse(get(leader(), "/health").contains("deposits wait"));
        System.out.printf("[START-CHECK] whole core killed: start to check announced %d ms, start to first order %d ms%n",
                sinceStart / 1_000_000, openNs / 1_000_000);
    }

    @Test(timeout = 900_000)
    public void aSecondStopAndALeaderKilledInTheMiddleOfACheckKeepItClosed() throws Exception {
        final long[] before = trade();
        killAll();
        startAll();
        connectAll();
        final State first = awaitState("the first check", s -> s.checks.size() == 1);
        report(StartCheckPart.MATCH, first.checks, 1);
        awaitState("match passed", s -> s.parts.equals("MONEY"));

        killAll();
        startAll();
        connectAll();
        final State second = awaitState("both checks, and match has to answer again",
                s -> s.checks.size() == 2 && s.parts.equals("MATCH MONEY"));
        assertEquals("the older one is still there", first.checks.get(0)[0], second.checks.get(0)[0]);
        report(StartCheckPart.MATCH, first.checks, 1);
        report(StartCheckPart.MONEY, first.checks, 1);
        closedToAllButCancels(before[0]);
        assertEquals("answers for the older check close nothing", "MATCH MONEY", latest().parts);

        // the leader dies; the next one was there in this election, so it lost nothing in its own term
        final int leader = leader();
        kill(leader);
        awaitLeaderOtherThan(leader);
        connectAll();
        awaitState("only the new leader's own check is gone", s -> s.checks.size() == 2
                && s.checks.get(1)[0] == second.checks.get(1)[0] && s.parts.equals("MATCH MONEY"));
        closedToAllButCancels(before[0]);
        report(StartCheckPart.MATCH, second.checks, 1);
        report(StartCheckPart.MONEY, second.checks, 1);
        operatorPasses();
        assertTrue(order().startsWith("ACK "));
    }

    @Test(timeout = 900_000)
    public void aLeaderKilledBeforeItsOwnEntryLeavesACheckThatIsRun() throws Exception {
        final long[] before = trade();
        final int first = leader();
        assertEquals("a running core that changes its leader opens by itself", 0, metric("core_start_checks_open"));
        final Path hold = Files.createFile(work.resolve("hold"));
        kill(first);
        final int second = awaitLeaderOtherThan(first);
        connectAll();
        final State open = awaitState("the leader's own entry never came", s -> s.checks.size() == 1);
        assertTrue("held", Files.readString(log(second, starts)).contains("own start check entry held back"));
        closedToAllButCancels(before[0]);

        Thread.sleep(DEAD_MS);
        start(first);
        awaitReady(first);
        Files.delete(hold);
        kill(second);
        awaitLeaderOtherThan(second);
        connectAll();
        // The next leader closes its own check only if it took part in the election before; the one of the killed
        // leader is never its own.
        final State left = awaitState("the killed leader's check is still open", s -> !s.checks.isEmpty());
        assertEquals(open.checks.get(0)[0], left.checks.get(0)[0]);
        assertEquals("REJECT START_CHECK", order());
        report(StartCheckPart.MATCH, left.checks, 1);
        report(StartCheckPart.MONEY, left.checks, 1);
        operatorPasses();
        assertTrue(order().startsWith("ACK "));
    }

    /** The members come back with the state of an earlier moment, which is a log without its end. */
    @Test(timeout = 900_000)
    public void aCoreWithoutTheEndOfItsLogClosesForGood() throws Exception {
        trade();
        killAll();
        for (int i = 0; i < 3; i++) {
            copy(work.resolve("state-" + i), work.resolve("money-" + i));
            copy(work.resolve("state-" + i), work.resolve("match-" + i));
        }
        startAll();
        connectAll();
        final State check = awaitState("a check", s -> !s.checks.isEmpty());
        report(StartCheckPart.MATCH, check.checks, 1);
        report(StartCheckPart.MONEY, check.checks, 1);
        operatorPasses();
        final String lostOrder = order();
        assertTrue(lostOrder, lostOrder.startsWith("ACK "));
        assertEquals("DEPOSITED", deposit());
        final long databaseHolds = metric("core_journal_seq");
        killAll();

        // the money database holds a deposit the core lost
        state = "money";
        startAll();
        connectAll();
        final State older = awaitState("a check", s -> s.checks.size() == 1);
        report(StartCheckPart.MONEY, older.checks, databaseHolds);
        final State behind = awaitState("closed", s -> s.cause.equals("MONEY_AHEAD"));
        assertEquals("REJECT CORE_BEHIND", order());
        assertEquals("REJECT CORE_BEHIND", withdraw());
        assertEquals("its number is taken in the database", "REJECT CORE_BEHIND", deposit());
        assertEquals(2, metric("core_deposits_wait"));
        killAll();

        // the match engine applied an order the core lost
        state = "match";
        startAll();
        connectAll();
        final State again = awaitState("a check", s -> s.checks.size() == 1);
        assertNotEquals("a check of its own", behind.checks, again.checks);
        report(StartCheckPart.MATCH, again.checks, 2); // its journal is one entry further than the core
        assertEquals("the head is not reached yet", "REJECT START_CHECK", order());
        final Client bridge = clients.get(SessionClass.BRIDGE);
        bridge.offer(enc.buf, enc.createApplied(id(lostOrder), USER, 1, 77, ShadowClusterRig.GENESIS, 2));
        awaitState("closed", s -> s.cause.equals("UNKNOWN_ORDER") && s.behindOrderId == id(lostOrder));
        assertEquals("REJECT CORE_BEHIND", order());
        assertEquals("REJECT CORE_BEHIND", withdraw());
        assertEquals("the entry that proved it is not applied", 0, metric("core_consume_position") - 1);

        killAll();
        startAll();
        connectAll();
        awaitState("a restart does not forget it", s -> s.cause.equals("UNKNOWN_ORDER"));
        assertEquals("REJECT CORE_BEHIND", order());
    }

    /** Both services stop in a quiet market, come back, and stay through a change of the leader. */
    @Test(timeout = 600_000)
    public void theExchangeClosesWhileNothingMatchesAndOpensByItself() throws Exception {
        open(false); // a deposit leaves a deadline for a quarter of an hour, which would keep the sweep running
        pollFor(7_000);
        assertEquals("both are there", 0, metric("core_order_entry_gate_reasons"));
        assertEquals("nothing else has a deadline", 0, metric("core_deadline_index_size"));

        CloseHelper.quietClose(clients.remove(SessionClass.FORWARDER).client);
        CloseHelper.quietClose(clients.remove(SessionClass.BRIDGE).client);
        final long stopped = System.nanoTime();
        await("the time runs", () -> metric("core_deadline_index_size") == 1);
        await("closed", () -> metric("core_order_entry_gate_reasons") == 1 << GateReason.NO_MATCHING.code());
        final long closedMs = (System.nanoTime() - stopped) / 1_000_000;
        assertTrue("closed after " + closedMs + " ms", closedMs >= 4_900 && closedMs < 15_000);
        assertEquals("REJECT NO_MATCHING", order());
        assertEquals("deposits go on", "DEPOSITED", deposit());
        assertEquals("withdrawals go on", "WITHDRAWN", withdraw());

        connect(SessionClass.FORWARDER);
        assertEquals("one of the two is not enough", "REJECT NO_MATCHING", order());
        connect(SessionClass.BRIDGE);
        final String accepted = order();
        assertTrue(accepted, accepted.startsWith("ACK "));

        final int first = leader();
        kill(first);
        final int second = awaitLeaderOtherThan(first);
        pollFor(8_000);
        assertEquals("the sessions outlive the leader", 0, metric("core_order_entry_gate_reasons"));
        assertTrue(order().startsWith("ACK "));
        final String text = Files.readString(log(second, starts));
        final var waited = java.util.regex.Pattern.compile("taken again: they waited (\\d+) ms").matcher(text);
        long last = -1;
        while (waited.find()) {
            last = Long.parseLong(waited.group(1));
        }
        assertTrue("deposits waited " + last + " ms", last >= 0 && last < 2_000);
        System.out.printf("[DEPOSITS] an ordinary leader change: they waited %d ms of log time%n", last);
        assertEquals("closed once: " + text, 2, text.split("NO MATCHING: ", -1).length);
        // that member followed when it happened: every member says who left, and which one was missing
        for (final String cls : new String[] {"FORWARDER", "BRIDGE"}) {
            assertEquals(text, 1, lines(text, "SESSION CLOSE: ", "class=" + cls, "reason=CLIENT_ACTION"));
            assertEquals(text, 2, lines(text, "SESSION REGISTERED: ", "class=" + cls));
            assertEquals(text, 2, lines(text, "SESSION OPEN: ", "class=" + cls));
        }
        assertEquals(text, 1, lines(text, "NO MATCHING: no FORWARDER and no BRIDGE session is registered since "));
        assertEquals(text, 1, lines(text, "NO MATCHING is over: a BRIDGE session registered"));

        pollFor(DEAD_MS); // before that it may not start again
        start(first);
        final long at = metric(second, "core_log_position");
        await("the restarted member has the log", () -> metric(first, "core_log_position") >= at);
        pollFor(2_000);
        final String again = Files.readString(log(first, starts));
        assertEquals("a replay says nothing: " + again, 0, lines(again, "SESSION ") + lines(again, "NO MATCHING"));
        CloseHelper.quietClose(clients.remove(SessionClass.FORWARDER).client);
        await("closed again", () -> metric("core_order_entry_gate_reasons") == 1 << GateReason.NO_MATCHING.code());
        pollFor(1_000);
        final String live = Files.readString(log(first, starts));
        assertEquals(live, 1, lines(live, "SESSION CLOSE: ", "class=FORWARDER", "reason=CLIENT_ACTION"));
        assertEquals(live, 1, lines(live, "NO MATCHING: no FORWARDER session is registered since "));
        System.out.printf("[NO-MATCHING] both services stopped: closed after %d ms%n", closedMs);
    }

    private static long lines(final String text, final String... parts) {
        return text.lines().filter(line -> java.util.Arrays.stream(parts).allMatch(line::contains)).count();
    }

    private void pollFor(final long ms) {
        final long until = System.nanoTime() + ms * 1_000_000;
        await("the time to pass", () -> System.nanoTime() >= until);
    }

    // ------------------------------------------------------------------------------------------------ the exchange

    /** The exchange open, then two orders. Returns the two order ids. */
    private long[] trade() throws Exception {
        open();
        final long a = id(order());
        final long b = id(order());
        await("every member holds both", this::level);
        return new long[] {a, b};
    }

    /** Genesis, bind, journal, gate. */
    private void open() throws Exception {
        open(true);
    }

    private void open(final boolean withMoney) throws Exception {
        startAll();
        // A member whose first election is still open replays what happened meanwhile and logs no session line for it,
        // so the sessions open once all three take part. Any of them can be the leader whose log is read later.
        for (int i = 0; i < 3; i++) {
            awaitReady(i);
        }
        connectAll();
        final Client admin = clients.get(SessionClass.ADMIN);
        final Client bridge = clients.get(SessionClass.BRIDGE);
        final UnsafeBuffer big = new UnsafeBuffer(new byte[4096]);
        admin.offer(big, ShadowClusterRig.encodeAdopt(big));
        await("adopted", () -> admin.acks.containsKey(70));
        assertEquals(AdminResult.ADOPTED, admin.acks.get(70));
        admin.offer(enc.buf, enc.limits(0x77, 1, 600_000L, 900_000L, 1_024));
        final SetMoneyJournalEncoder journal = new SetMoneyJournalEncoder()
                .wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder()).correlationId(1).enabled(BoolFlag.TRUE);
        admin.offer(enc.buf, MessageHeaderEncoder.ENCODED_LENGTH + journal.encodedLength());
        // the deposit comes from another session: without the wait it can be sequenced before the switch, never journaled
        await("the money journal is on", () -> metric("core_money_journal_enabled") == 1);
        if (withMoney) {
            assertEquals("DEPOSITED", deposit());
        }
        bridge.offer(enc.buf, enc.meFresh(ShadowClusterRig.GENESIS));
        await("bound and journaled", () -> metric("core_consume_position") == 1
                && (!withMoney || metric("core_journal_seq") > 0));
        admin.offer(enc.buf, enc.gateOpen(0x73));
        await("open", () -> admin.acks.containsKey(73));
        assertEquals(AdminResult.ACCEPTED, admin.acks.get(73));
    }

    /** The money part is open too, so deposits wait with the others. */
    private void closedToAllButCancels(final long knownOrder) {
        assertEquals("REJECT START_CHECK", order());
        assertEquals("REJECT START_CHECK", withdraw());
        final long seq = metric("core_journal_seq");
        assertEquals("REJECT START_CHECK", deposit());
        assertEquals("no number is taken", seq, metric("core_journal_seq"));
        assertEquals(1, metric("core_deposits_wait"));
        assertTrue("cancels go on", cancel(knownOrder).startsWith("ACK "));
    }

    private static long id(final String ack) {
        assertTrue(ack, ack.startsWith("ACK "));
        return Long.parseLong(ack.substring(4));
    }

    private String order() {
        final long c = ++corr;
        return ask(SessionClass.GATEWAY, c, () -> enc.limit(c, USER, c, 1, true, ONE / 10, ONE, TimeInForce.GTC, 0L));
    }

    private String cancel(final long order) {
        final long c = ++corr;
        return ask(SessionClass.GATEWAY, c, () -> {
            final CancelOrderEncoder e = new CancelOrderEncoder().wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder())
                    .correlationId(c).userId(USER).orderId(order).requestIdHigh(0x100).requestIdLow(c)
                    .origClientOrderIdHigh(0).origClientOrderIdLow(0);
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        });
    }

    private String deposit() {
        return deposit(++corr);
    }

    private String deposit(final long request) {
        final long c = ++corr;
        return ask(SessionClass.TOOL, c, () -> enc.deposit(c, USER, CoreRestoreRig.usd(), 1_000 * ONE, 0x200, request));
    }

    private String withdraw() {
        final long c = ++corr;
        return ask(SessionClass.TOOL, c, () -> enc.withdraw(c, USER, CoreRestoreRig.usd(), ONE, 0x200, c));
    }

    private String ask(final SessionClass from, final long c, final java.util.function.IntSupplier frame) {
        final Client client = clients.get(from);
        client.offer(enc.buf, frame.getAsInt());
        await("an answer to " + from + " " + c, () -> client.answers.containsKey(c));
        return client.answers.get(c);
    }

    /** One answer, with the same value for every check: MATCH names the newest one, MONEY all of them. */
    private void report(final StartCheckPart part, final List<long[]> checks, final long value) {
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

    /** Both answers are there and the exchange stays closed until the operator's pass of the newest check. */
    private void operatorPasses() {
        final State left = awaitState("only the operator is left", s -> s.operator && s.parts.isEmpty());
        assertEquals("REJECT START_CHECK", order());
        assertEquals("REJECT START_CHECK", withdraw());
        assertEquals("deposits wait for the money part only", 0, metric("core_deposits_wait"));
        final long[] newest = left.checks.get(left.checks.size() - 1);
        final int bytes = new StartCheckPassEncoder().wrapAndApplyHeader(enc.buf, 0, new MessageHeaderEncoder())
                .correlationId(++corr).term(newest[0]).checkTimeUs(newest[1]).part(StartCheckPart.OPERATOR).neverReadHead(0L)
                .encodedLength();
        clients.get(SessionClass.ADMIN).offer(enc.buf, MessageHeaderEncoder.ENCODED_LENGTH + bytes);
        awaitState("no check", s -> s.checks.isEmpty() && !s.operator);
    }

    // ------------------------------------------------------------------------------------------------ what 120 says

    private record State(String parts, boolean operator, String cause, long behindOrderId, List<long[]> checks) { }

    private State latest() {
        return clients.get(SessionClass.PROJECTOR).state;
    }

    private State awaitState(final String what, final java.util.function.Predicate<State> is) {
        await(what, () -> latest() != null && is.test(latest()));
        return latest();
    }

    // ------------------------------------------------------------------------------------------------ the members

    private Path log(final int member, final int start) {
        return work.resolve("member-" + member + "-" + start + ".log");
    }

    private void startAll() throws Exception {
        starts++;
        for (int i = 0; i < 3; i++) {
            launch(i);
        }
    }

    private void start(final int member) throws Exception {
        starts++;
        launch(member);
    }

    private void launch(final int i) throws IOException {
        final ProcessBuilder pb = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-XX:+UseSerialGC", "-Xms512m", "-Xmx1g", "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.util.zip=ALL-UNNAMED",
                "-Dsnapshot.interval.minutes=0", "-Dtest.start.check.hold=" + work.resolve("hold"),
                "-XX:ErrorFile=" + work.resolve("hs_err_pid%p.log"), "-cp", System.getProperty("java.class.path"),
                "com.openexchange.core.infrastructure.persistence.HeldStartCheckMember", "member");
        final Map<String, String> env = pb.environment();
        env.putAll(KitTestSettings.MEMBER);
        env.put("BASE_DIR", Files.createDirectories(work.resolve(state + "-" + i)).toString());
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
        members[i] = pb.redirectErrorStream(true).redirectOutput(log(i, starts).toFile()).start();
    }

    private void kill(final int member) throws InterruptedException {
        members[member].destroyForcibly().waitFor(); // SIGKILL
    }

    /** SIGKILL to all three, then the wait before they may start again. */
    private void killAll() throws Exception {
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

    private int leader() {
        int found = -1;
        for (int i = 0; i < 3; i++) {
            if (members[i].isAlive() && metric(i, "core_cluster_role") == 2) {
                found = found < 0 ? i : 3; // two: an old leader has not noticed yet
            }
        }
        return found == 3 ? -1 : found;
    }

    private int awaitLeaderOtherThan(final int old) {
        await("a new leader", () -> leader() >= 0 && leader() != old);
        return leader();
    }

    private void awaitReady(final int member) {
        await("member " + member + " ready", () -> get(member, "/ready") != null);
    }

    private boolean level() {
        final long at = metric(0, "core_log_position");
        return at > 0 && metric(1, "core_log_position") == at && metric(2, "core_log_position") == at;
    }

    /** From the leader; while an election runs there is none, and this waits for it. */
    private long metric(final String name) {
        final long[] read = new long[1];
        await("a leader that answers for " + name, () -> {
            final int leader = leader();
            final String body = leader < 0 ? null : get(leader, "/metrics");
            read[0] = body == null ? -1 : value(body, name);
            return body != null;
        });
        return read[0];
    }

    private static long metric(final int member, final String name) {
        final String body = get(member, "/metrics");
        return body == null ? -1 : value(body, name);
    }

    private static long value(final String body, final String name) {
        final Matcher x = Pattern.compile("(?m)^" + name + "(?:\\{[^}]*})? (\\S+)$").matcher(body);
        return x.find() ? (long) Double.parseDouble(x.group(1)) : -1;
    }

    private static String get(final int member, final String path) {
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

    private static void copy(final Path from, final Path to) throws IOException {
        try (Stream<Path> files = Files.walk(from)) {
            for (final Path f : (Iterable<Path>) files::iterator) {
                final Path target = to.resolve(from.relativize(f).toString());
                if (Files.isDirectory(f)) {
                    Files.createDirectories(target);
                } else if (!f.getFileName().toString().endsWith(".lck")) {
                    Files.copy(f, target);
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------------------ the clients

    private void await(final String what, final BooleanSupplier done) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!done.getAsBoolean()) {
            for (int i = 0; i < 3; i++) {
                if (members[i].isAlive() || members[i].exitValue() == 137) {
                    continue;
                }
                throw new AssertionError(what + ": member " + i + " exited " + members[i].exitValue() + "\n" + tail(i));
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError(what + "; last state " + latestText() + "\n" + tail(0) + tail(1) + tail(2));
            }
            poll();
            java.util.concurrent.locks.LockSupport.parkNanos(200_000);
        }
    }

    private String latestText() {
        final Client c = clients.get(SessionClass.PROJECTOR);
        return c == null ? "none" : String.valueOf(c.state);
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

    /**
     * Fresh sessions of every class, registered with the leader of now. Every BRIDGE has an identity of its own: the core
     * admits one per identity, and the one a killed leader served stays open until it times out.
     */
    private void connectAll() throws Exception {
        clients.values().forEach(c -> CloseHelper.quietClose(c.client));
        clients.clear();
        for (final SessionClass cls : new SessionClass[] {SessionClass.ADMIN, SessionClass.TOOL,
                SessionClass.GATEWAY, SessionClass.FORWARDER, SessionClass.BRIDGE, SessionClass.PROJECTOR}) {
            connect(cls);
        }
    }

    private void connect(final SessionClass cls) throws Exception {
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
                        .newLeaderTimeoutNs(TimeUnit.SECONDS.toNanos(10)));
            } catch (final RuntimeException notYet) {
                last = notYet;
                poll();
                Thread.sleep(250);
            }
        }
        if (c.client == null) {
            throw new AssertionError("no " + cls + " session\n" + tail(0) + tail(1) + tail(2), last);
        }
        clients.put(cls, c);
        final UnsafeBuffer reg = new UnsafeBuffer(new byte[128]);
        c.offer(reg, TestAuth.encodeRegisterSession(reg, 1, cls, ++identity, true, cls != SessionClass.PROJECTOR, false, false, false, false,
                false, true));
        await(cls + " registered", () -> c.acks.containsKey(80));
        assertEquals(cls + " registers", AdminResult.ACCEPTED, c.acks.get(80));
    }

    private static final class Client implements EgressListener {
        AeronCluster client;
        final Map<Integer, AdminResult> acks = new HashMap<>();
        final Map<Long, String> answers = new HashMap<>();
        State state;
        private long keepAliveNs = System.nanoTime();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();

        void poll() {
            client.pollEgress();
            if (System.nanoTime() - keepAliveNs > 1_000_000_000L) {
                client.sendKeepAlive();
                keepAliveNs = System.nanoTime();
            }
        }

        void offer(final UnsafeBuffer buffer, final int length) {
            final long deadline = System.nanoTime() + 30_000_000_000L;
            while (client.offer(buffer, 0, length) <= 0) {
                assertTrue("an offer is taken within 30 s", System.nanoTime() < deadline);
                poll();
            }
        }

        @Override
        public void onSessionEvent(final long correlationId, final long sessionId, final long termId, final int leader,
                                   final EventCode code, final String detail) {
            if (code != EventCode.OK) {
                System.out.println("[START-CHECK] session event " + code + " " + detail);
            }
        }

        @Override
        public void onMessage(final long sessionId, final long timestamp, final DirectBuffer in, final int offset,
                              final int length, final Header h) {
            header.wrap(in, offset);
            switch (header.templateId()) {
                case AdminAckDecoder.TEMPLATE_ID -> {
                    final AdminAckDecoder d = new AdminAckDecoder().wrapAndApplyHeader(in, offset, header);
                    acks.put(d.refTemplateId(), d.result());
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
                    answers.put(d.correlationId(), "REJECT " + d.reason());
                }
                case WithdrawAckDecoder.TEMPLATE_ID -> answers.put(new WithdrawAckDecoder()
                        .wrapAndApplyHeader(in, offset, header).correlationId(), "WITHDRAWN");
                case WithdrawRejectDecoder.TEMPLATE_ID -> {
                    final WithdrawRejectDecoder d = new WithdrawRejectDecoder().wrapAndApplyHeader(in, offset, header);
                    answers.put(d.correlationId(), "REJECT " + d.reason());
                }
                case StartCheckStateDecoder.TEMPLATE_ID -> {
                    final StartCheckStateDecoder d = new StartCheckStateDecoder().wrapAndApplyHeader(in, offset, header);
                    final String parts = (d.openParts().match() ? "MATCH" : "")
                            + (d.openParts().match() && d.openParts().money() ? " " : "")
                            + (d.openParts().money() ? "MONEY" : "");
                    final boolean operator = d.openParts().operatorPass();
                    final String cause = d.behindCause().name();
                    final long order = d.behindOrderId();
                    final List<long[]> checks = new ArrayList<>();
                    for (final StartCheckStateDecoder.ChecksDecoder c : d.checks()) {
                        checks.add(new long[] {c.term(), c.checkTimeUs()});
                    }
                    state = new State(parts, operator, cause, order, checks);
                }
                default -> { }
            }
        }
    }
}
