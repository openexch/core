// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.application.engine.order.AddMarketTest;
import com.openexchange.core.application.engine.time.DeadlineIndex;
import com.openexchange.core.domain.commands.AddMarketCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CoreLimitsSetEncoder;
import com.openexchange.core.infrastructure.generated.DispatchKind;
import com.openexchange.core.infrastructure.generated.ExchangeHoldAction;
import com.openexchange.core.infrastructure.generated.ExchangeSealEncoder;
import com.openexchange.core.infrastructure.generated.GateReason;
import com.openexchange.core.infrastructure.generated.GateState;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MeMarketAddedEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderEntryGateEncoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckPart;
import com.openexchange.core.infrastructure.generated.StartCheckPassEncoder;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail;
import com.openexchange.core.infrastructure.persistence.CoreMemberCompat;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.IoUtil;
import org.agrona.concurrent.SystemNanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * One story on three real member processes and one log: genesis, the limits, the start check, a market added while nothing
 * matches, an archive that stands still, a hold and a seal, and every member rebuilt. After every step the three members
 * take a snapshot of the same position, and its hash and its size are the same on all of them.
 */
public class JoinedCoreProcessTest {

    private static final long ONE = HoldMembers.ONE, GENESIS = ShadowClusterRig.GENESIS;
    private static final long USER = 1, SECOND = 2, THIRD = 3;
    private static final int USD = CoreRestoreRig.usd();
    private static final int REMEMBERED = CoreLimits.MIN_REMEMBERED_REQUESTS, USERS = 4, OPEN = 60;
    /** More GTD orders than two sweeps end. */
    private static final int EXPIRING = 2 * DeadlineIndex.MOST_ORDERS + 44;
    private static final long REMEMBERED_MS = CoreLimits.MIN_MONEY_REQUEST_TTL_MS;
    private static final MarketDef ADDED = new MarketDef(6, "A6-USD", 6, USD, ONE / 2, ONE, 100 * ONE, ONE / 10);
    private static final String HOLD = "restore-0001", LAST = "restore-0002", BRANCH = "successor-0001";
    private static final int MARKET_ADDED_RECORD = 5;

    @Rule(order = 0)
    public final StartOver startOver = new StartOver();

    @Rule(order = 1)
    public final TemporaryFolder tmp = new TemporaryFolder();

    private HoldMembers m;
    /** The match engine's next journal entry. */
    private long entry = 1;
    private long leg = 600;
    private long request = 1_000_000;
    private int step;

    @Test(timeout = 3_000_000)
    public void everyMemberHoldsTheSameStateAfterEveryStep() throws Exception {
        try (HoldMembers rig = new HoldMembers(tmp.getRoot().toPath())) {
            m = rig;
            m.settings = (member, env) -> env.put("TRANSPORT_DRIVER_THREADING", "dedicated"); // the recorder has its own thread
            anotherGenerationIsRefused();
            genesisAndLimits();
            final List<Long> resting = theBounds();
            theSweepBacklog();
            theStartCheck(resting);
            theAddedMarket();
            theArchiveThatStands();
            theHoldAndTheSeal();
            everyMemberRebuilt();
        }
    }

    // ------------------------------------------------------------------------------------------------ the steps

    private void anotherGenerationIsRefused() throws Exception {
        otherGeneration(0, 1, 2);
        m.startAll();
        m.connect(SessionClass.ADMIN);
        m.killAll();
        thisGeneration();
        m.startAll();
        for (int i = 0; i < 3; i++) {
            ended(i, 78);
            IoUtil.delete(m.state(i).toFile(), false);
        }
        Thread.sleep(HoldMembers.DEAD_MS);
    }

    private void genesisAndLimits() throws Exception {
        m.startAll();
        m.connectAll();
        m.connect(SessionClass.BRIDGE);
        final UnsafeBuffer big = new UnsafeBuffer(new byte[4096]);
        final int adopt = ShadowClusterRig.encodeAdopt(big);
        m.clients.get(SessionClass.ADMIN).offer(big, adopt);
        m.await("adopted", () -> m.clients.get(SessionClass.ADMIN).acks.containsKey(70));
        assertTrue(m.admin(73, m.enc.gateOpen(0x73)).startsWith("REJECT LIMITS_MISSING"));
        assertEquals("REJECT LIMITS_MISSING", m.deposit(USER, USD, ONE));
        assertEquals("ACCEPTED", limits(1, 900_000, REMEMBERED, USERS, OPEN));
        m.clients.get(SessionClass.ADMIN).offer(m.enc.buf, MessageHeaderEncoder.ENCODED_LENGTH + new SetMoneyJournalEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(1).enabled(BoolFlag.TRUE)
                .encodedLength());
        m.await("the money journal is on", () -> m.metric("core_money_journal_enabled") == 1);
        bridge(m.enc.meFresh(GENESIS));
        entry++;
        m.await("bound", () -> m.metric("core_consume_position") == 1);
        m.openGate();
        same("genesis");

        // a member of another generation without any state meets the leader and ends
        final int other = (m.awaitLeader() + 1) % 3;
        m.members[other].destroyForcibly().waitFor();
        m.rest(HoldMembers.DEAD_MS);
        IoUtil.delete(m.state(other).toFile(), false);
        otherGeneration(other);
        m.mayExit.add(other);
        m.start(other);
        ended(other, 1);
        assertEquals("the others go on", "DEPOSITED", m.deposit(USER, USD, 100_000 * ONE));
        thisGeneration();
        m.rest(HoldMembers.DEAD_MS);
        m.start(other);
        m.awaitReady(other);
        m.mayExit.clear();
        same("the member of another generation was refused");
    }

    /** The orders that rest without an answer of the match engine. */
    private List<Long> theBounds() throws Exception {
        for (long user = SECOND; user <= USERS; user++) {
            assertEquals("DEPOSITED", m.deposit(user, USD, 100_000 * ONE));
        }
        assertEquals("REJECT TOO_MANY_USERS", m.deposit(USERS + 1, USD, ONE));
        final List<Long> resting = new ArrayList<>();
        final long orderRequest = ++request, moneyRequest = ++request;
        final String first = order(USER, orderRequest, 1, ONE / 10, TimeInForce.GTC, 0);
        resting.add(accepted(first));
        assertEquals("DEPOSITED", m.deposit(USER, USD, ONE, moneyRequest));

        // the same two requests on every member, each while it leads
        final Set<Integer> led = new HashSet<>();
        for (int change = 0; led.size() < 3; change++) {
            assertTrue("every member leads once within 12 changes: " + led, change < 12);
            final long money = money();
            final int leader = m.awaitLeader();
            assertEquals("answered from memory by member " + leader, first,
                    order(USER, orderRequest, 1, ONE / 10, TimeInForce.GTC, 0));
            assertEquals("DEPOSITED", m.deposit(USER, USD, ONE, moneyRequest));
            settle();
            assertEquals("no second booking", money, money());
            assertEquals("no second order", 1, m.metric("core_open_orders"));
            led.add(leader);
            if (led.size() < 3) {
                changeLeader();
            }
        }

        while (resting.size() < OPEN) {
            resting.add(accepted(order(USER, ++request, 1, ONE / 10, TimeInForce.GTC, 0)));
        }
        assertEquals("REJECT TOO_MANY_OPEN_ORDERS", order(USER, ++request, 1, ONE / 10, TimeInForce.GTC, 0));
        settle();
        for (long left = REMEMBERED - m.metric("core_remembered_requests"); left > 0; left--) {
            assertEquals("DEPOSITED", m.deposit(SECOND, USD, ONE));
        }
        settle();
        assertEquals(REMEMBERED, m.metric("core_remembered_requests"));
        assertEquals("REJECT TOO_MANY_PENDING_REQUESTS", order(USER, ++request, 1, ONE / 10, TimeInForce.GTC, 0));
        assertEquals("a deposit has the reserve", "DEPOSITED", m.deposit(SECOND, USD, ONE));
        same("the bounds");
        assertEquals("ACCEPTED", limits(2, 900_000, 100_000, 10, 2_000));
        return resting;
    }

    /** The leader dies before orders expire that take three sweeps, and the next one ends them. */
    private void theSweepBacklog() throws Exception {
        final long expires = System.currentTimeMillis() + 30_000;
        final Set<Long> expiring = new HashSet<>();
        for (int i = 0; i < EXPIRING; i++) {
            final long user = i % 2 == 0 ? SECOND : THIRD;
            final long order = accepted(order(user, ++request, 1, ONE / 10, TimeInForce.GTD, expires * 1_000));
            expiring.add(order);
            bridge(m.enc.createApplied(order, user, 1, ++leg, GENESIS, entry++));
            m.rest(10); // below the rate limit of a user
        }
        m.await("every create is answered", () -> m.metric("core_consume_position") == entry - 1);
        final long early = expires - System.currentTimeMillis() - 500;
        assertTrue("the orders are there before they expire: " + early, early > 0);
        m.rest(early);
        final int leader = m.awaitLeader();
        m.members[leader].destroyForcibly().waitFor();
        assertTrue("it died before the first one expired", System.currentTimeMillis() < expires);
        m.awaitLeaderOtherThan(leader);
        m.connectAll();
        assertTrue("the whole backlog was due at once", System.currentTimeMillis() > expires);
        m.passStartCheck(entry - 1, money());
        m.await("a cancel for every expired order", () -> {
            m.pending();
            return cancelled().containsAll(expiring);
        });
        assertEquals("and for no other", expiring, cancelled());
        m.rest(HoldMembers.DEAD_MS);
        m.start(leader);
        m.awaitReady(leader);
        same("the sweep backlog");
    }

    private void theStartCheck(final List<Long> resting) throws Exception {
        final long money = money();
        final int first = restartAll();
        final List<long[]> check = List.copyOf(m.clients.get(SessionClass.PROJECTOR).checks);
        assertEquals("one check", 1, check.size());
        final long head = entry + 1;
        m.report(StartCheckPart.MATCH, check, head); // two entries this core has not read
        m.report(StartCheckPart.MONEY, check, money);
        everyMember("the match engine and the operator are missing", "core_start_check_open_parts", 5);
        assertTrue(pass(StartCheckPart.OPERATOR, 0).startsWith("REJECT START_CHECK"));
        assertTrue(pass(StartCheckPart.MATCH, 0).startsWith("REJECT START_CHECK"));
        assertEquals("REJECT START_CHECK", order(USER, ++request, 1, ONE / 10, TimeInForce.GTC, 0));

        m.kill(first);
        m.awaitLeaderOtherThan(first);
        connectForChecks();
        m.await("the check of the start alone is open", () -> m.clients.get(SessionClass.PROJECTOR).checks.size() == 1);
        assertEquals(check.get(0)[0], m.clients.get(SessionClass.PROJECTOR).checks.get(0)[0]);
        m.await("the answers were for the leader that died", () -> m.metric("core_start_check_open_parts") == 7);
        m.report(StartCheckPart.MATCH, check, head);
        m.report(StartCheckPart.MONEY, check, money);
        m.await("the unread head stands", () -> m.metric("core_start_check_open_parts") == 5);
        assertTrue(pass(StartCheckPart.MATCH, 0).startsWith("REJECT START_CHECK"));
        m.connect(SessionClass.BRIDGE);
        for (int i = 0; i < 2; i++) {
            bridge(m.enc.createApplied(resting.get(i), USER, 1, ++leg, GENESIS, entry++));
        }
        assertEquals(head, entry - 1);
        m.await("the entries came: only the operator is left", () -> m.metric("core_start_check_open_parts") == 4);
        assertEquals("ACCEPTED", pass(StartCheckPart.OPERATOR, 0));
        accepted(order(USER, ++request, 1, ONE / 10, TimeInForce.GTC, 0));
        m.start(first);
        m.awaitReady(first);
        same("the start check, its entries came");

        // the entries never come, and an operator says so
        final long now = money();
        restartAll();
        final List<long[]> again = List.copyOf(m.clients.get(SessionClass.PROJECTOR).checks);
        assertEquals(1, again.size());
        final long never = entry + 2;
        m.report(StartCheckPart.MATCH, again, never);
        m.report(StartCheckPart.MONEY, again, now);
        everyMember("the match engine and the operator are missing", "core_start_check_open_parts", 5);
        assertTrue("another head", pass(StartCheckPart.MATCH, never - 1).startsWith("REJECT START_CHECK"));
        assertEquals("ACCEPTED", pass(StartCheckPart.MATCH, never));
        assertEquals("ACCEPTED", pass(StartCheckPart.OPERATOR, 0));
        everyMember("no check", "core_start_checks_open", 0);
        m.connect(SessionClass.BRIDGE);
        accepted(order(USER, ++request, 1, ONE / 10, TimeInForce.GTC, 0));
        same("the start check, an operator named the head");
    }

    private void theAddedMarket() throws Exception {
        m.clients.remove(SessionClass.FORWARDER).client.close();
        final long noMatching = 1L << GateReason.NO_MATCHING.value();
        everyMember("nothing matches", "core_order_entry_gate_reasons", noMatching);
        assertEquals("REJECT NO_MATCHING", order(USER, ++request, 1, ONE / 10, TimeInForce.GTC, 0));

        final RiskConfigSetCommand risk = new RiskConfigSetCommand();
        risk.configVersion = 1;
        risk.marketId = ADDED.marketId();
        risk.minQuantity = ONE / 10;
        risk.maxQuantity = 50 * ONE;
        risk.minNotional = ONE;
        risk.maxNotional = 400 * ONE;
        risk.priceCollarBps = 1_500;
        risk.maxOrdersPerSec = 7;
        risk.maxOrdersPerMin = 70;
        risk.maxOpenOrders = 17;
        risk.maxPositionPerMarket = 60 * ONE;
        risk.marketBuySlippageBps = 300;
        final byte[] add = AddMarketTest.frame(new AddMarketCommand(m.nextCorr(), GENESIS, 1, ADDED,
                new AssetDef[] {new AssetDef(ADDED.baseAssetId(), "A6", 8)}, risk, 5 * ONE, 2 * ONE));
        m.enc.buf.putBytes(0, add);
        assertEquals("ACCEPTED", m.admin(78, add.length));
        m.connect(SessionClass.FORWARDER);
        everyMember("orders again", "core_order_entry_gate_reasons", 0);
        assertTrue(openMarket().startsWith("REJECT BOOK_NOT_READY"));
        final long at = entry++;
        bridge(MessageHeaderEncoder.ENCODED_LENGTH + new MeMarketAddedEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).egressSeq(at).journalSeq(at).meEpoch(GENESIS)
                .configVersion(2).marketId(ADDED.marketId()).symbol(ADDED.symbol()).minPrice(ADDED.minPrice())
                .maxPrice(ADDED.maxPrice()).tickSize(ADDED.tickSize()).encodedLength());
        m.await("the book is read", () -> m.metric("core_consume_position") == at);
        assertEquals("ACCEPTED", openMarket());
        // the limit of open orders of a market counts those of all markets, and the first user has more than 17
        accepted(order(USERS, ++request, ADDED.marketId(), 5 * ONE, TimeInForce.GTC, 0));
        assertEquals("DEPOSITED", m.deposit(USER, ADDED.baseAssetId(), 3 * ONE));
        final long c = m.nextCorr();
        final HoldMembers.Client admin = m.clients.get(SessionClass.ADMIN);
        assertEquals("PAGE users=" + USERS + " next=0", m.ask(SessionClass.ADMIN, c, () -> MessageHeaderEncoder.ENCODED_LENGTH
                + new RequestLedgerPageEncoder().wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(c)
                .changedSince(0).afterUserId(0).maxRows(1_000).encodedLength()));
        assertTrue(admin.ledger.toString(), admin.ledger.contains(USER + " asset " + ADDED.baseAssetId() + " available " + 3 * ONE));
        same("the added market");
    }

    private void theArchiveThatStands() throws Exception {
        m.options = member -> List.of("-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:" + debugPort(member));
        restartAll();
        m.passStartCheck(entry - 1, money());

        final int follower = (m.awaitLeader() + 1) % 3;
        m.mayExit.add(follower);
        final StuckArchiveProcessTest.RecorderHold one = new StuckArchiveProcessTest.RecorderHold(debugPort(follower));
        final long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (m.members[follower].isAlive()) {
            assertTrue("a follower whose archive stands ends", System.nanoTime() < until);
            assertEquals("DEPOSITED", m.deposit(USER, USD, ONE));
            Thread.sleep(5);
        }
        one.close();
        assertEquals(1, m.members[follower].exitValue());
        m.rest(HoldMembers.DEAD_MS);
        m.start(follower);
        m.awaitReady(follower);
        m.mayExit.clear();
        same("the archive of a follower stood");

        // the leader: what it is sent now has no answer, so every request is sent again to the next one
        final long before = money();
        final int leader = m.awaitLeader();
        m.mayExit.add(leader);
        final StuckArchiveProcessTest.RecorderHold two = new StuckArchiveProcessTest.RecorderHold(debugPort(leader));
        final HoldMembers.Client tool = m.clients.get(SessionClass.TOOL);
        final List<Long> sent = new ArrayList<>();
        final long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (m.members[leader].isAlive()) {
            assertTrue("a leader whose archive stands ends", System.nanoTime() < limit);
            if (sent.size() < 200) {
                final long r = ++request;
                sent.add(r);
                tool.client.offer(m.enc.buf, 0, m.enc.deposit(m.nextCorr(), USER, USD, ONE, 0x200, r));
            }
            tool.poll();
            Thread.sleep(50);
        }
        two.close();
        assertEquals(1, m.members[leader].exitValue());
        m.awaitLeaderOtherThan(leader);
        m.connectAll();
        m.passStartCheck(entry - 1, money());
        for (final long r : sent) {
            assertEquals("DEPOSITED", m.deposit(USER, USD, ONE, r));
        }
        settle();
        assertEquals("each request once", before + sent.size(), money());
        m.rest(HoldMembers.DEAD_MS);
        m.start(leader);
        m.awaitReady(leader);
        m.mayExit.clear();
        same("the archive of the leader stood");
        final long money = money();
        m.killAll();
        sameJournals(money);
        m.options = member -> List.of();
        m.startAll();
        m.connectAll();
        m.passStartCheck(entry - 1, money);
        for (int i = 0; i < 3; i++) {
            m.awaitReady(i);
        }
    }

    private void theHoldAndTheSeal() throws Exception {
        assertEquals("ACCEPTED", limits(3, REMEMBERED_MS, 100_000, 10, 2_000));
        final long asked = ++request;
        assertEquals("DEPOSITED", m.deposit(USER, USD, ONE, asked));
        settle();
        final long money = money();
        assertEquals("ACCEPTED", m.hold(ExchangeHoldAction.HOLD, HOLD));
        m.everywhere("held on all", "exchange=held restore=" + HOLD);
        m.disconnect(); // a silent client loses its session
        Thread.sleep(REMEMBERED_MS + 5_000);
        final int leader = m.awaitLeader();
        m.kill(leader);
        m.awaitLeaderOtherThan(leader);
        m.connectAll();
        assertEquals("held for longer than it is remembered", "DEPOSITED", m.deposit(USER, USD, ONE, asked));
        assertEquals("REJECT EXCHANGE_HELD", m.deposit(USER, USD, ONE));
        m.start(leader);
        m.awaitReady(leader);
        same("the hold");
        assertEquals("ACCEPTED", m.hold(ExchangeHoldAction.LIFT, HOLD));
        assertEquals("after the lift", "DEPOSITED", m.deposit(USER, USD, ONE, asked));
        settle();
        assertEquals("booked once", money, money());

        assertEquals("ACCEPTED", m.hold(ExchangeHoldAction.HOLD, LAST));
        settle();
        final long missing = m.metric("core_exchange_hold_missing");
        assertEquals("only answers and confirmations of the match engine: " + missing, 0, missing & ~3);
        final ExchangeSealEncoder e = new ExchangeSealEncoder().wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder())
                .correlationId(m.nextCorr()).restoreId(LAST).successorBranch(BRANCH).expectedMoneySeq(money);
        e.acceptedMissing().clear().commands((missing & 1) != 0).releases((missing & 2) != 0);
        assertEquals("ACCEPTED", m.admin(88, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength()));
        m.everywhere("sealed on all", "exchange=sealed restore=" + LAST + " successor=" + BRANCH);
        same("the seal");
    }

    private void everyMemberRebuilt() throws Exception {
        final long money = money();
        m.disconnect();
        for (int i = 0; i < 3; i++) {
            m.kill(i);
            m.start(i);
            m.awaitReady(i);
            assertTrue("member " + i + " started from its snapshot", m.log(i).contains("[SNAPSHOT] restored"));
            m.await("a leader", () -> m.leader() >= 0);
            m.kill(i);
            IoUtil.delete(m.state(i).toFile(), false);
            m.start(i);
            m.awaitReady(i);
            assertTrue("member " + i + " started from nothing", !m.log(i).contains("[SNAPSHOT] restored"));
            m.await("a leader", () -> m.leader() >= 0);
            same("member " + i + " rebuilt");
        }
        m.killAll();
        sameJournals(money);
    }

    // ------------------------------------------------------------------------------------------------ the members

    /** A snapshot of one position on all three members: the same hash of the state and the same size. */
    private void same(final String what) throws Exception {
        m.snapshot();
        final String[] metrics = {"core_snapshot_last_log_position", "core_snapshot_state_hash", "core_snapshot_last_bytes",
                "core_journal_seq", "core_order_journal_seq", "core_consume_position", "core_open_orders",
                "core_remembered_requests"};
        final String[] shown = new String[3];
        m.await(what + ": one state on all members", () -> {
            for (int i = 0; i < 3; i++) {
                final StringBuilder b = new StringBuilder();
                for (final String name : metrics) {
                    b.append(name.substring(5)).append('=').append(HoldMembers.metric(i, name)).append(' ');
                }
                shown[i] = b.toString();
            }
            return !shown[0].contains("=-1 ") && shown[0].equals(shown[1]) && shown[0].equals(shown[2]);
        });
        System.out.println("[JOINED] " + ++step + " " + what + ": " + shown[0]);
    }

    private void everyMember(final String what, final String metric, final long value) {
        for (int i = 0; i < 3; i++) {
            final int member = i;
            m.await(what + " on member " + i, () -> HoldMembers.metric(member, metric) == value);
        }
    }

    /** The metrics are published every 500 ms. */
    private void settle() throws InterruptedException {
        m.rest(1_500);
    }

    private void changeLeader() throws Exception {
        final int old = m.awaitLeader();
        m.kill(old);
        m.awaitLeaderOtherThan(old);
        m.connectAll();
        m.passStartCheck(entry - 1, money());
        m.start(old);
        m.awaitReady(old);
        m.connect(SessionClass.BRIDGE);
    }

    /** All three killed and started; the sessions of the start check are there. The leader. */
    private int restartAll() throws Exception {
        m.killAll();
        m.startAll();
        connectForChecks();
        m.await("a check", () -> !m.clients.get(SessionClass.PROJECTOR).checks.isEmpty());
        for (int i = 0; i < 3; i++) {
            m.awaitReady(i);
        }
        return m.awaitLeader();
    }

    private void connectForChecks() throws Exception {
        m.connectAll();
        m.await("the state of the start check", () -> m.clients.get(SessionClass.PROJECTOR).checks != null);
    }

    private void otherGeneration(final int... members) {
        final Set<Integer> other = new HashSet<>();
        for (final int i : members) {
            other.add(i);
        }
        m.main = i -> other.contains(i) ? "com.openexchange.core.infrastructure.persistence.MemberCompatSeamMain"
                : "com.openexchange.core.Main";
        m.options = i -> other.contains(i) ? List.of("-Dtest.member.compat=" + otherGeneration() + ".1") : List.of();
    }

    private static int otherGeneration() {
        return CoreMemberCompat.MEMBER_COMPAT.generation() - 1;
    }

    private void thisGeneration() {
        m.main = i -> "com.openexchange.core.Main";
        m.options = i -> List.of();
    }

    private void ended(final int member, final int exit) throws Exception {
        final long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (m.members[member].isAlive()) {
            assertTrue("member " + member + " ends", System.nanoTime() < until);
            m.rest(100);
        }
        assertEquals(m.log(member), exit, m.members[member].exitValue());
        assertTrue(m.log(member), m.log(member).contains("member version incompatible")
                && m.log(member).contains("g" + otherGeneration() + ".1"));
    }

    private static int debugPort(final int member) {
        return HoldMembers.PORT_BASE + member * HoldMembers.STRIDE + 90;
    }

    // ------------------------------------------------------------------------------------------------ the frames

    private String limits(final long version, final long moneyMs, final int remembered, final int users, final int open) {
        return m.admin(77, MessageHeaderEncoder.ENCODED_LENGTH + new CoreLimitsSetEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(m.nextCorr()).configVersion(version)
                .orderRequestTtlMs(CoreLimits.MAX_ORDER_REQUEST_TTL_MS).moneyRequestTtlMs(moneyMs).orderEventRingCapacity(1_024)
                .maxRememberedRequests(remembered).maxUsers(users).maxOpenOrders(open).encodedLength());
    }

    private String order(final long user, final long id, final int market, final long price, final TimeInForce tif,
                         final long expiresAtUs) {
        final long c = m.nextCorr();
        return m.ask(SessionClass.GATEWAY, c, () -> m.enc.limit(c, user, id, market, true, price, ONE, tif, expiresAtUs));
    }

    private String openMarket() {
        return m.admin(73, MessageHeaderEncoder.ENCODED_LENGTH + new OrderEntryGateEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(m.nextCorr())
                .marketId(ADDED.marketId()).state(GateState.OPEN).reason(GateReason.ADMIN).encodedLength());
    }

    private String pass(final StartCheckPart part, final long neverReadHead) {
        final List<long[]> checks = m.clients.get(SessionClass.PROJECTOR).checks;
        final long[] newest = checks.get(checks.size() - 1);
        return m.admin(84, MessageHeaderEncoder.ENCODED_LENGTH + new StartCheckPassEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(m.nextCorr()).term(newest[0])
                .checkTimeUs(newest[1]).part(part).neverReadHead(neverReadHead).encodedLength());
    }

    private void bridge(final int length) {
        m.clients.get(SessionClass.BRIDGE).offer(m.enc.buf, length);
    }

    private long money() {
        final long[] seq = new long[1];
        m.await("the money sequence", () -> (seq[0] = m.metric("core_journal_seq")) >= 0);
        return seq[0];
    }

    private static long accepted(final String ack) {
        assertTrue(ack, ack.startsWith("ACK "));
        return Long.parseLong(ack.substring(4));
    }

    /** The orders the forwarder has a cancel for. */
    private Set<Long> cancelled() {
        final Set<Long> orders = new HashSet<>();
        for (final byte[] b : m.clients.get(SessionClass.FORWARDER).dispatches.values()) {
            final MeDispatchDecoder d = new MeDispatchDecoder().wrap(new UnsafeBuffer(b), 0, MeDispatchDecoder.BLOCK_LENGTH,
                    MeDispatchDecoder.SCHEMA_VERSION);
            if (d.kind() == DispatchKind.CANCEL) {
                assertTrue("one cancel for order " + d.omsOrderId(), orders.add(d.omsOrderId()));
            }
        }
        return orders;
    }

    // ------------------------------------------------------------------------------------------------ the money journals

    /** Every member has each record once, from the first on, and the records of all three have the same bytes. */
    private void sameJournals(final long last) throws Exception {
        final List<TreeMap<Long, String>> all = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            all.add(records(i));
        }
        long shortest = Long.MAX_VALUE;
        for (final TreeMap<Long, String> one : all) {
            assertEquals("from the first record on", 1L, (long) one.firstKey());
            assertEquals("without a hole", (long) one.lastKey(), one.size());
            shortest = Math.min(shortest, one.lastKey());
        }
        assertTrue("up to the last record, or to the flush before the kill: " + shortest + " of " + last, shortest >= last - 1);
        for (long seq = 1; seq <= shortest; seq++) {
            assertEquals("record " + seq + " of members 0 and 1", all.get(0).get(seq), all.get(1).get(seq));
            assertEquals("record " + seq + " of members 0 and 2", all.get(0).get(seq), all.get(2).get(seq));
        }
        final long added = all.get(0).headMap(shortest, true).values().stream()
                .filter(r -> new UnsafeBuffer(HexFormat.of().parseHex(r)).getShort(2, ByteOrder.LITTLE_ENDIAN) == MARKET_ADDED_RECORD)
                .count();
        assertEquals("the record of the added market", 1, added);
        System.out.println("[JOINED] money journals: " + shortest + " records, byte-equal on all three members");
    }

    /** What a reader of the stopped member's archive gets, by number; it is read from a copy. */
    private TreeMap<Long, String> records(final int member) throws Exception {
        final Path copy = tmp.getRoot().toPath().resolve("read-" + member);
        IoUtil.delete(copy.toFile(), true);
        assertEquals(0, new ProcessBuilder("cp", "-r", "--sparse=always", m.state(member).resolve("archive").toString(),
                copy.toString()).inheritIO().start().waitFor());
        final String dir = "/dev/shm/aeron-hold-read-" + System.nanoTime();
        final TreeMap<Long, String> records = new TreeMap<>();
        try (ArchivingMediaDriver driver = ArchivingMediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(dir)
                        .threadingMode(ThreadingMode.SHARED).termBufferSparseFile(true).dirDeleteOnStart(true)
                        .dirDeleteOnShutdown(true),
                new Archive.Context().aeronDirectoryName(dir).archiveDir(copy.toFile()).deleteArchiveOnStart(false)
                        // as the member writes it: after a kill it settles whether a last record across a page boundary is whole
                        .recordChecksum(io.aeron.archive.checksum.Checksums.crc32c())
                        .controlChannelEnabled(false).recordingEventsEnabled(false)
                        .archiveClientContext(new AeronArchive.Context().controlResponseChannel("aeron:ipc"))
                        .replicationChannel("aeron:udp?endpoint=localhost:0").threadingMode(ArchiveThreadingMode.SHARED));
             AeronArchive archive = AeronArchive.connect(new AeronArchive.Context().aeronDirectoryName(dir)
                     .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"))) {
            final JournalRecordings.Chain chain = JournalRecordings.held(JournalRecordings.list(archive, "aeron:ipc",
                    InfrastructureConstants.MONEY_JOURNAL_STREAM_ID), JournalRecordings.MONEY);
            assertEquals("member " + member, null, chain.refused());
            final com.openexchange.cluster.shadow.ShadowReplay replay = new com.openexchange.cluster.shadow.ShadowReplay(
                    archive.context().aeron(), archive, SystemNanoClock.INSTANCE);
            for (final JournalRecordings.Part part : chain.parts()) {
                final long id = part.recording().recordingId(), from = part.recording().startPosition();
                final long to = archive.getStopPosition(id);
                if (to <= from) {
                    continue;
                }
                replay.readAll(id, from, to, (buffer, offset, length, header) -> {
                    final long seq = buffer.getLong(offset + MoneyJournalTail.JOURNAL_SEQ_OFFSET, ByteOrder.LITTLE_ENDIAN);
                    if (seq < part.endSeq()) {
                        final byte[] bytes = new byte[length];
                        buffer.getBytes(offset, bytes);
                        assertEquals("record " + seq + " once on member " + member, null,
                                records.put(seq, HexFormat.of().formatHex(bytes)));
                    }
                }, System.nanoTime() + 60_000_000_000L);
            }
        }
        IoUtil.delete(copy.toFile(), true);
        return records;
    }
}
