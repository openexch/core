// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.generated.DispatchKind;
import com.openexchange.core.infrastructure.generated.ExchangeHoldAction;
import com.openexchange.core.infrastructure.generated.MeCommandReleaseEncoder;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.ReleaseResult;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.StartCheckPart;
import com.openexchange.core.infrastructure.generated.StartCheckPassEncoder;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/** The hold and the seal on three real member processes: leaders are killed, all are restarted, one is rebuilt. */
public class ExchangeHoldProcessTest {

    private static final String FIRST = "restore-0001", SECOND = "restore-0002", BRANCH = "successor-0001";
    private static final long USER = 1, ONE = HoldMembers.ONE;
    private static final int USD = CoreRestoreRig.usd();

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    private HoldMembers m;
    /** The match engine's next journal entry. */
    private long entry = 2;
    /** The releases the match engine has confirmed, by their dispatchSeq. */
    private final Set<Long> confirmed = new HashSet<>();

    @Test(timeout = 900_000)
    public void heldAndSealedOutliveLeadersRestartsAndARebuiltMember() throws Exception {
        try (HoldMembers rig = new HoldMembers(tmp.getRoot().toPath())) {
            m = rig;
            m.startAll();
            m.connectAll();
            m.connect(SessionClass.BRIDGE);
            m.genesis();
            assertEquals("DEPOSITED", m.deposit(USER, USD, 1_000 * ONE));
            bridge(m.enc.meFresh(ShadowClusterRig.GENESIS));
            m.await("bound", () -> m.metric("core_consume_position") == 1);
            m.openGate();
            final long resting = accepted(m.order(USER, true, ONE / 10, ONE));
            final long stray = accepted(m.order(USER, true, ONE / 10, ONE));
            m.everywhere("open", "exchange=open");
            assertEquals("REJECT NOT_CANCELS_ONLY", m.adminCancel(USER, stray));

            // held; the leader dies; everything is refused by the next one, and every member says the same
            assertEquals("ACCEPTED", m.hold(ExchangeHoldAction.HOLD, FIRST));
            final String held = m.everywhere("held on all", "exchange=held restore=" + FIRST);
            everythingRefused("EXCHANGE_HELD", resting);
            final int first = m.leader();
            m.kill(first);
            m.awaitLeaderOtherThan(first);
            m.connectAll();
            m.passStartCheck(entry - 1, money());
            everythingRefused("EXCHANGE_HELD", resting);
            m.start(first);
            assertEquals("the same hold after a leader change", at(held, "heldAt"),
                    at(m.everywhere("held on all three again", "exchange=held restore=" + FIRST), "heldAt"));

            // the whole core stops while held, and comes back from its log
            m.killAll();
            m.startAll();
            m.connectAll();
            assertEquals("ACCEPTED", m.cancelsOnly());
            m.passStartCheck(entry - 1, money());
            assertEquals("the same hold after a restart of all", at(held, "heldAt"),
                    at(m.everywhere("held after a restart", "exchange=held restore=" + FIRST), "heldAt"));
            everythingRefused("EXCHANGE_HELD", resting);

            // lifted: money moves again, orders wait for an operator
            assertEquals("ACCEPTED", m.hold(ExchangeHoldAction.LIFT, FIRST));
            m.everywhere("open on all", "exchange=open");
            assertEquals("DEPOSITED", m.deposit(USER, USD, ONE));
            assertEquals("REJECT GATE_CLOSED", m.order(USER, true, ONE / 10, ONE));
            assertTrue(m.hold(ExchangeHoldAction.HOLD, FIRST).startsWith("REJECT HOLD_MISMATCH"));
            m.connect(SessionClass.BRIDGE); // orders need the forwarder and the bridge
            // it only cancels until then: an ADMIN ends one order, and only that one
            accepted(m.adminCancel(USER, stray));
            confirmReleases(1);
            confirmReleases(1); // of the order, which ended
            assertEquals("REJECT UNKNOWN_ORDER", m.adminCancel(USER, stray));
            m.openGate();
            final long second = accepted(m.order(USER, true, ONE / 10, ONE));

            // held again with two commands on their way: no seal before both have their answer
            assertEquals("ACCEPTED", m.hold(ExchangeHoldAction.HOLD, SECOND));
            assertEquals("commands are missing", "REJECT SEAL_NOT_READY 1", m.seal(SECOND, BRANCH, money()));
            bridge(m.enc.createApplied(resting, USER, 1, 601, ShadowClusterRig.GENESIS, entry++));
            bridge(m.enc.createApplied(second, USER, 1, 602, ShadowClusterRig.GENESIS, entry++));
            m.await("both creates are answered", () -> m.metric("core_exchange_hold_missing") == 2);
            assertEquals("their releases are missing", "REJECT SEAL_NOT_READY 2", m.seal(SECOND, BRANCH, money()));
            confirmReleases(2);
            m.await("nothing is missing", () -> m.metric("core_exchange_hold_missing") == 0);
            final long money = money();
            assertTrue(m.seal(SECOND, BRANCH, money - 1).startsWith("REJECT MONEY_MOVED"));
            assertEquals("ACCEPTED", m.seal(SECOND, BRANCH, money));
            final String sealed = m.everywhere("sealed on all", "exchange=sealed restore=" + SECOND + " successor=" + BRANCH);
            assertEquals(String.valueOf(money), at(sealed, "moneySeq"));
            sealedForGood(resting, money, sealed);

            // a snapshot of the sealed exchange, then the leader dies
            m.snapshot();
            final int last = m.leader();
            m.kill(last);
            final int next = m.awaitLeaderOtherThan(last);
            m.connectAll();
            m.passStartCheck(entry - 1, money);
            sealedForGood(resting, money, sealed);
            m.start(last);
            assertEquals(sealed, m.everywhere("sealed on all three again", "exchange=sealed"));

            // all stop; one member loses its disk and gets another one's
            m.killAll();
            final int lost = (next + 1) % 3;
            IoUtil.delete(m.state(lost).toFile(), false);
            assertTrue("its state is gone", Files.notExists(m.state(lost)));
            HoldMembers.copy(m.state(next), m.state(lost));
            m.startAll();
            m.connectAll();
            theCheckStaysOpen(money);
            assertEquals("the rebuilt member too", sealed, m.everywhere("sealed after a restart", "exchange=sealed"));
            for (int i = 0; i < 3; i++) {
                assertTrue("member " + i + " started from a snapshot", m.log(i).contains("[SNAPSHOT] restored"));
            }
            sealedForGood(resting, money, sealed);
            System.out.println("[HOLD] " + held);
            System.out.println("[HOLD] " + sealed);
        }
    }

    /** After a stop of all three: both parts are answered, and the operator's pass is a command a sealed exchange refuses. */
    private void theCheckStaysOpen(final long money) {
        final HoldMembers.Client told = m.clients.get(SessionClass.PROJECTOR);
        m.await("a check", () -> told.checks != null && !told.checks.isEmpty());
        m.report(StartCheckPart.MATCH, told.checks, entry - 1);
        m.report(StartCheckPart.MONEY, told.checks, money);
        m.await("only the operator is left", () -> m.metric("core_start_check_open_parts") == 4);
        final long[] newest = told.checks.get(told.checks.size() - 1);
        final String answer = m.admin(84, MessageHeaderEncoder.ENCODED_LENGTH + new StartCheckPassEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(m.nextCorr()).term(newest[0])
                .checkTimeUs(newest[1]).part(StartCheckPart.OPERATOR).neverReadHead(0L).encodedLength());
        assertTrue(answer, answer.startsWith("REJECT EXCHANGE_SEALED"));
    }

    private void sealedForGood(final long order, final long money, final String shown) throws Exception {
        everythingRefused("EXCHANGE_SEALED", order);
        assertTrue(m.hold(ExchangeHoldAction.LIFT, SECOND).startsWith("REJECT EXCHANGE_SEALED"));
        assertTrue(m.hold(ExchangeHoldAction.HOLD, "restore-0003").startsWith("REJECT EXCHANGE_SEALED"));
        assertTrue(m.admin(73, m.enc.gateOpen(0x73)).startsWith("REJECT EXCHANGE_SEALED"));
        assertEquals("a repeat of the same seal", "DUPLICATE", m.seal(SECOND, BRANCH, money));
        // the match engine goes on talking: nothing is taken
        final long feed = m.metric("core_consume_position");
        final long dropped = m.metric("core_exchange_seal_dropped_total");
        if (!m.clients.containsKey(SessionClass.BRIDGE)) {
            m.connect(SessionClass.BRIDGE);
        }
        bridge(m.enc.createApplied(order, USER, 1, 601, ShadowClusterRig.GENESIS, entry));
        m.await("the entry is dropped", () -> m.metric("core_exchange_seal_dropped_total") > dropped);
        assertEquals(feed, m.metric("core_consume_position"));
        assertEquals(money, money());
        assertEquals("nothing changed", shown, m.everywhere("sealed", "exchange=sealed"));
    }

    private void everythingRefused(final String reason, final long order) {
        final long before = money();
        assertEquals("REJECT " + reason, m.order(USER, true, ONE / 10, ONE));
        assertEquals("REJECT " + reason, m.cancel(USER, order));
        assertEquals("REJECT " + reason, m.adminCancel(USER, order));
        assertEquals("REJECT " + reason, m.deposit(USER, USD, ONE));
        assertEquals("REJECT " + reason, m.withdraw(USER, USD, ONE));
        assertEquals("no money moved", before, money());
    }

    /** The match engine confirms the next {@code count} releases the core gave the forwarder. */
    private void confirmReleases(final int count) {
        final List<MeDispatchDecoder> releases = new ArrayList<>();
        m.await(count + " releases", () -> {
            releases.clear();
            for (final byte[] b : m.clients.get(SessionClass.FORWARDER).dispatches.values()) {
                final MeDispatchDecoder d = new MeDispatchDecoder().wrap(new UnsafeBuffer(b), 0,
                        MeDispatchDecoder.BLOCK_LENGTH, MeDispatchDecoder.SCHEMA_VERSION);
                if (d.kind() == DispatchKind.RELEASE_ID && !confirmed.contains(d.dispatchSeq())) {
                    releases.add(d);
                }
            }
            return releases.size() == count;
        });
        for (final MeDispatchDecoder d : releases) {
            confirmed.add(d.dispatchSeq());
            final MeCommandReleaseEncoder e = new MeCommandReleaseEncoder()
                    .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).egressSeq(entry).journalSeq(entry++)
                    .meEpoch(ShadowClusterRig.GENESIS).releaseSeq(d.dispatchSeq()).ledgerSize(1)
                    .ledgerCapacity(CoreRestoreRig.ME_CAPACITY).tombstoneRanges(0);
            e.releasesCount(1).next().commandIdHigh(d.commandIdHigh()).idLowFloor(d.commandIdLow()).scope(d.releaseScope())
                    .result(ReleaseResult.APPLIED).removed(1);
            bridge(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }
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
        final long id = Long.parseLong(ack.substring(4));
        assertNotEquals(0, id);
        return id;
    }

    private static String at(final String text, final String key) {
        final Matcher x = Pattern.compile(key + "=(\\S+)").matcher(text);
        assertTrue(text, x.find());
        return x.group(1);
    }
}
