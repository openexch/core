// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.AccountLockReason;
import com.openexchange.core.infrastructure.generated.CancelOrderEncoder;
import com.openexchange.core.infrastructure.generated.DispatchKind;
import com.openexchange.core.infrastructure.generated.FeedHaltReason;
import com.openexchange.core.infrastructure.generated.FeedLatchClearEncoder;
import com.openexchange.core.infrastructure.generated.MeCommandOutcomeEncoder;
import com.openexchange.core.infrastructure.generated.MeCommandReleaseEncoder;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTerminalEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.QuarantineOrderEncoder;
import com.openexchange.core.infrastructure.generated.ReleaseResult;
import com.openexchange.core.infrastructure.generated.ReleaseScope;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SetAccountLockEncoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * An order whose leg the match engine does not have, on three real member processes in {@code SNAPSHOT_MODE=shadow} with the
 * real follower producer and the real pullers: the quarantine exit is asked for before the snapshot, all three members are
 * killed and start from the shadow copy, and the match engine's answer comes after that. The order with the exit ends on every
 * member, the one whose owner had asked for the cancel stays on every member.
 */
public class ExitWithoutLegProcessTest {

    private static final long ONE = HoldMembers.ONE, ASKED = 1, NOT_ASKED = 2;
    private static final int USD = CoreRestoreRig.usd(), UNKNOWN_LEG = 4;

    @Rule(order = 0)
    public final StartOver startOver = new StartOver();

    @Rule(order = 1)
    public final TemporaryFolder tmp = new TemporaryFolder();

    private HoldMembers m;
    /** The match engine's next journal entry. */
    private long entry = 2;

    @Test(timeout = 900_000)
    public void theExitIsStillAskedForAfterEveryMemberStartedFromTheShadow() throws Exception {
        try (HoldMembers rig = new HoldMembers(tmp.getRoot().toPath())) {
            m = rig;
            m.settings = (member, env) -> {
                env.put("SNAPSHOT_MODE", "shadow");
                env.put("SHADOW_PRODUCER", "designated-follower");
                env.put("SHADOW_PRODUCER_BUFFER_MB", "64");
                env.put("SHADOW_PULL_SOURCES", IntStream.range(0, 3).filter(i -> i != member).mapToObj(i -> "localhost:"
                        + (HoldMembers.PORT_BASE + i * HoldMembers.STRIDE + 1)).collect(Collectors.joining(",")));
            };
            m.startAll();
            m.connectAll();
            m.connect(SessionClass.BRIDGE);
            m.genesis();
            assertEquals("DEPOSITED", m.deposit(ASKED, USD, 1_000 * ONE));
            assertEquals("DEPOSITED", m.deposit(NOT_ASKED, USD, 1_000 * ONE));
            bridge(m.enc.meFresh(ShadowClusterRig.GENESIS));
            m.await("bound", () -> m.metric("core_consume_position") == 1);
            m.openGate();
            final long asked = order(ASKED, 601);
            final long notAsked = order(NOT_ASKED, 602);

            // the entries with both orders' ends cannot be read, and an operator skips them
            skippedEnd(asked, ASKED, 601);
            skippedEnd(notAsked, NOT_ASKED, 602);
            assertTrue(m.cancel(NOT_ASKED, notAsked).startsWith("ACK "));
            for (final long user : new long[] {ASKED, NOT_ASKED}) {
                assertEquals("ACCEPTED", lock(user, 0, true));
            }
            assertEquals("ACCEPTED", quarantine(asked));
            assertEquals("ACCEPTED", quarantine(notAsked));
            assertEquals("ACK " + asked, exit(ASKED, asked));
            final MeDispatchDecoder cancelAsked = cancelOf(asked), cancelNotAsked = cancelOf(notAsked);
            everyMember("two open orders", "core_open_orders", 2);

            // a shadow is only written by a producer that is armed, which it is a while after the start
            for (int i = 0; i < 3; i++) {
                final int member = i;
                m.await("member " + i + " can write the shadow", () -> logged(member, "[SHADOW-PRODUCER] writer armed") == 1);
            }
            final int leader = m.leader();
            assertTrue(leader >= 0);
            m.snapshot();
            // the designated follower writes it, the other one copies it, and the leader has none
            m.await("both followers have the shadow", () -> {
                long written = 0;
                long copied = 0;
                for (int i = 0; i < 3; i++) {
                    written += Math.max(0, m.metric(i, "shadow_producer_written_total"));
                    copied += Math.max(0, m.metric(i, "shadow_pull_total"));
                }
                return written == 1 && copied == 1;
            });
            for (int i = 0; i < 3; i++) {
                assertTrue("member " + i + " wrote a stub", m.log(i).contains("kind=stub"));
            }
            m.killAll();
            for (int i = 0; i < 3; i++) {
                if (i != leader) {
                    m.start(i);
                }
            }
            m.connectAll();
            m.passStartCheck(entry - 1, money());
            m.start(leader); // it copies the shadow from a member that runs
            for (int i = 0; i < 3; i++) {
                m.awaitReady(i);
                final String restored = m.log(i).lines().filter(l -> l.contains("[SNAPSHOT] restored path=")).findFirst().orElse("");
                System.out.println("[EXIT] member " + i + ": " + restored);
                assertTrue("member " + i + " started from the shadow: " + restored, restored.contains("path=EQUAL"));
                assertTrue(restored, restored.contains(" orders=2 accounts=2 "));
            }
            everyMember("the locks are back", "core_accounts_locked", 2);

            // now the match engine answers
            m.connect(SessionClass.BRIDGE);
            unknownLeg(cancelAsked);
            released(asked);
            everyMember("the order with the exit ended and gave its place back", "core_open_orders", 1);
            unknownLeg(cancelNotAsked);
            m.await("the answers are applied", () -> m.metric("core_consume_position") == entry - 1);
            for (int i = 0; i < 3; i++) {
                final int member = i;
                m.await("member " + i + " says so", () -> withoutLeg(member).size() == 2);
                assertTrue(withoutLeg(i).get(0), withoutLeg(i).get(0).contains("order " + asked + " of user 1: ended"));
                assertTrue(withoutLeg(i).get(1), withoutLeg(i).get(1).contains("order " + notAsked
                        + " of user 2: it stays, missing: a quarantine exit after the quarantine;"));
            }
            everyMember("the other stays", "core_open_orders", 1);

            // the correction under the lock, then the rest is the customer's to the last unit
            assertEquals("REJECT ACCOUNT_LOCKED", m.withdraw(ASKED, USD, ONE));
            final long c = m.nextCorr();
            assertEquals("WITHDRAWN", m.ask(SessionClass.ADMIN, c, () -> m.enc.withdraw(c, ASKED, USD, 10 * ONE, 0x400, c)));
            for (int i = 0; i < 3; i++) {
                final int member = i;
                m.await("member " + i + " names the correction", () -> logged(member, "ADMIN WITHDRAW through the account lock:") == 1);
            }
            assertEquals("ACCEPTED", lock(ASKED, 1, false));
            assertTrue(m.withdraw(ASKED, USD, 990 * ONE + 1).startsWith("REJECT "));
            assertEquals("the whole hold is back", "WITHDRAWN", m.withdraw(ASKED, USD, 990 * ONE));
            assertEquals("REJECT ACCOUNT_LOCKED", m.withdraw(NOT_ASKED, USD, ONE));

            // the other way out for the second one: a new exit
            assertEquals("ACK " + notAsked, exit(NOT_ASKED, notAsked));
            unknownLeg(cancelOf(notAsked));
            released(notAsked);
            everyMember("both ended", "core_open_orders", 0);
        }
    }

    private void everyMember(final String what, final String metric, final long value) {
        for (int i = 0; i < 3; i++) {
            final int member = i;
            m.await(what + " on member " + i, () -> m.metric(member, metric) == value);
        }
    }

    private List<String> withoutLeg(final int member) {
        try {
            return m.log(member).lines().filter(l -> l.contains("ORDER WITHOUT A LEG:")).toList();
        } catch (final java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private long logged(final int member, final String text) {
        try {
            return m.log(member).lines().filter(l -> l.contains(text)).count();
        } catch (final java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private long order(final long user, final long leg) {
        final String ack = m.order(user, true, ONE / 10, ONE);
        assertTrue(ack, ack.startsWith("ACK "));
        final long id = Long.parseLong(ack.substring(4));
        bridge(m.enc.createApplied(id, user, 1, leg, ShadowClusterRig.GENESIS, entry++));
        m.await("the create is applied", () -> m.metric("core_consume_position") == entry - 1);
        return id;
    }

    /** A terminal with a status the core does not know, and the operator's skip of it. */
    private void skippedEnd(final long order, final long user, final long leg) {
        final MeJournalTerminalEncoder e = new MeJournalTerminalEncoder().wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder())
                .egressSeq(entry).orderId(leg).userId(user).marketId(1).meTimestampUs(1L).omsOrderId(order)
                .meEpoch(ShadowClusterRig.GENESIS).journalSeq(entry).rejectReason((short) 0);
        m.enc.buf.putByte(MessageHeaderEncoder.ENCODED_LENGTH + MeJournalTerminalEncoder.statusEncodingOffset(), (byte) 9);
        bridge(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        m.await("the feed stands", () -> m.feed(SessionClass.BRIDGE).contains("halted=TRUE"));
        assertEquals("ACCEPTED", m.admin(76, MessageHeaderEncoder.ENCODED_LENGTH + new FeedLatchClearEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(m.nextCorr())
                .haltReason(FeedHaltReason.SOURCE_SCHEMA).journalSeq(entry++).encodedLength()));
    }

    private String lock(final long user, final long version, final boolean on) {
        final long c = m.nextCorr();
        return m.admin(79, MessageHeaderEncoder.ENCODED_LENGTH + new SetAccountLockEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(c).requestIdHigh(0x500).requestIdLow(c)
                .userId(user).expectedLockVersion(version).blockWithdrawals(on ? BoolFlag.TRUE : BoolFlag.FALSE)
                .blockNewOrders(on ? BoolFlag.TRUE : BoolFlag.FALSE)
                .reason(on ? AccountLockReason.OPERATOR : AccountLockReason.NONE).encodedLength());
    }

    private String quarantine(final long order) {
        return m.admin(74, MessageHeaderEncoder.ENCODED_LENGTH + new QuarantineOrderEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(m.nextCorr()).orderId(order).encodedLength());
    }

    private String exit(final long user, final long order) {
        final long c = m.nextCorr();
        return m.ask(SessionClass.ADMIN, c, () -> MessageHeaderEncoder.ENCODED_LENGTH + new CancelOrderEncoder()
                .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(c).userId(user).orderId(order)
                .requestIdHigh(0x600).requestIdLow(c).origClientOrderIdHigh(0).origClientOrderIdLow(0).encodedLength());
    }

    /** The newest cancel of the order that the forwarder has. */
    private MeDispatchDecoder cancelOf(final long order) {
        final List<MeDispatchDecoder> found = new ArrayList<>();
        m.await("a cancel of order " + order, () -> {
            for (final byte[] b : m.clients.get(SessionClass.FORWARDER).dispatches.values()) {
                final MeDispatchDecoder d = new MeDispatchDecoder().wrap(new UnsafeBuffer(b), 0, MeDispatchDecoder.BLOCK_LENGTH,
                        MeDispatchDecoder.SCHEMA_VERSION);
                if (d.kind() == DispatchKind.CANCEL && d.omsOrderId() == order && !answered.contains(d.commandIdLow() + ":" + order)) {
                    found.add(d);
                }
            }
            return !found.isEmpty();
        });
        assertFalse(found.isEmpty());
        return found.get(found.size() - 1);
    }

    private final java.util.Set<String> answered = new java.util.HashSet<>();

    private void unknownLeg(final MeDispatchDecoder cancel) {
        answered.add(cancel.commandIdLow() + ":" + cancel.omsOrderId());
        final MeCommandOutcomeEncoder e = new MeCommandOutcomeEncoder().wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder())
                .egressSeq(entry).commandIdHigh(cancel.commandIdHigh()).commandIdLow(cancel.commandIdLow()).userId(cancel.userId())
                .omsOrderId(cancel.omsOrderId()).oldOrderId(cancel.oldOrderId()).price(0).quantity(0).budget(0).marketId(1)
                .commandKind((short) 1).orderType((short) 0).orderSide((short) 0).appliedPosition(entry).meTimestampUs(1L).orderId(0)
                .status(-1).reason(0).oldCancelled((short) 0).result(UNKNOWN_LEG).meEpoch(ShadowClusterRig.GENESIS).journalSeq(entry++)
                .timeInForce((short) 0).expectedOldRemaining(0).ledgerSize(1).ledgerCapacity(CoreRestoreRig.ME_CAPACITY)
                .behaviorVersion(2);
        bridge(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
    }

    /** An ended order keeps its place until the match engine confirms that it has forgotten the commands of it. */
    private void released(final long order) {
        final MeDispatchDecoder[] found = new MeDispatchDecoder[1];
        m.await("the release of order " + order, () -> {
            for (final byte[] b : m.clients.get(SessionClass.FORWARDER).dispatches.values()) {
                final MeDispatchDecoder d = new MeDispatchDecoder().wrap(new UnsafeBuffer(b), 0, MeDispatchDecoder.BLOCK_LENGTH,
                        MeDispatchDecoder.SCHEMA_VERSION);
                if (d.kind() == DispatchKind.RELEASE_ID && d.releaseScope() == ReleaseScope.ORDER
                        && d.commandIdHigh() == order) { // not the release of a refused cancel before it
                    found[0] = d;
                }
            }
            return found[0] != null;
        });
        final MeCommandReleaseEncoder e = new MeCommandReleaseEncoder().wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder())
                .egressSeq(entry).journalSeq(entry).meEpoch(ShadowClusterRig.GENESIS).releaseSeq(entry++).ledgerSize(0)
                .ledgerCapacity(CoreRestoreRig.ME_CAPACITY).tombstoneRanges(0);
        e.releasesCount(1).next().commandIdHigh(order).idLowFloor(found[0].commandIdLow()).scope(found[0].releaseScope())
                .result(ReleaseResult.APPLIED).removed(1);
        bridge(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
    }

    private void bridge(final int length) {
        m.clients.get(SessionClass.BRIDGE).offer(m.enc.buf, length);
    }

    private long money() {
        final long[] seq = new long[1];
        m.await("the money sequence", () -> (seq[0] = m.metric("core_journal_seq")) >= 0);
        return seq[0];
    }
}
