// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdmissionStateDecoder;
import com.openexchange.core.infrastructure.generated.DepositRejectDecoder;
import com.openexchange.core.infrastructure.generated.ExchangeHoldAction;
import com.openexchange.core.infrastructure.generated.ExchangeHoldEncoder;
import com.openexchange.core.infrastructure.generated.ExchangeHoldStateDecoder;
import com.openexchange.core.infrastructure.generated.ExchangeSealEncoder;
import com.openexchange.core.infrastructure.generated.ExchangeState;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RejectReason;
import com.openexchange.core.infrastructure.generated.RequestExchangeHoldEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceEgressRig.RecSession;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The hold on the wire and in the probe of the member, through the service: who hears what, field by field. */
public class ExchangeHoldWireTest {

    private static final String ID = "restore-0001", BRANCH = "successor-0001";
    private final ServiceEgressRig rig = new ServiceEgressRig().v3();
    private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[1024]);

    private byte[] frame(final int body) {
        final byte[] out = new byte[MessageHeaderEncoder.ENCODED_LENGTH + body];
        buffer.getBytes(0, out);
        return out;
    }

    private byte[] hold(final ExchangeHoldAction action) {
        return frame(new ExchangeHoldEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder()).correlationId(87_000)
                .action(action).restoreId(ID).encodedLength());
    }

    private byte[] seal(final long money, final boolean journalOff, final boolean commands) {
        final ExchangeSealEncoder e = new ExchangeSealEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder())
                .correlationId(88_000).restoreId(ID).successorBranch(BRANCH).expectedMoneySeq(money);
        e.acceptedMissing().clear().moneyJournalOff(journalOff).commands(commands);
        return frame(e.encodedLength());
    }

    private byte[] query() {
        return frame(new RequestExchangeHoldEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder())
                .correlationId(89_000).encodedLength());
    }

    /** The frames of {@code template} the session got since the last call of {@link #forget}. */
    private static List<UnsafeBuffer> got(final RecSession s, final int template) {
        final List<UnsafeBuffer> out = new ArrayList<>();
        for (final byte[] f : s.delivered) {
            if (new MessageHeaderDecoder().wrap(new UnsafeBuffer(f), 0).templateId() == template) {
                out.add(new UnsafeBuffer(f));
            }
        }
        return out;
    }

    private static ExchangeHoldStateDecoder state(final RecSession s) {
        final List<UnsafeBuffer> all = got(s, ExchangeHoldStateDecoder.TEMPLATE_ID);
        assertEquals("one state", 1, all.size());
        final ExchangeHoldStateDecoder d = new ExchangeHoldStateDecoder().wrapAndApplyHeader(all.get(0), 0, new MessageHeaderDecoder());
        assertEquals("the frame is exactly its length", all.get(0).capacity(), MessageHeaderDecoder.ENCODED_LENGTH + d.encodedLength());
        s.delivered.clear();
        return d;
    }

    private String exchange() {
        return exchange(rig.service);
    }

    private static String exchange(final CoreClusteredService service) {
        final String detail = service.probe().detail();
        final int at = detail.indexOf("exchange=");
        return at < 0 ? detail : detail.substring(at);
    }

    private static AdminAckDecoder ack(final RecSession s) {
        final List<UnsafeBuffer> all = got(s, AdminAckDecoder.TEMPLATE_ID);
        return new AdminAckDecoder().wrapAndApplyHeader(all.get(all.size() - 1), 0, new MessageHeaderDecoder());
    }

    @Test
    public void everybodyHearsTheChangeAndTheMemberShowsIt() {
        final RecSession admin = rig.registered(1, SessionClass.ADMIN);
        final RecSession gateway = rig.registered(2, SessionClass.GATEWAY);
        final RecSession bridge = rig.registered(3, SessionClass.BRIDGE);
        rig.deposit(1);
        rig.create(gateway, 1);
        assertEquals("exchange=open", exchange().split(" ")[0]);
        for (final RecSession s : List.of(admin, gateway, bridge)) {
            s.delivered.clear();
        }

        rig.send(admin, hold(ExchangeHoldAction.HOLD));
        final long heldAt = rig.engine().getLogPosition();
        assertEquals(0, ack(admin).reason());
        final AdmissionStateDecoder gate = new AdmissionStateDecoder().wrapAndApplyHeader(
                got(gateway, AdmissionStateDecoder.TEMPLATE_ID).get(0), 0, new MessageHeaderDecoder());
        assertTrue(gate.gateReasons().exchangeHeld());
        for (final RecSession s : List.of(admin, gateway, bridge)) {
            final ExchangeHoldStateDecoder d = state(s);
            assertEquals(0, d.correlationId());
            assertEquals(ExchangeState.HELD, d.state());
            assertEquals(ID, d.restoreId());
            assertEquals("", d.lastLiftedRestoreId());
            assertEquals("", d.successorBranch());
            assertEquals(heldAt, d.heldLogPosition());
            assertEquals(heldAt, d.asOfLogPosition());
            assertTrue(d.heldAtUs() > 0);
            assertEquals(1, d.pendingCommands());
            assertTrue(d.missing().commands());
            assertEquals(rig.engine().feed().lastAppliedJournalSeq(), d.feedCursor());
        }
        assertTrue(exchange(), exchange().startsWith("exchange=held restore=" + ID + " heldAt=" + heldAt + " moneySeq="
                + rig.engine().getJournalSeq() + " missing=" + rig.engine().holdView().missing()));
        assertEquals(1, rig.series("core_exchange_hold_state"));
        assertEquals(rig.engine().holdView().missing(), rig.series("core_exchange_hold_missing"));

        rig.send(admin, rig.enc.deposit(5, 1, 0, 100, 7, 7));
        final DepositRejectDecoder refused = new DepositRejectDecoder().wrapAndApplyHeader(
                got(admin, DepositRejectDecoder.TEMPLATE_ID).get(0), 0, new MessageHeaderDecoder());
        assertEquals(RejectReason.EXCHANGE_HELD, refused.reason());
        assertEquals(1, rig.series("core_exchange_hold_refused_total"));
        admin.delivered.clear();

        rig.send(admin, query());
        assertEquals(89_000, state(admin).correlationId());
        assertEquals("the answer goes to the one who asked", 0, got(gateway, ExchangeHoldStateDecoder.TEMPLATE_ID).size());

        rig.send(admin, hold(ExchangeHoldAction.LIFT));
        assertEquals(ID, state(gateway).lastLiftedRestoreId());
        assertEquals("exchange=open", exchange().split(" ")[0]);
        assertEquals(0, rig.series("core_exchange_hold_state"));
    }

    @Test
    public void aSealCarriesWhatWasAccepted() {
        final RecSession admin = rig.registered(1, SessionClass.ADMIN);
        final RecSession gateway = rig.registered(2, SessionClass.GATEWAY);
        rig.deposit(1);
        rig.create(gateway, 1);
        rig.send(admin, hold(ExchangeHoldAction.HOLD));
        final long money = rig.engine().getJournalSeq();
        rig.send(admin, seal(money, false, false));
        final AdminAckDecoder notReady = ack(admin);
        assertEquals(55, notReady.reason());
        assertEquals("the answer carries what is missing", rig.engine().holdView().missing(), notReady.configVersion());
        final boolean off = !rig.engine().isMoneyJournalEnabled();
        gateway.delivered.clear();
        rig.send(admin, seal(money, off, true));
        assertEquals(0, ack(admin).reason());
        final ExchangeHoldStateDecoder d = state(gateway);
        assertEquals(ExchangeState.SEALED, d.state());
        assertEquals(BRANCH, d.successorBranch());
        assertEquals(money, d.sealedMoneySeq());
        assertTrue(d.acceptedMissing().commands());
        assertEquals(off, d.acceptedMissing().moneyJournalOff());
        assertTrue(d.sealedLogPosition() > d.heldLogPosition());
        assertTrue(exchange(), exchange().startsWith("exchange=sealed restore=" + ID + " successor=" + BRANCH + " heldAt="
                + d.heldLogPosition() + " sealedAt=" + d.sealedLogPosition() + " moneySeq=" + money + " missing="));
        assertEquals(2, rig.series("core_exchange_hold_state"));
    }

    /** A core that is behind takes no order, so no member may call the exchange open; a hold and a seal keep their word. */
    @Test
    public void aCoreThatIsBehindIsNotShownAsOpen() {
        final RecSession admin = rig.registered(1, SessionClass.ADMIN);
        final RecSession bridge = rig.registered(2, SessionClass.BRIDGE);
        rig.deposit(1);
        rig.send(admin, query());
        assertEquals("exchange=open", exchange().split(" ")[0]);

        rig.ack(bridge, 1_000_000L, 1, 1); // the match engine names an order this core never gave out
        assertEquals(1, rig.series("core_behind_cause"));
        assertTrue(exchange(), (exchange() + " ").startsWith("exchange=core-behind cause=1 "));
        final CoreClusteredService restored = restoredCopy();
        assertTrue("after a restore: " + exchange(restored),
                (exchange(restored) + " ").startsWith("exchange=core-behind cause=1 "));

        rig.send(admin, hold(ExchangeHoldAction.HOLD));
        assertTrue(exchange(), exchange().startsWith("exchange=held restore=" + ID + " heldAt="));
        assertTrue(exchange(), (exchange() + " ").contains(" missing=" + rig.engine().holdView().missing() + " coreBehind=1 "));

        rig.send(admin, hold(ExchangeHoldAction.LIFT));
        assertTrue(exchange(), (exchange() + " ").startsWith("exchange=core-behind cause=1 "));
    }

    private CoreClusteredService restoredCopy() {
        final org.agrona.ExpandableArrayBuffer image = new org.agrona.ExpandableArrayBuffer();
        final int length = CoreClusteredService.encodeSnapshot(rig.engine(), image, new com.openexchange.cluster.SnapshotEnvelope());
        final CoreClusteredService copy = ApplierParityRig.bound(new CoreClusteredService());
        copy.failFast = () -> { throw new AssertionError("fail-fast"); };
        copy.restoreFromImage(image, length);
        return copy;
    }
}
