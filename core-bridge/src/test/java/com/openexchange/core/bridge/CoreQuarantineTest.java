// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.AdminAckEncoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CancelOrderDecoder;
import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderAckEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectEncoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchEncoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotEndEncoder;
import com.openexchange.core.infrastructure.generated.OrderStatus;
import com.openexchange.core.infrastructure.generated.QuarantineOrderDecoder;
import com.openexchange.core.infrastructure.generated.RequestOrderSnapshotDecoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The quarantine commands: their arguments, the frames they send, and what they make of the core's answers. */
public class CoreQuarantineTest {

    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private final MessageHeaderDecoder headerDec = new MessageHeaderDecoder();
    private final UnsafeBuffer out = new UnsafeBuffer(new byte[256]);
    private final UnsafeBuffer in = new UnsafeBuffer(new byte[4096]);

    private static CoreQuarantine.Request exit() {
        return CoreQuarantine.parseExit(new String[] {"7", "42", "5:6"});
    }

    private long sentCorrelation(final CoreQuarantine.Conversation talk) {
        talk.encodeCommand(out);
        return out.getLong(MessageHeaderEncoder.ENCODED_LENGTH, java.nio.ByteOrder.LITTLE_ENDIAN);
    }

    private long lookupCorrelation(final CoreQuarantine.Conversation talk) {
        talk.encodeLookup(out);
        return out.getLong(MessageHeaderEncoder.ENCODED_LENGTH, java.nio.ByteOrder.LITTLE_ENDIAN);
    }

    private void deliver(final CoreQuarantine.Conversation talk, final int length) {
        talk.onMessage(1L, 0L, in, 0, MessageHeaderEncoder.ENCODED_LENGTH + length, null);
    }

    private void page(final CoreQuarantine.Conversation talk, final long corr, final int counted, final long... orders) {
        if (orders.length > 0) {
            final OrderSnapshotBatchEncoder b = new OrderSnapshotBatchEncoder();
            final OrderSnapshotBatchEncoder.OrdersEncoder o = b.wrapAndApplyHeader(in, 0, header).correlationId(corr).ordersCount(orders.length);
            for (final long id : orders) {
                o.next().orderId(id).userId(7);
            }
            deliver(talk, b.encodedLength());
        }
        final OrderSnapshotEndEncoder e = new OrderSnapshotEndEncoder();
        e.wrapAndApplyHeader(in, 0, header).correlationId(corr).entryCount(counted).nextOrderId(0).asOfLogPosition(1);
        deliver(talk, e.encodedLength());
    }

    @Test
    public void onlyWholePositiveNumbersAreTaken() {
        assertEquals(new CoreQuarantine.Request(false, 0, 42, 0, 0), CoreQuarantine.parseOrder(new String[] {"42"}));
        for (final String[] bad : new String[][] {{}, {"0"}, {"-1"}, {"x"}, {"1", "2"}, {"99999999999999999999"}, {"9999999999999999999"}}) {
            assertNull(String.join(" ", bad), CoreQuarantine.parseOrder(bad));
        }
        assertEquals(new CoreQuarantine.Request(true, 7, 42, 5, 6), exit());
        for (final String[] bad : new String[][] {{}, {"7"}, {"7", "0"}, {"0", "42"}, {"7", "42", "5"}, {"7", "42", "5:0"},
                {"7", "42", "5:6:7"}, {"7", "42", "5:6", "x"}}) {
            assertNull(String.join(" ", bad), CoreQuarantine.parseExit(bad));
        }
        final CoreQuarantine.Request a = CoreQuarantine.parseExit(new String[] {"7", "42"});
        final CoreQuarantine.Request b = CoreQuarantine.parseExit(new String[] {"7", "42"});
        assertTrue(a.requestIdHigh() > 0 && a.requestIdLow() > 0);
        assertNotEquals("each exit without a request id is a new one", a.requestIdLow(), b.requestIdLow());
        assertTrue("the request id is printed for a repeat", a.describe().contains(a.requestIdHigh() + ":" + a.requestIdLow()));
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"quarantine-exit", "7"}));
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"quarantine-order"}));
    }

    @Test
    public void theExitIsACancelOrderWithTheOwnerAndTheRequestId() {
        new CoreQuarantine.Conversation(exit()).encodeCommand(out);
        final CancelOrderDecoder c = new CancelOrderDecoder().wrapAndApplyHeader(out, 0, headerDec);
        assertEquals(7, c.userId());
        assertEquals(42, c.orderId());
        assertEquals(5, c.requestIdHigh());
        assertEquals(6, c.requestIdLow());
        assertEquals(0, c.origClientOrderIdHigh() | c.origClientOrderIdLow());
        new CoreQuarantine.Conversation(CoreQuarantine.parseOrder(new String[] {"42"})).encodeCommand(out);
        assertEquals(42, new QuarantineOrderDecoder().wrapAndApplyHeader(out, 0, headerDec).orderId());
    }

    @Test
    public void anAcceptedExitWaitsUntilTheOrderIsGone() {
        final CoreQuarantine.Conversation talk = new CoreQuarantine.Conversation(exit());
        final long corr = sentCorrelation(talk);
        final OrderAckEncoder a = new OrderAckEncoder();
        a.wrapAndApplyHeader(in, 0, header).correlationId(corr + 1).orderId(42).status(OrderStatus.PENDING_CANCEL).duplicate(BoolFlag.FALSE);
        deliver(talk, a.encodedLength());
        assertNull("another client's answer", talk.answer());
        a.wrapAndApplyHeader(in, 0, header).correlationId(corr).requestIdHigh(5).requestIdLow(6).orderId(42).userId(7).marketId(1)
                .status(OrderStatus.PENDING_CANCEL).duplicate(BoolFlag.FALSE).holdAssetId(0).holdAmount(200).acceptedAtUs(9).eventSeq(3)
                .filledQty(1).remainingQty(2).cumQuoteQty(0);
        deliver(talk, a.encodedLength());
        assertTrue(talk.accepted());
        assertTrue(talk.answer(), talk.answer().contains("duplicate=false") && talk.answer().contains("holdAmount=200"));

        final long first = lookupCorrelation(talk);
        final RequestOrderSnapshotDecoder q = new RequestOrderSnapshotDecoder().wrapAndApplyHeader(out, 0, headerDec);
        assertEquals(7, q.userId());
        assertEquals("the page starts at the order", 41, q.fromOrderId());
        page(talk, first, 2, 42, 43);
        assertFalse("the order is on the page", talk.left());
        final long second = lookupCorrelation(talk);
        page(talk, first, 0);
        assertFalse("a page of an earlier look-up", talk.left());
        page(talk, second, 1);
        assertFalse("the core counted a row that never arrived", talk.left());
        page(talk, lookupCorrelation(talk), 1, 43);
        assertTrue(talk.left());
    }

    @Test
    public void aRefusalIsPrintedByName() {
        final CoreQuarantine.Conversation talk = new CoreQuarantine.Conversation(exit());
        final long corr = sentCorrelation(talk);
        final OrderRejectEncoder e = new OrderRejectEncoder();
        e.wrapAndApplyHeader(in, 0, header).correlationId(corr).orderId(42).refTemplateId(51).reason(CoreRejectReason.NOT_OPEN).detail(42);
        deliver(talk, e.encodedLength());
        assertFalse(talk.accepted());
        assertTrue(talk.answer(), talk.answer().contains("reason=NOT_OPEN"));
    }

    @Test
    public void aQuarantineIsDoneWhenAcceptedOrAlreadyThere() {
        for (final AdminResult result : new AdminResult[] {AdminResult.ACCEPTED, AdminResult.DUPLICATE, AdminResult.REJECTED}) {
            final CoreQuarantine.Conversation talk = new CoreQuarantine.Conversation(CoreQuarantine.parseOrder(new String[] {"42"}));
            final long corr = sentCorrelation(talk);
            final AdminAckEncoder e = new AdminAckEncoder();
            e.wrapAndApplyHeader(in, 0, header).correlationId(corr).refTemplateId(74).result(result)
                    .reason(result == AdminResult.REJECTED ? CoreRejectReason.UNKNOWN_ORDER.value() : 0).configVersion(0);
            deliver(talk, e.encodedLength());
            assertEquals(result != AdminResult.REJECTED, talk.accepted());
            assertTrue(talk.answer(), talk.answer().contains("result=" + result));
        }
    }
}
