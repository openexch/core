// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectEncoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchEncoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotEndEncoder;
import com.openexchange.core.infrastructure.generated.OrderStatus;
import com.openexchange.core.infrastructure.generated.OrderType;
import com.openexchange.core.infrastructure.generated.Side;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Drives {@link CoreOrderDump.OrderCollector} with hand-built SBE egress and pins the JSON the money check reads:
 * paging until nextOrderId 0, rows and terminators of another correlation id ignored, a reject or a value outside the
 * schema refused, and nothing printable before the last page.
 */
public class CoreOrderDumpTest {

    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);

    private int batch(final long corr, final long... orderIds) {
        final OrderSnapshotBatchEncoder e = new OrderSnapshotBatchEncoder();
        final OrderSnapshotBatchEncoder.OrdersEncoder o =
                e.wrapAndApplyHeader(buf, 0, header).correlationId(corr).ordersCount(orderIds.length);
        for (final long id : orderIds) {
            o.next().orderId(id).userId(900001L).marketId(1).status(OrderStatus.NEW).side(Side.BUY)
                    .orderType(OrderType.LIMIT).timeInForce(TimeInForce.GTC).price(200_000_000L).quantity(50L)
                    .filledQty(0L).remainingQty(50L).stopPrice(0L).displayQty(0L).expiresAtUs(0L).holdAssetId(1)
                    .holdAmount(100L).clientOrderIdHigh(0L).clientOrderIdLow(0L).meOrderId(id + 1000).trailingArm(0L)
                    .hiddenQty(0L).sliceSeq(0).budget(0L).createdAtUs(1L).updatedAtUs(2L).cumQuoteQty(0L);
        }
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private void feed(final CoreOrderDump.OrderCollector c, final int length) {
        c.onMessage(0, 0, buf, 0, length, null);
    }

    private void end(final CoreOrderDump.OrderCollector c, final long corr, final int count, final long next, final long pos) {
        final OrderSnapshotEndEncoder e = new OrderSnapshotEndEncoder();
        e.wrapAndApplyHeader(buf, 0, header).correlationId(corr).entryCount(count).nextOrderId(next).asOfLogPosition(pos);
        feed(c, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
    }

    private static String row(final long id) {
        return "{\"order\":" + id + ",\"user\":900001,\"market\":1,\"status\":\"NEW\",\"side\":\"BUY\",\"type\":\"LIMIT\","
                + "\"tif\":\"GTC\",\"price\":200000000,\"quantity\":50,\"filled\":0,\"remaining\":50,\"stop_price\":0,"
                + "\"display_qty\":0,\"expires_at_us\":0,\"hold_asset\":1,\"hold_amount\":100,\"me_order_id\":" + (id + 1000)
                + ",\"hidden_qty\":0,\"slice_seq\":0,\"budget\":0}";
    }

    @Test
    public void pagesUntilTheCoreSaysDoneAndPrintsEveryRow() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p1 = c.nextPage();
        assertEquals(0L, c.fromOrderId());
        feed(c, batch(p1, 11L, 12L));
        assertTrue(c.pageOpen());
        end(c, p1, 2, 12L, 500L);
        assertFalse("one page of two is not the dump", c.done());
        assertEquals("the next page starts after the cursor the core named", 12L, c.fromOrderId());

        final long p2 = c.nextPage();
        feed(c, batch(p2, 13L));
        end(c, p2, 1, 0L, 640L);
        assertTrue(c.done());
        assertNull(c.refusal());
        assertEquals("{\"pages\":2,\"count\":3,\"asOfLogPosition\":640,\"orders\":[" + row(11) + "," + row(12) + ","
                + row(13) + "]}", c.toJson());
    }

    @Test
    public void rowsAndTerminatorsOfAnotherCorrelationAreIgnored() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p1 = c.nextPage();
        feed(c, batch(p1 + 1, 99L));       // another client's snapshot
        end(c, p1 + 1, 1, 0L, 1L);            // and its terminator
        assertTrue("a foreign terminator closes nothing", c.pageOpen());
        feed(c, batch(p1, 11L));
        end(c, p1, 1, 0L, 7L);
        assertTrue(c.done());
        assertEquals("{\"pages\":1,\"count\":1,\"asOfLogPosition\":7,\"orders\":[" + row(11) + "]}", c.toJson());
    }

    @Test
    public void anEarlierPagesLateRowsAreNotCountedTwice() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p1 = c.nextPage();
        feed(c, batch(p1, 11L));
        end(c, p1, 1, 11L, 5L);
        final long p2 = c.nextPage();
        feed(c, batch(p1, 11L));           // page 1's rows arriving again, late
        feed(c, batch(p2, 12L));
        end(c, p2, 1, 0L, 6L);
        assertEquals("{\"pages\":2,\"count\":2,\"asOfLogPosition\":6,\"orders\":[" + row(11) + "," + row(12) + "]}",
                c.toJson());
    }

    @Test
    public void anEmptyCoreIsOnePageOfNothing() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        end(c, c.nextPage(), 0, 0L, 3L);
        assertEquals("{\"pages\":1,\"count\":0,\"asOfLogPosition\":3,\"orders\":[]}", c.toJson());
    }

    @Test
    public void aRejectOfThePageIsARefusalAndNothingIsPrinted() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p1 = c.nextPage();
        final OrderRejectEncoder r = new OrderRejectEncoder();
        r.wrapAndApplyHeader(buf, 0, header).correlationId(p1 + 1).reason(CoreRejectReason.INVALID);
        feed(c, MessageHeaderEncoder.ENCODED_LENGTH + r.encodedLength());
        assertNull("another request's reject is not ours", c.refusal());
        r.wrapAndApplyHeader(buf, 0, header).correlationId(p1).reason(CoreRejectReason.INVALID);
        feed(c, MessageHeaderEncoder.ENCODED_LENGTH + r.encodedLength());
        assertTrue(c.done());
        assertTrue(c.refusal(), c.refusal().contains("the core refused the order snapshot: reason INVALID"));
        try {
            c.toJson();
            fail("a refused dump has no JSON");
        } catch (final IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("not finished"));
        }
    }

    @Test
    public void aStatusOutsideTheSchemaIsRefused() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p1 = c.nextPage();
        final int length = batch(p1, 11L);
        // the first row's status byte: header, root block, group header, then orderId 8, userId 8, marketId 4
        final int status = MessageHeaderEncoder.ENCODED_LENGTH + OrderSnapshotBatchEncoder.BLOCK_LENGTH
                + OrderSnapshotBatchEncoder.OrdersEncoder.sbeHeaderSize() + 20;
        assertEquals("the offset names the row's orderId 20 bytes before", 11L, buf.getLong(status - 20, java.nio.ByteOrder.LITTLE_ENDIAN));
        buf.putByte(status, (byte) 200);
        feed(c, length);
        assertTrue(c.done());
        assertFalse(c.pageOpen());
        assertTrue(c.refusal(), c.refusal().startsWith("order 11 carries an enum value outside the schema"));
    }

    @Test
    public void aCursorThatDoesNotAdvanceIsRefused() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p1 = c.nextPage();
        feed(c, batch(p1, 11L, 12L));
        end(c, p1, 2, 12L, 1L);
        final long p2 = c.nextPage();
        end(c, p2, 0, 12L, 1L);            // an empty page whose cursor stays at 12
        assertTrue(c.done());
        assertTrue(c.refusal(), c.refusal().contains("paging cursor did not advance"));
    }

    // The core's egress can drop a queued batch and still deliver the page's End: a page is printed only when its
    // rows are exactly the End's count, strictly ascending after the cursor, and end at the cursor the End names.

    private static void assertRefusedWith(final CoreOrderDump.OrderCollector c, final String what) {
        assertTrue(c.done());
        assertFalse(c.pageOpen());
        assertTrue(String.valueOf(c.refusal()), c.refusal() != null && c.refusal().contains(what));
        try {
            c.toJson();
            fail("a refused dump has no JSON");
        } catch (final IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("not finished"));
        }
    }

    @Test
    public void aPageShortOfItsCountIsRefused() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p = c.nextPage();
        feed(c, batch(p, 11L));            // the core sent two rows; one batch was dropped
        end(c, p, 2, 0L, 1L);
        assertRefusedWith(c, "the core counted 2 orders on the page after 0, 1 arrived");
    }

    @Test
    public void aBatchDeliveredTwiceIsRefused() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p = c.nextPage();
        final int length = batch(p, 11L, 12L);
        feed(c, length);
        feed(c, length);
        assertRefusedWith(c, "order 11 follows order 12");
    }

    @Test
    public void rowsAtOrBelowTheCursorAreRefused() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p1 = c.nextPage();
        feed(c, batch(p1, 11L, 12L));
        end(c, p1, 2, 12L, 1L);
        final long p2 = c.nextPage();
        feed(c, batch(p2, 5L, 13L));
        assertRefusedWith(c, "order 5 follows order 12 on the page after 12");
    }

    @Test
    public void rowsOutOfOrderAreRefused() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p = c.nextPage();
        feed(c, batch(p, 13L, 11L));
        assertRefusedWith(c, "order 11 follows order 13");
    }

    @Test
    public void aCursorOtherThanThePagesLastRowIsRefused() {
        final CoreOrderDump.OrderCollector c = new CoreOrderDump.OrderCollector();
        final long p = c.nextPage();
        feed(c, batch(p, 11L, 12L));
        end(c, p, 2, 20L, 1L);             // the core says the page ended at 20: rows 13..20 were dropped
        assertRefusedWith(c, "the page after 0 ends at order 12, the core's cursor names 20");
    }

    @Test
    public void orderDumpTakesNoArguments() {
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"order-dump", "--all"}));
    }
}
