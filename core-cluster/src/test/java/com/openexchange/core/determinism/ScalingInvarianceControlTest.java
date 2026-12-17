// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.OrderAckDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalSettleDecoder;
import com.openexchange.core.infrastructure.orderjournal.generated.OrderJournalEventDecoder;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.routed.MeDispatchDecoder;
import com.openexchange.core.infrastructure.routed.MeDispatchEncoder;
import com.openexchange.core.infrastructure.routed.MessageHeaderEncoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The negative controls of {@link ScalingInvarianceCorpusTest}: its comparison is by a fixed list of time fields, not
 * by "any eight bytes whose value on microseconds is the millisecond value times 1000". On one corpus scenario
 * (money_journal_times, which fills every record kind): the two runs pass; then one byte copy of the microsecond run is
 * altered and the comparison must fail, naming the field:
 * <ul>
 *   <li>a field that is not a time, scaled by 1000 (the snapshot's nextOrderId, an OrderAck's hold, a journaled
 *       deposit's amount, an order journal record's price): "not a time field";</li>
 *   <li>a time field left at its millisecond value (the snapshot's lastLogTime, an OrderAck's acceptedAtUs, a
 *       journaled settle's clusterTimeUs, an order journal record's meTimestampUs): "is not ms x 1000";</li>
 *   <li>the snapshot's cluster time unit byte left at milliseconds.</li>
 * </ul>
 */
public class ScalingInvarianceControlTest {

    private static final Path SCENARIO = Path.of("src", "test", "resources", "determinism",
            "money_journal_times.scenario");

    private static CoreScenarioRunner ms;
    private static CoreScenarioRunner us;
    private static WireCapture msWire;
    private static WireCapture usWire;

    @BeforeClass
    public static void runBothUnits() throws Exception {
        final List<String> lines = Files.readAllLines(SCENARIO, StandardCharsets.UTF_8);
        ms = CoreScenarioRunner.newRunner(ClusterTime.of(TimeUnit.MILLISECONDS), 1L);
        msWire = ms.captureWire();
        ms.execAll(lines);
        us = CoreScenarioRunner.newRunner(ClusterTime.of(TimeUnit.MICROSECONDS), 1_000L);
        usWire = us.captureWire();
        us.execAll(lines);
    }

    @Test
    public void theUnalteredRunsPass() {
        ScalingInvarianceCorpusTest.assertSameExchange("money_journal_times", ms, us);
        ScalingInvarianceCorpusTest.assertSameWire("money_journal_times", msWire, usWire);
    }

    // ------------------------------------------------------------------------------------------- the snapshot

    @Test
    public void aSnapshotFieldThatIsNotATimeScaledByAThousandFails() {
        final byte[] a = ms.snapshotBytes();
        final byte[] b = us.snapshotBytes();
        final int nextOrderId = SnapshotEnvelope.payloadOffset() + 40;
        final UnsafeBuffer buffer = new UnsafeBuffer(b);
        assertTrue("the control needs a non-zero nextOrderId", buffer.getLong(nextOrderId) > 0);
        buffer.putLong(nextOrderId, buffer.getLong(nextOrderId) * 1_000L);
        final AssertionError e = assertThrows(AssertionError.class,
                () -> TimeFieldsAtScale.assertSnapshot("control", a, b));
        assertTrue(e.getMessage(), e.getMessage().contains("(header.nextOrderId, not a time field)"));
    }

    @Test
    public void aSnapshotTimeFieldLeftInMillisecondsFails() {
        final byte[] a = ms.snapshotBytes();
        final byte[] b = us.snapshotBytes();
        final int lastLogTime = SnapshotEnvelope.payloadOffset() + 32;
        new UnsafeBuffer(b).putLong(lastLogTime, new UnsafeBuffer(a).getLong(lastLogTime));
        final AssertionError e = assertThrows(AssertionError.class,
                () -> TimeFieldsAtScale.assertSnapshot("control", a, b));
        assertTrue(e.getMessage(), e.getMessage().contains("header.lastLogTime (time field)"));
    }

    @Test
    public void aSnapshotOrderTimeFieldLeftInMillisecondsFails() throws Exception {
        // order_amend_window_slow ends with its order live (NEW after the aborted amend)
        final List<String> lines = Files.readAllLines(SCENARIO.resolveSibling("order_amend_window_slow.scenario"),
                StandardCharsets.UTF_8);
        final CoreScenarioRunner m = CoreScenarioRunner.newRunner(ClusterTime.of(TimeUnit.MILLISECONDS), 1L);
        m.execAll(lines);
        final CoreScenarioRunner u = CoreScenarioRunner.newRunner(ClusterTime.of(TimeUnit.MICROSECONDS), 1_000L);
        u.execAll(lines);
        final byte[] a = m.snapshotBytes();
        final byte[] b = u.snapshotBytes();
        TimeFieldsAtScale.assertSnapshot("unaltered", a, b);
        final int orders = sectionBody(a, BalanceSnapshotCodec.SECTION_ORDERS);
        assertEquals("the control needs one live order", 1, new UnsafeBuffer(a).getInt(orders));
        final int at = orders + 4 + 22 * 8; // the first order record's createdAtUs
        new UnsafeBuffer(b).putLong(at, new UnsafeBuffer(a).getLong(at));
        final AssertionError e = assertThrows(AssertionError.class,
                () -> TimeFieldsAtScale.assertSnapshot("control", a, b));
        assertTrue(e.getMessage(), e.getMessage().contains("order[0].createdAtUs (time field)"));
    }

    @Test
    public void aSnapshotUnitByteLeftAtMillisecondsFails() {
        final byte[] a = ms.snapshotBytes();
        final byte[] b = us.snapshotBytes();
        b[SnapshotEnvelope.payloadOffset() + BalanceSnapshotCodec.UNIT_OFFSET] = BalanceSnapshotCodec.UNIT_MILLISECONDS;
        final AssertionError e = assertThrows(AssertionError.class,
                () -> TimeFieldsAtScale.assertSnapshot("control", a, b));
        assertTrue(e.getMessage(), e.getMessage().contains("cluster time unit byte: ms 1, us 1"));
    }

    // ------------------------------------------------------------------------------------------- wire frames

    @Test
    public void anEgressFieldThatIsNotATimeScaledByAThousandFails() {
        assertFrameFails(msWire.egress, usWire.egress, TimeFieldsAtScale.MONEY, OrderAckDecoder.TEMPLATE_ID,
                f -> scale(f, OrderAckDecoder.holdAmountEncodingOffset()), "OrderAck.holdAmount (not a time field)");
    }

    @Test
    public void anEgressTimeFieldLeftInMillisecondsFails() {
        assertFrameFails(msWire.egress, usWire.egress, TimeFieldsAtScale.MONEY, OrderAckDecoder.TEMPLATE_ID,
                f -> unscale(f, OrderAckDecoder.acceptedAtUsEncodingOffset()), "OrderAck.acceptedAtUs (time field)");
    }

    @Test
    public void aMoneyJournalFieldThatIsNotATimeScaledByAThousandFails() {
        assertFrameFails(msWire.moneyJournal, usWire.moneyJournal, TimeFieldsAtScale.MONEY_JOURNAL,
                JournalDepositDecoder.TEMPLATE_ID, f -> scale(f, JournalDepositDecoder.amountEncodingOffset()),
                "JournalDeposit.amount (not a time field)");
    }

    @Test
    public void aMoneyJournalTimeFieldLeftInMillisecondsFails() {
        assertFrameFails(msWire.moneyJournal, usWire.moneyJournal, TimeFieldsAtScale.MONEY_JOURNAL,
                JournalSettleDecoder.TEMPLATE_ID, f -> unscale(f, JournalSettleDecoder.clusterTimeUsEncodingOffset()),
                "JournalSettle.clusterTimeUs (time field)");
    }

    @Test
    public void anOrderJournalFieldThatIsNotATimeScaledByAThousandFails() {
        assertFrameFails(msWire.orderJournal, usWire.orderJournal, TimeFieldsAtScale.ORDER_JOURNAL,
                OrderJournalEventDecoder.TEMPLATE_ID, f -> scale(f, OrderJournalEventDecoder.priceEncodingOffset()),
                "OrderJournalEvent.price (not a time field)");
    }

    @Test
    public void anOrderJournalTimeFieldLeftInMillisecondsFails() {
        assertFrameFails(msWire.orderJournal, usWire.orderJournal, TimeFieldsAtScale.ORDER_JOURNAL,
                OrderJournalEventDecoder.TEMPLATE_ID,
                f -> unscale(f, OrderJournalEventDecoder.updatedAtUsEncodingOffset()),
                "OrderJournalEvent.updatedAtUs (time field)");
    }

    @Test
    public void aRoutedDispatchEpochMustBeIdenticalAtBothScales() {
        final byte[] frame = new byte[MessageHeaderEncoder.ENCODED_LENGTH + MeDispatchEncoder.BLOCK_LENGTH];
        new MeDispatchEncoder().wrapAndApplyHeader(new UnsafeBuffer(frame), 0, new MessageHeaderEncoder())
                .marketId(1).meEpoch(123);
        assertFrameFails(List.of(frame), List.of(frame), TimeFieldsAtScale.MONEY, MeDispatchDecoder.TEMPLATE_ID,
                f -> f.us[MessageHeaderEncoder.ENCODED_LENGTH + MeDispatchDecoder.meEpochEncodingOffset()]++,
                "MeDispatch.meEpoch (not a time field)");
    }

    /** The µs copy of the first frame of {@code templateId} altered by {@code alter} must fail, naming {@code text}. */
    private static void assertFrameFails(final List<byte[]> msFrames, final List<byte[]> usFrames,
                                         final uk.co.real_logic.sbe.ir.Ir ir, final int templateId,
                                         final Consumer<Frame> alter, final String text) {
        int index = -1;
        for (int i = 0; i < msFrames.size(); i++) {
            if (new MessageHeaderDecoder().wrap(new UnsafeBuffer(msFrames.get(i)), 0).templateId() == templateId) {
                index = i;
                break;
            }
        }
        assertTrue("the control needs a frame of template " + templateId, index >= 0);
        final byte[] a = msFrames.get(index);
        final byte[] b = usFrames.get(index).clone();
        TimeFieldsAtScale.assertFrame("unaltered", ir, a, b);
        alter.accept(new Frame(a, b));
        final AssertionError e = assertThrows(AssertionError.class, () -> TimeFieldsAtScale.assertFrame("control", ir, a, b));
        assertTrue(e.getMessage(), e.getMessage().contains(text));
    }

    /** A frame pair; offsets are block offsets (after the message header). */
    private record Frame(byte[] ms, byte[] us) {
    }

    private static void scale(final Frame f, final int blockOffset) {
        final UnsafeBuffer b = new UnsafeBuffer(f.us);
        final int at = MessageHeaderDecoder.ENCODED_LENGTH + blockOffset;
        final long v = b.getLong(at, ByteOrder.LITTLE_ENDIAN);
        assertTrue("the control needs a non-zero value at " + at, v != 0);
        b.putLong(at, v * 1_000L, ByteOrder.LITTLE_ENDIAN);
    }

    private static void unscale(final Frame f, final int blockOffset) {
        final int at = MessageHeaderDecoder.ENCODED_LENGTH + blockOffset;
        final long v = new UnsafeBuffer(f.ms).getLong(at, ByteOrder.LITTLE_ENDIAN);
        assertTrue("the control needs a non-zero time at " + at, v != 0);
        new UnsafeBuffer(f.us).putLong(at, v, ByteOrder.LITTLE_ENDIAN);
    }

    /** The body offset of section {@code id} in a sealed v9 image. */
    private static int sectionBody(final byte[] image, final short id) {
        final UnsafeBuffer p = new UnsafeBuffer(image);
        int pos = SnapshotEnvelope.payloadOffset() + BalanceSnapshotCodec.UNIT_OFFSET + 1;
        final int sections = p.getInt(pos);
        pos += 4;
        for (int s = 0; s < sections; s++) {
            final int length = p.getInt(pos + 2);
            if (p.getShort(pos) == id) {
                return pos + 6;
            }
            pos += 6 + length;
        }
        throw new AssertionError("no section " + id);
    }

    @Test
    public void theControlsRunOnARealDifference() {
        // the two runs differ at all: otherwise every control above would pass vacuously
        assertNotNull(msWire);
        assertEquals(msWire.egress.size(), usWire.egress.size());
        assertTrue("the µs run writes other bytes", !java.util.Arrays.equals(ms.snapshotBytes(), us.snapshotBytes()));
    }
}
