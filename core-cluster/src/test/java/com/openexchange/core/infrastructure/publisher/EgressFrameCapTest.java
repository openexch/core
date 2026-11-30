// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.publisher;

import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventBatchEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventsPageEncoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchEncoder;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.protocol.DataHeaderFlyweight;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * The worst-case order frames on the egress: OrderEventBatch (103), OrderEventsPage (115) and OrderSnapshotBatch
 * (106) at their caps, computed from the generated lengths. Each must fit one Aeron fragment at the default 8 192 B
 * MTU together with the cluster egress session header, so no money frame of these templates needs reassembly, and
 * the 103 batch must fit the egress queue's scratch. The next schema growth that breaks either fails here.
 */
public class EgressFrameCapTest {

    /** The transport's default MTU ({@code TRANSPORT_MTU}, {@code TransportConfig.mtuLength()}). */
    private static final int DEFAULT_MTU = 8_192;
    /** What one data frame carries at that MTU: 8 160 B. */
    private static final int FRAGMENT_PAYLOAD = DEFAULT_MTU - DataHeaderFlyweight.HEADER_LENGTH;
    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    private static final int GROUP_HEADER = 4;

    /** The frame of {@code name} at {@code cap} entries, against one fragment and, when {@code scratch > 0}, the scratch. */
    static List<String> violations(final String name, final int cap, final int root, final int entry, final int scratch) {
        final List<String> out = new ArrayList<>();
        final int frame = HEADER + root + GROUP_HEADER + cap * entry;
        final int message = frame + AeronCluster.SESSION_HEADER_LENGTH;
        if (message > FRAGMENT_PAYLOAD) {
            out.add(name + " at cap " + cap + ": " + frame + " + " + AeronCluster.SESSION_HEADER_LENGTH + " > "
                    + FRAGMENT_PAYLOAD + " (more than one fragment at MTU " + DEFAULT_MTU + ")");
        }
        if (scratch > 0 && frame > scratch) {
            out.add(name + " at cap " + cap + ": " + frame + " > the " + scratch + " B scratch");
        }
        return out;
    }

    private static List<String> all(final int batchCap, final int pageCap, final int snapshotCap) {
        final List<String> out = new ArrayList<>();
        out.addAll(violations("OrderEventBatch (103)", batchCap, OrderEventBatchEncoder.BLOCK_LENGTH,
                OrderEventBatchEncoder.EventsEncoder.sbeBlockLength(), SessionEgressQueue.BATCH_SCRATCH_CAPACITY));
        out.addAll(violations("OrderEventsPage (115)", pageCap, OrderEventsPageEncoder.BLOCK_LENGTH,
                OrderEventsPageEncoder.EventsEncoder.sbeBlockLength(), 0));
        out.addAll(violations("OrderSnapshotBatch (106)", snapshotCap, OrderSnapshotBatchEncoder.BLOCK_LENGTH,
                OrderSnapshotBatchEncoder.OrdersEncoder.sbeBlockLength(), 0));
        return out;
    }

    @Test
    public void everyOrderFrameAtItsCapIsOneFragment() {
        final List<String> v = all(SessionEgressQueue.ORDER_EVENT_BATCH_CAP, CoreEventPublisher.ORDER_EVENTS_FRAME_CAP,
                CoreEventPublisher.ORDER_SNAPSHOT_FRAME_CAP);
        assertEquals(String.join("\n", v), List.of(), v);
    }

    @Test
    public void theThreeCapsAreOneNumberAndTheFramesAreAsComputed() {
        assertEquals(42, SessionEgressQueue.ORDER_EVENT_BATCH_CAP);
        assertEquals(42, CoreEventPublisher.ORDER_EVENTS_FRAME_CAP);
        assertEquals(42, CoreEventPublisher.ORDER_SNAPSHOT_FRAME_CAP);
        assertEquals(8_076, HEADER + OrderEventBatchEncoder.BLOCK_LENGTH + GROUP_HEADER
                + 42 * OrderEventBatchEncoder.EventsEncoder.sbeBlockLength());
        assertEquals(8_084, HEADER + OrderEventsPageEncoder.BLOCK_LENGTH + GROUP_HEADER
                + 42 * OrderEventsPageEncoder.EventsEncoder.sbeBlockLength());
        assertEquals(7_076, HEADER + OrderSnapshotBatchEncoder.BLOCK_LENGTH + GROUP_HEADER
                + 42 * OrderSnapshotBatchEncoder.OrdersEncoder.sbeBlockLength());
        assertEquals(8_160, FRAGMENT_PAYLOAD);
    }

    /** Negative control: cap 43 puts the event frames one fragment over, named with the arithmetic. */
    @Test
    public void negativeControlCap43IsMoreThanOneFragment() {
        assertEquals(List.of(
                "OrderEventBatch (103) at cap 43: 8268 + 32 > 8160 (more than one fragment at MTU 8192)",
                "OrderEventBatch (103) at cap 43: 8268 > the 8192 B scratch",
                "OrderEventsPage (115) at cap 43: 8276 + 32 > 8160 (more than one fragment at MTU 8192)"),
                all(43, 43, 43));
    }
}
