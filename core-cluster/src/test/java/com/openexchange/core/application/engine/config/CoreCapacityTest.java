// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.core.application.engine.config.CoreCapacity.Result;
import com.openexchange.core.application.engine.order.RequestTable;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.UserRisk;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The check of a limits record against the memory of a member. A tool with the same check can pin the same rows. */
public class CoreCapacityTest {

    private static final long MB = 1L << 20;

    /** users, openOrders, rememberedRequests, ring, currencies, markets, heap MB, shadow buffer MB, then the four answers and whether each fits. */
    private static final long[][] ROWS = {
        {20_000, 20_000, 100_000, 65_536, 6, 5, 640, 64,
            368_785_200, 570_425_310, 32_981_488, 67_108_864, 1, 1},
        {35_000, 35_000, 200_000, 65_536, 6, 5, 768, 64,
            497_775_200, 684_510_355, 49_306_488, 67_108_864, 1, 1},
        {1_000, 150_000, 200_000, 65_536, 6, 5, 896, 64,
            695_531_200, 798_595_400, 90_273_488, 67_108_864, 1, 0},
        {1_000, 150_000, 200_000, 65_536, 6, 5, 896, 128,
            695_531_200, 798_595_400, 90_273_488, 134_217_728, 1, 1},
        {100_000, 1, 200_000, 65_536, 6, 5, 1_024, 64,
            618_817_900, 912_680_530, 47_331_901, 67_108_864, 1, 1},
        {122_385, 122_385, 200_000, 65_536, 64, 64, 2_048, 512,
            1_825_349_880, 1_825_361_060, 273_513_413, 536_870_912, 1, 1},
        {122_386, 122_386, 200_000, 65_536, 64, 64, 2_048, 512,
            1_825_362_448, 1_825_361_060, 273_515_418, 536_870_912, 0, 1},
        {1_000, 1_000, 1_000, 1_000_000, 6, 5, 1_152, 512,
            933_787_052, 1_026_765_575, 193_726_076, 536_870_912, 1, 1},
    };

    @Test
    public void theRowsTheConsolePins() {
        for (final long[] v : ROWS) {
            final Result r = CoreCapacity.check((int) v[0], (int) v[1], (int) v[2], (int) v[3], (int) v[4], (int) v[5], v[6] * MB, v[7] * MB);
            assertEquals(java.util.Arrays.toString(v), new Result(v[8], v[9], v[10], v[11]), r);
            assertEquals(java.util.Arrays.toString(v), v[12] == 1, r.heapFits());
            assertEquals(java.util.Arrays.toString(v), v[13] == 1, r.imageFits());
            assertEquals(r.heapFits() && r.imageFits(), r.fits());
        }
    }

    /** The parts of the image are the sizes the codec writes. */
    @Test
    public void theImagePartsAreTheSizesOfTheSnapshot() {
        for (final int markets : new int[] {5, 64}) {
            for (final int currencies : new int[] {6, 64}) {
                assertEquals(8 + 4 + 16L * currencies + 4 + UserRisk.snapshotBytes(markets + 1),
                        CoreCapacity.IMAGE_USER + CoreCapacity.IMAGE_USER_CURRENCY * currencies + CoreCapacity.IMAGE_USER_MARKET * markets);
            }
        }
        assertEquals(CoreOrder.SNAPSHOT_BYTES + 8 + 4 + 8 + BalanceSnapshotCodec.ME_LINK_ENTRY_BYTES, CoreCapacity.IMAGE_OPEN_ORDER);
        assertEquals(RequestTable.ENTRY_BYTES, CoreCapacity.IMAGE_REMEMBERED_REQUEST);
    }

    @Test
    public void eachSizeCountsAndTheLargestValuesDoNotOverflow() {
        final int[] base = {1_000, 1_000, 1_000, 65_536, 6, 5};
        final Result from = check(base, 1L << 40, 1L << 40);
        for (int i = 0; i < base.length; i++) {
            final int[] more = base.clone();
            more[i] *= 2;
            assertTrue("heap " + i, check(more, 1L << 40, 1L << 40).heapNeeded() > from.heapNeeded());
            assertTrue("image " + i, check(more, 1L << 40, 1L << 40).imageNeeded() > from.imageNeeded());
        }
        final Result most = check(new int[] {CoreLimits.MAX_USERS, CoreLimits.MAX_OPEN_ORDERS, CoreLimits.MAX_REMEMBERED_REQUESTS,
            CoreLimits.MAX_ORDER_EVENT_RING_CAPACITY, 1_000, 1_000}, 1L << 40, 1L << 40);
        assertTrue(most.heapNeeded() > 1L << 40);
        assertFalse(most.fits());
        assertEquals("one array, however large the buffer", Integer.MAX_VALUE - 8L, most.imageAllowed());
    }

    private static Result check(final int[] v, final long heap, final long buffer) {
        return CoreCapacity.check(v[0], v[1], v[2], v[3], v[4], v[5], heap, buffer);
    }
}
