// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

/**
 * Whether the members have the memory for the bounds of a limits record. A pure function of numbers: who writes the record
 * (an operator's tool) checks it first, because the engine cannot. A member whose heap is full ends, and it meets the same
 * log again after its restart; so do the others.
 *
 * <p>The figures are bytes and are larger than what an engine of these sizes was measured to use. They count the state
 * twice and its image once: a follower checks a shadow snapshot by restoring a second engine next to its own. A user has a
 * place for every currency of the catalog and one for every market, whatever it holds. The replica has the same state and
 * makes the same check, so {@code heapBytes} is the smaller of the member's and the replica's heap.</p>
 *
 * <p>An open order is a place of maxOpenOrders: a live order, or an ended one whose release the matching engine has not
 * confirmed. The second takes less, so all places are counted as live orders.</p>
 *
 * <p>What is not a term of its own:</p>
 * <ul>
 *   <li>The buffers of a full snapshot, written or loaded: an array that grows, at most twice its last size for a moment. It
 *       stands next to one state, not two, and one state and those buffers are less than two states and an image. Not counted
 *       is a full snapshot at the same moment as the check of a shadow. A member with shadows writes a full one only after a
 *       restart from a full image, before its first leadership term.</li>
 *   <li>The copy of the replay ring while a record changes its size: in {@link #HEAP_RING_EVENT}.</li>
 *   <li>The egress queues: not heap. All sessions together hold at most 256 MiB (core.egress.total.capacity.bytes), one
 *       of them at most 64 MiB, whatever the number of sessions; the machine needs that much besides the heap. The shadow
 *       producer buffer is direct memory, which the JVM bounds by itself (MaxDirectMemorySize, as large as the heap when it is
 *       not set).</li>
 * </ul>
 */
public final class CoreCapacity {

    /** Per user: a fixed part, and a part for each currency and each market of the catalog. */
    public static final long HEAP_USER = 2_700;
    public static final long HEAP_USER_CURRENCY = 56;
    public static final long HEAP_USER_MARKET = 56;
    /** Per open order, with its hold, its indexes, its deadline, its trigger, an amend on its way and a release. */
    public static final long HEAP_OPEN_ORDER = 2_700;
    public static final long HEAP_REMEMBERED_REQUEST = 310;
    /** Per event of the replay ring above the default one, which is in {@link #HEAP_REST}: two states, the image, a resize. */
    public static final long HEAP_RING_EVENT = 4 * 192;
    /** Everything that does not grow with the bounds. An allowance, not a measurement. */
    public static final long HEAP_REST = 200L << 20;
    /** The part of the heap the state may take; the rest is room for the collector. */
    public static final int HEAP_PERCENT = 85;

    /** The image: exact sizes of the snapshot sections, and an allowance for the sections that do not grow with the bounds. */
    public static final long IMAGE_USER = 56;
    public static final long IMAGE_USER_CURRENCY = 16;
    public static final long IMAGE_USER_MARKET = 8;
    /** The record 333, its hold 20, and one release of it that waits for the matching engine 60. */
    public static final long IMAGE_OPEN_ORDER = 413;
    public static final long IMAGE_REMEMBERED_REQUEST = 58;
    public static final long IMAGE_RING_EVENT = 192;
    public static final long IMAGE_REST = 1L << 20;

    private CoreCapacity() {
    }

    /**
     * The answer, in bytes.
     *
     * @param heapNeeded    what the bounds may take of the heap
     * @param heapAllowed   {@link #HEAP_PERCENT} of the heap
     * @param imageNeeded   the largest snapshot image the bounds allow
     * @param imageAllowed  the shadow producer buffer, or the largest array when that is smaller
     */
    public record Result(long heapNeeded, long heapAllowed, long imageNeeded, long imageAllowed) {

        public boolean heapFits() {
            return heapNeeded <= heapAllowed;
        }

        /** False: a shadow snapshot of a full engine is skipped, or no snapshot of it can be written at all. */
        public boolean imageFits() {
            return imageNeeded <= imageAllowed;
        }

        public boolean fits() {
            return heapFits() && imageFits();
        }
    }

    /**
     * The check for one set of bounds.
     *
     * @param users                  maxUsers
     * @param openOrders             maxOpenOrders
     * @param rememberedRequests     maxRememberedRequests; the reserve on top is added here
     * @param orderEventRingCapacity the replay ring of the record
     * @param currencies             currencies of the catalog
     * @param markets                markets of the catalog
     * @param heapBytes              the smaller heap of member and replica
     * @param shadowBufferBytes      SHADOW_PRODUCER_BUFFER_MB in bytes
     */
    public static Result check(final int users, final int openOrders, final int rememberedRequests,
                               final int orderEventRingCapacity, final int currencies, final int markets, final long heapBytes,
                               final long shadowBufferBytes) {
        if (users < 0 || openOrders < 0 || rememberedRequests < 0 || orderEventRingCapacity < 0 || currencies < 0 || markets < 0
                || currencies > 1_000_000 || markets > 1_000_000 || heapBytes < 0 || heapBytes > 1L << 50 || shadowBufferBytes < 0) {
            throw new IllegalArgumentException("a size is negative or out of range");
        }
        final long requests = (long) rememberedRequests + rememberedRequests / CoreLimits.RESERVE_PART;
        final long heap = users * (HEAP_USER + HEAP_USER_CURRENCY * currencies + HEAP_USER_MARKET * markets)
                + openOrders * HEAP_OPEN_ORDER + requests * HEAP_REMEMBERED_REQUEST
                + Math.max(0, orderEventRingCapacity - CoreLimits.DEFAULT_ORDER_EVENT_RING_CAPACITY) * HEAP_RING_EVENT + HEAP_REST;
        final long image = users * (IMAGE_USER + IMAGE_USER_CURRENCY * currencies + IMAGE_USER_MARKET * markets)
                + openOrders * IMAGE_OPEN_ORDER + requests * IMAGE_REMEMBERED_REQUEST
                + orderEventRingCapacity * IMAGE_RING_EVENT + IMAGE_REST;
        return new Result(heap, heapBytes / 100 * HEAP_PERCENT, image, Math.min(shadowBufferBytes, Integer.MAX_VALUE - 8L));
    }
}
