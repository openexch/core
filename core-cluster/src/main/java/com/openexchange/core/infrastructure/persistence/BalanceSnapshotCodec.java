// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.feed.FeedState;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.Account;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.MarketRisk;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.OrderEventRing;
import com.openexchange.core.application.engine.order.RequestTable;
import com.openexchange.core.application.engine.order.UserRisk;
import com.openexchange.core.application.engine.session.SessionAuthority;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.cluster.SnapshotLayouts;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

/**
 * Pure serialize / deserialize of the core's replicated state to and from a byte buffer, with NO Aeron
 * dependency. An infrastructure adapter: it reads the {@link Account} aggregates through their public
 * accessors and writes bytes; the domain never knows about serialization.
 *
 * <p><b>LAYOUTS.</b> The payload starts with a layout tag. {@link #LAYOUTS} is the set this build carries: it reads
 * the current layout and the one before it, and refuses every other tag by name. The layout it WRITES is the one the
 * engine's recorded behaviour version maps to, never a property of the jar, so members running different builds at
 * one log position write identical bytes; a build that knows a newer layout keeps writing the older one until the
 * behaviour switch that adopts the newer one is recorded. An image whose tag is not the one its own recorded
 * behaviour writes is refused.</p>
 *
 * <p><b>PAYLOAD v9 (the v8 layout with 20-byte hold records in section 1: the OMS-owned release flag byte is gone;
 * v8 was the v7 layout with 320-byte order records in section 2, the pending clientOrderId of a replace window
 * appended, and 192-byte money-schema v11 OrderEvent records in section 14; v7 was the v6 layout with the wire ceiling
 * in section 8; v6 was the v5 layout plus section 13, the limits record, and section 14, the order-event replay ring;
 * v9 is written by behaviour 4 and before genesis. Behaviour 5 writes v10, with the same header and the same
 * sections except that CORE_CONFIG moves from 8 to 0. It is read first, before allocating the account and position
 * arrays. Its asset count fixes the account width and market count + 1 fixes the risk and gate widths.</b></p>
 * <pre>
 *   [layoutTag          : long]   // LAYOUT_V9_TAG (-9)
 *   [lastAppliedTradeId : long]
 *   [consumePosition    : long]
 *   [journalSeq         : long]
 *   [lastLogTime        : long]   // monotone log time
 *   [nextOrderId        : long]   // 0 until the first order
 *   [eventSeq           : long]   // 0 until the first order
 *   [dispatchSeq        : long]   // 0 until the first order
 *   [flags              : byte]   // bit0 journalEnabled; any other bit set is refused
 *   [clusterTimeUnit    : byte]   // 1 MILLISECONDS, 2 MICROSECONDS: the unit of every time field; must equal the
 *                                 // restoring engine's bound unit, anything else is refused by name
 *   [sectionCount       : int]
 *   repeat sectionCount, ids strictly ascending:
 *     [sectionId : short][sectionLength : int][payload : sectionLength bytes]
 * </pre>
 * Section 1 ACCOUNTS: {@code [numAccounts:int]} then per account {@code userId:long, numAssets:int,
 * (available:long, locked:long) x numAssets, numHolds:int, (orderId:long, assetId:int, remaining:long) x numHolds}. A reader refuses an id it does not know. Sections 8 and 10 to 12 are written
 * once a CoreConfig is recorded and are mandatory then (an image taken before the genesis CoreConfig has none of them);
 * sections 13 and 14 are mandatory on every image.
 *
 * <p>The engine scalars are written first, so the consume position and the journal sequence are restored
 * <em>atomically</em> with the balances they produced: recovery has no skew between "which trades are
 * reflected" and "the balances that reflect them".</p>
 *
 * <p><b>No legacy read paths.</b> v1 (untagged), v2 (-2) and v3 (-3) images are refused, not decoded
 * (clean genesis, K10): every silent "it looked like an old layout" restore is a way to serve a ledger
 * nobody verified. The payload travels inside the kit {@code SnapshotEnvelope} (magic, length, CRC32C);
 * this codec neither writes nor checks the envelope, the service does.</p>
 *
 * <p><b>CANONICAL ORDER (load-bearing).</b> Accounts are written in ascending {@code userId} and each
 * account's holds in ascending {@code orderId}, so the bytes are a function of the engine's STATE and not
 * of the history that produced it. Comparing snapshots is how a bundle replay is verified, and a false
 * divergence alarm on the money path is worse than no check at all.</p>
 *
 * <p>All scalars use the buffer's native byte order (Agrona default).</p>
 */
public final class BalanceSnapshotCodec {

    /** The v4 tag; refused (the v5 cutover is a clean genesis). */
    public static final long LAYOUT_V4_TAG = -4L;
    /** The layout tag after section 12 FEED_HALTS joined the v3 image; refused (the v6 cutover is a clean genesis). */
    public static final long LAYOUT_V5_TAG = -5L;
    /** The layout tag after sections 13 LIMITS and 14 ORDER_EVENT_RING joined: both mandatory, every behaviour. */
    public static final long LAYOUT_V6_TAG = -6L;
    /**
     * The layout tag after the wire ceiling joined section 8 (money-schema v10); refuses v6 (the v7 cutover is a clean
     * genesis).
     */
    public static final long LAYOUT_V7_TAG = -7L;
    /**
     * The layout tag after the order record (section 2) grew to 320 bytes and the replay-ring record (section 14) to
     * the 192-byte money-schema v11 OrderEvent; refuses v7 (the v8 cutover is a clean genesis).
     */
    public static final long LAYOUT_V8_TAG = -8L;
    /**
     * The layout tag after the hold record (section 1) lost its OMS-owned release flag byte (20 bytes per hold); refuses
     * v8 (the v9 cutover is a clean genesis).
     */
    public static final long LAYOUT_V9_TAG = -9L;
    public static final long LAYOUT_V10_TAG = -10L;
    public static final short SECTION_CATALOG = 0;

    public static final short SECTION_ACCOUNTS = 1;
    public static final short SECTION_ORDERS = 2;
    public static final short SECTION_USER_RISK = 3;
    public static final short SECTION_MARKET_STATE = 4;
    public static final short SECTION_GATES = 5;
    public static final short SECTION_REQUEST_IDS = 6;
    public static final short SECTION_READER_REGISTRY = 7;
    public static final short SECTION_CORE_CONFIG = 8;
    /** Live session authorities (K6): replicated-derived, so a restored member agrees with its peers. */
    public static final short SECTION_SESSIONS = 9;
    /**
     * The feed state ({@code FeedState}), exactly {@link FeedState#SNAPSHOT_BYTES} bytes. Written
     * iff a CoreConfig is recorded, and mandatory then; an image without one that carries it is refused.
     * Presence is tracked by the codec, because an absent section and a present all-zero one restore the same state.
     */
    public static final short SECTION_FEED_STATE = 10;
    /**
     * The ME link (head 16 B: meLedgerSize, backlogCount, capacityHigh, reserved; then 56 B per release
     * backlog entry, ascending orderId). Written iff a CoreConfig is recorded and mandatory then, refused without one;
     * presence tracked as for section 10. meLedgerCapacity and meBehaviorVersion stay in section 10.
     */
    public static final short SECTION_ME_LINK = 11;
    /**
     * The lane-halt table, the overflow record and the holder set, in their own section with their
     * own version byte ({@code FeedState#writeHaltSection}); an unknown version is refused naming section and version.
     * Written iff a CoreConfig is recorded and mandatory then, refused without one.
     */
    public static final short SECTION_FEED_HALTS = 12;
    /**
     * The limits record ({@code CoreLimits}): version, requestTtlMs, requestPerUserCap, orderEventRingCapacity;
     * exactly {@link #LIMITS_BYTES} bytes. Mandatory, every behaviour.
     */
    public static final short SECTION_LIMITS = 13;
    /**
     * The order-event replay ring: head {@code capacity:int, firstSeq:long, count:int}, then {@code count} packed
     * OrderEvent bodies in ascending eventSeq. Mandatory, every behaviour. The capacity equals section 13's, the
     * records end at the image's eventSeq, and every record carries its own eventSeq; anything else is refused.
     */
    public static final short SECTION_ORDER_EVENT_RING = 14;
    public static final int LIMITS_BYTES = 8 + 8 + 4 + 4;
    public static final int ORDER_EVENT_RING_HEAD_BYTES = 4 + 8 + 4;
    /** Section 11 head and entry sizes. */
    public static final int ME_LINK_HEAD_BYTES = 16;
    public static final int ME_LINK_ENTRY_BYTES = 56;
    /** Section 1 hold record: orderId, assetId, remaining. */
    public static final int HOLD_BYTES = 8 + 4 + 8;

    /** The header's cluster time unit byte: the unit every time field of the image is in. */
    public static final byte UNIT_MILLISECONDS = 1;
    public static final byte UNIT_MICROSECONDS = 2;
    /** The offset of the unit byte in a v9 payload: the tag, seven scalars, the flags byte. */
    public static final int UNIT_OFFSET = 8 + 7 * 8 + 1;

    private static final int FLAG_JOURNAL_ENABLED = 1;
    private static final int KNOWN_FLAGS = FLAG_JOURNAL_ENABLED;
    private static final int SECTION_HEADER = 2 + 4;

    /** One payload layout: its writer and its reader. The tag is the first long of the payload. */
    public interface Layout {
        /** Write the engine's state at {@code offset}; returns the payload length. */
        int write(CoreEngine engine, MutableDirectBuffer dst, int offset);

        /** Decode a payload of this layout into a fresh {@code engine}. */
        Decoded read(DirectBuffer src, int offset, int length, CoreEngine engine);

        /** The image's eventSeq, without decoding the image. */
        long peekEventSeq(DirectBuffer src, int payloadOffset, int payloadLength);
    }

    private record BalanceLayout(long tag) implements Layout {
        @Override
        public int write(final CoreEngine engine, final MutableDirectBuffer dst, final int offset) {
            return writePayload(engine, dst, offset, tag);
        }

        @Override
        public Decoded read(final DirectBuffer src, final int offset, final int length, final CoreEngine engine) {
            return readPayload(src, offset, length, engine, tag);
        }

        @Override
        public long peekEventSeq(final DirectBuffer src, final int payloadOffset, final int payloadLength) {
            if (payloadLength < EVENT_SEQ_OFFSET + 8) {
                throw new IllegalStateException("balance snapshot payload too short for its eventSeq: " + payloadLength);
            }
            return src.getLong(payloadOffset + EVENT_SEQ_OFFSET);
        }
    }

    /** The original layout stays byte-for-byte identical for behaviour 4 and pre-genesis images. */
    public static final SnapshotLayouts<Layout> LAYOUTS = SnapshotLayouts.<Layout>of("balance snapshot")
            .current(10, LAYOUT_V10_TAG, CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION, new BalanceLayout(LAYOUT_V10_TAG))
            .previous(9, LAYOUT_V9_TAG, CoreConfigStateMachine.GENESIS_BEHAVIOR_VERSION, new BalanceLayout(LAYOUT_V9_TAG))
            .retired(8, LAYOUT_V8_TAG)
            .retired(7, LAYOUT_V7_TAG)
            .retired(6, LAYOUT_V6_TAG)
            .retired(5, LAYOUT_V5_TAG)
            .retired(4, LAYOUT_V4_TAG)
            .build();

    private BalanceSnapshotCodec() {
    }

    /** Diagnostics from a restore (the engine's scalars are applied in-place by {@link #deserialize}). */
    public static final class Decoded {
        public final long lastAppliedTradeId;
        public final long consumePosition;
        public final long journalSeq;
        public final long lastLogTime;
        public final int accountCount;
        public final int holdCount;
        public final int sectionCount;
        /** Total bytes consumed from the source buffer (so callers can verify the payload boundary). */
        public final int bytesConsumed;

        Decoded(long lastAppliedTradeId, long consumePosition, long journalSeq, long lastLogTime,
                int accountCount, int holdCount, int sectionCount, int bytesConsumed) {
            this.lastAppliedTradeId = lastAppliedTradeId;
            this.consumePosition = consumePosition;
            this.journalSeq = journalSeq;
            this.lastLogTime = lastLogTime;
            this.accountCount = accountCount;
            this.holdCount = holdCount;
            this.sectionCount = sectionCount;
            this.bytesConsumed = bytesConsumed;
        }
    }

    /** Serialize the engine's full state into {@code dst} at offset 0; returns the payload length. */
    public static int serialize(CoreEngine engine, MutableDirectBuffer dst) {
        return serialize(engine, dst, 0);
    }

    /**
     * Serialize the engine's full state into {@code dst} starting at {@code offset} (the service writes
     * at the envelope's payload offset so a large ledger is never copied).
     *
     * @return number of payload bytes written
     */
    public static int serialize(CoreEngine engine, MutableDirectBuffer dst, int offset) {
        return serialize(LAYOUTS, engine, dst, offset);
    }

    /**
     * {@link #serialize(CoreEngine, MutableDirectBuffer, int)} against a given set of layouts: the layout written is
     * the one the engine's recorded behaviour version maps to.
     */
    public static int serialize(SnapshotLayouts<Layout> layouts, CoreEngine engine, MutableDirectBuffer dst, int offset) {
        return layouts.writtenBy(layoutBehavior(engine)).codec().write(engine, dst, offset);
    }

    /**
     * The behaviour whose layout an image of {@code engine} is written and read in: the recorded one, or, before any
     * CoreConfig, the one the genesis will record (a pre-genesis image carries no behaviour of its own).
     */
    public static long layoutBehavior(final CoreEngine engine) {
        return engine.configured() ? engine.coreConfig().behaviorVersion()
                : com.openexchange.core.application.engine.config.CoreConfigStateMachine.GENESIS_BEHAVIOR_VERSION;
    }

    /** The unit byte of the engine's bound cluster time; an engine with no unit bound has no image to write. */
    private static byte unitByte(final CoreEngine engine) {
        final com.openexchange.cluster.time.ClusterTime time = engine.clusterTime();
        if (time == null) {
            throw new IllegalStateException("[CLUSTER-TIME] a balance snapshot of an engine with no cluster time unit"
                    + " bound");
        }
        return time.unit() == java.util.concurrent.TimeUnit.MICROSECONDS ? UNIT_MICROSECONDS : UNIT_MILLISECONDS;
    }

    /** The unit an image's byte names; anything but the two cluster time units is refused by name. */
    static java.util.concurrent.TimeUnit unitOf(final byte b) {
        if (b == UNIT_MICROSECONDS) {
            return java.util.concurrent.TimeUnit.MICROSECONDS;
        }
        if (b == UNIT_MILLISECONDS) {
            return java.util.concurrent.TimeUnit.MILLISECONDS;
        }
        throw new IllegalStateException("balance snapshot cluster time unit byte " + b
                + " is not a cluster time unit (" + UNIT_MILLISECONDS + " MILLISECONDS, " + UNIT_MICROSECONDS
                + " MICROSECONDS)");
    }

    /**
     * The cluster time unit a v9 or v10 payload's header names, without decoding the image (a self-check binds its scratch
     * engine to it). A payload too short for the header, of another layout, or with a byte that is not a unit is
     * refused by name.
     */
    public static java.util.concurrent.TimeUnit payloadUnit(final DirectBuffer src, final int offset, final int length) {
        if (length < UNIT_OFFSET + 1) {
            throw new IllegalStateException("balance snapshot payload too short for its cluster time unit: " + length);
        }
        final long tag = src.getLong(offset);
        if (tag != LAYOUT_V9_TAG && tag != LAYOUT_V10_TAG) {
            throw new IllegalStateException("balance snapshot layout tag " + tag + " carries no cluster time unit byte");
        }
        return unitOf(src.getByte(offset + UNIT_OFFSET));
    }

    /** The image's unit must be the restoring engine's bound unit (D6). */
    private static void requireBoundUnit(final byte b, final CoreEngine engine) {
        final java.util.concurrent.TimeUnit image = unitOf(b);
        final com.openexchange.cluster.time.ClusterTime bound = engine.clusterTime();
        if (bound == null) {
            throw new ClusterTimeUnitRefused("[CLUSTER-TIME] snapshot image unit " + image
                    + " restored before the cluster time unit was bound");
        }
        if (bound.unit() != image) {
            throw new ClusterTimeUnitRefused("[CLUSTER-TIME] snapshot image unit " + image + " != bound " + bound.unit());
        }
    }

    private static int writePayload(CoreEngine engine, MutableDirectBuffer dst, int offset, long tag) {
        final int[] pos = {offset};

        dst.putLong(pos[0], tag);
        pos[0] += 8;
        dst.putLong(pos[0], engine.getLastAppliedTradeId());
        pos[0] += 8;
        dst.putLong(pos[0], engine.getConsumePosition());
        pos[0] += 8;
        dst.putLong(pos[0], engine.getJournalSeq());
        pos[0] += 8;
        dst.putLong(pos[0], engine.getLastLogTime());
        pos[0] += 8;
        dst.putLong(pos[0], engine.getNextOrderId());
        pos[0] += 8;
        dst.putLong(pos[0], engine.getEventSeq());
        pos[0] += 8;
        dst.putLong(pos[0], engine.getDispatchSeq());
        pos[0] += 8;
        dst.putByte(pos[0], (byte) (engine.isMoneyJournalEnabled() ? FLAG_JOURNAL_ENABLED : 0));
        pos[0] += 1;
        dst.putByte(pos[0], unitByte(engine));
        pos[0] += 1;

        // Sections are strictly ascending, with the config first on v10.
        final boolean withConfig = engine.coreConfig().recorded() != null;
        final boolean withFeed = withConfig; // Sections 10 to 12 iff a CoreConfig is recorded
        dst.putInt(pos[0], (withConfig ? 8 : 7) + (withFeed ? 3 : 0) + 2); // 10, 11, 12 together; 13 and 14 always
        pos[0] += 4;
        if (tag == LAYOUT_V10_TAG) {
            pos[0] = writeCoreConfigSection(engine, dst, pos[0], SECTION_CATALOG);
        }
        pos[0] = writeAccountsSection(engine, dst, pos[0]);
        pos[0] = writeOrdersSection(engine, dst, pos[0]);
        pos[0] = writeUserRiskSection(engine, dst, pos[0]);
        pos[0] = writeMarketStateSection(engine, dst, pos[0]);
        pos[0] = writeGatesSection(engine, dst, pos[0]);
        pos[0] = writeRequestsSection(engine, dst, pos[0]);
        if (withConfig && tag == LAYOUT_V9_TAG) {
            pos[0] = writeCoreConfigSection(engine, dst, pos[0], SECTION_CORE_CONFIG);
        }
        pos[0] = writeSessionsSection(engine, dst, pos[0]);
        if (withFeed) {
            pos[0] = writeSources(engine, dst, pos[0], SECTION_FEED_STATE);
            pos[0] = writeMeLinkSection(engine, dst, pos[0]);
            pos[0] = writeSources(engine, dst, pos[0], SECTION_FEED_HALTS);
        }
        pos[0] = writeLimitsSection(engine, dst, pos[0]);
        pos[0] = writeOrderEventRingSection(engine, dst, pos[0]);

        return pos[0] - offset;
    }

    /** Section 13: the limits record. */
    private static int writeLimitsSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        int p = start;
        dst.putShort(p, SECTION_LIMITS); p += 2;
        dst.putInt(p, LIMITS_BYTES); p += 4;
        dst.putLong(p, engine.limits().version()); p += 8;
        dst.putLong(p, engine.limits().requestTtlMs()); p += 8;
        dst.putInt(p, engine.limits().requestPerUserCap()); p += 4;
        dst.putInt(p, engine.limits().orderEventRingCapacity()); p += 4;
        return p;
    }

    private static void readLimitsSection(DirectBuffer src, int start, int length, CoreEngine engine) {
        if (length != LIMITS_BYTES) {
            throw new IllegalStateException("balance snapshot LIMITS section is " + length + " bytes, not " + LIMITS_BYTES);
        }
        final long version = src.getLong(start);
        final long ttl = src.getLong(start + 8);
        final int cap = src.getInt(start + 16);
        final int ring = src.getInt(start + 20);
        if (version < 0 || !com.openexchange.core.application.engine.config.CoreLimits.valid(ttl, cap, ring)) {
            throw new IllegalStateException("balance snapshot LIMITS section: version " + version + " requestTtlMs " + ttl
                    + " requestPerUserCap " + cap + " orderEventRingCapacity " + ring);
        }
        engine.restoreLimits(version, ttl, cap, ring);
    }

    /** Section 14: the replay ring, oldest record first. */
    private static int writeOrderEventRingSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final OrderEventRing ring = engine.orders().eventRing();
        final int count = ring.count();
        final long firstSeq = engine.getEventSeq() - count + 1;
        int p = start;
        dst.putShort(p, SECTION_ORDER_EVENT_RING); p += 2;
        dst.putInt(p, ORDER_EVENT_RING_HEAD_BYTES + count * OrderEventRing.RECORD_BYTES); p += 4;
        dst.putInt(p, ring.capacity()); p += 4;
        dst.putLong(p, firstSeq); p += 8;
        dst.putInt(p, count); p += 4;
        dst.checkLimit(p + count * OrderEventRing.RECORD_BYTES); // one growth for the whole body, not one per record
        for (int i = 0; i < count; i++) {
            ring.copyRecord(firstSeq + i, dst, p);
            p += OrderEventRing.RECORD_BYTES;
        }
        return p;
    }

    /** Needs the image's eventSeq and section 13 (both come earlier in the payload). */
    private static void readOrderEventRingSection(DirectBuffer src, int start, int length, CoreEngine engine) {
        if (length < ORDER_EVENT_RING_HEAD_BYTES) {
            throw new IllegalStateException("balance snapshot ORDER_EVENT_RING section is " + length + " bytes, below its head");
        }
        final int capacity = src.getInt(start);
        final long firstSeq = src.getLong(start + 4);
        final int count = src.getInt(start + 12);
        if (capacity != engine.limits().orderEventRingCapacity() || count < 0 || count > capacity
                || (long) count * OrderEventRing.RECORD_BYTES != length - ORDER_EVENT_RING_HEAD_BYTES
                || firstSeq != engine.getEventSeq() - count + 1) {
            throw new IllegalStateException("balance snapshot ORDER_EVENT_RING section: capacity " + capacity + " (limits "
                    + engine.limits().orderEventRingCapacity() + ") firstSeq " + firstSeq + " count " + count + " in " + length
                    + " bytes against eventSeq " + engine.getEventSeq());
        }
        final OrderEventRing ring = engine.orders().eventRing();
        ring.resize(capacity);
        int p = start + ORDER_EVENT_RING_HEAD_BYTES;
        for (int i = 0; i < count; i++) {
            final long seq = src.getLong(p, java.nio.ByteOrder.LITTLE_ENDIAN); // the record's own eventSeq (wire order)
            if (seq != firstSeq + i) {
                throw new IllegalStateException("balance snapshot ORDER_EVENT_RING section: record " + i + " carries eventSeq "
                        + seq + ", expected " + (firstSeq + i));
            }
            ring.restoreRecord(seq, src, p);
            p += OrderEventRing.RECORD_BYTES;
        }
    }

    private static int writeAccountsSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final int assets = engine.coreConfig().assetCount();
        final int[] pos = {start};
        dst.putShort(pos[0], SECTION_ACCOUNTS);
        pos[0] += 2;
        final int lengthSlot = pos[0];
        pos[0] += 4;
        final int bodyStart = pos[0];

        dst.putInt(pos[0], engine.accountCount());
        pos[0] += 4;
        // Accounts ascending by userId, holds ascending by orderId: see CANONICAL ORDER above.
        engine.forEachAccountByUserId(account -> {
            dst.putLong(pos[0], account.userId());
            pos[0] += 8;
            dst.putInt(pos[0], assets);
            pos[0] += 4;
            for (int a = 0; a < assets; a++) {
                dst.putLong(pos[0], account.available(a));
                pos[0] += 8;
                dst.putLong(pos[0], account.locked(a));
                pos[0] += 8;
            }
            dst.putInt(pos[0], account.holdCount());
            pos[0] += 4;
            account.forEachHoldByOrderId((orderId, assetId, remaining) -> {
                dst.putLong(pos[0], orderId);
                pos[0] += 8;
                dst.putInt(pos[0], assetId);
                pos[0] += 4;
                dst.putLong(pos[0], remaining);
                pos[0] += 8;
            });
        });
        dst.putInt(lengthSlot, pos[0] - bodyStart);
        return pos[0];
    }

    /** Section 2: live order records, ascending orderId, CoreOrder.SNAPSHOT_BYTES each (layout page). */
    private static int writeOrdersSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final int[] pos = {start};
        dst.putShort(pos[0], SECTION_ORDERS);
        pos[0] += 2;
        final int lengthSlot = pos[0];
        pos[0] += 4;
        final int bodyStart = pos[0];
        dst.putInt(pos[0], engine.orders().orders().size());
        pos[0] += 4;
        engine.orders().orders().forEachByOrderId(o -> pos[0] = writeOrder(dst, pos[0], o));
        dst.putInt(lengthSlot, pos[0] - bodyStart);
        return pos[0];
    }

    private static int writeOrder(MutableDirectBuffer dst, int p, CoreOrder o) {
        final long[] longs = {o.orderId, o.userId, o.clientOrderIdHigh, o.clientOrderIdLow, o.requestIdHigh, o.requestIdLow,
                o.price, o.quantity, o.budget, o.stopPrice, o.trailingDelta, o.trailingArmPrice, o.displayQty, o.hiddenQty,
                o.sliceRemainingQty, o.expiresAtUs, o.filledQty, o.remainingQty, o.cumQuoteQty, o.lastPrice, o.lastQty,
                o.holdAmount, o.createdAtUs, o.updatedAtUs, o.eventSeq, o.currentLegId, o.pendingPrice, o.pendingQuantity,
                o.pendingHoldDelta, o.pendingHoldTarget, o.oldLegId, o.pendingDispatchSeq, o.replaceDeadlineUs,
                o.pendingLegQty, o.pendingExpectedOldRemaining, // after replaceDeadlineUs
                o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow}; // layout v8
        for (final long v : longs) {
            dst.putLong(p, v);
            p += 8;
        }
        dst.putInt(p, o.marketId); p += 4;
        dst.putInt(p, o.flags); p += 4;
        dst.putInt(p, o.holdAssetId); p += 4;
        dst.putInt(p, o.attempt); p += 4;
        dst.putShort(p, (short) o.stateFlags); p += 2;
        dst.putByte(p, o.side); p += 1;
        dst.putByte(p, o.orderType); p += 1;
        dst.putByte(p, o.timeInForce); p += 1;
        dst.putByte(p, o.status); p += 1;
        dst.putByte(p, o.rejectReason); p += 1;
        dst.putByte(p, o.pendingKind); p += 1;
        return p;
    }

    private static int readOrder(DirectBuffer src, int p, CoreOrder o) {
        final long[] longs = new long[37];
        for (int i = 0; i < longs.length; i++) {
            longs[i] = src.getLong(p);
            p += 8;
        }
        o.orderId = longs[0]; o.userId = longs[1]; o.clientOrderIdHigh = longs[2]; o.clientOrderIdLow = longs[3];
        o.requestIdHigh = longs[4]; o.requestIdLow = longs[5]; o.price = longs[6]; o.quantity = longs[7]; o.budget = longs[8];
        o.stopPrice = longs[9]; o.trailingDelta = longs[10]; o.trailingArmPrice = longs[11]; o.displayQty = longs[12];
        o.hiddenQty = longs[13]; o.sliceRemainingQty = longs[14]; o.expiresAtUs = longs[15]; o.filledQty = longs[16];
        o.remainingQty = longs[17]; o.cumQuoteQty = longs[18]; o.lastPrice = longs[19]; o.lastQty = longs[20];
        o.holdAmount = longs[21]; o.createdAtUs = longs[22]; o.updatedAtUs = longs[23]; o.eventSeq = longs[24];
        o.currentLegId = longs[25]; o.pendingPrice = longs[26]; o.pendingQuantity = longs[27]; o.pendingHoldDelta = longs[28];
        o.pendingHoldTarget = longs[29]; o.oldLegId = longs[30]; o.pendingDispatchSeq = longs[31]; o.replaceDeadlineUs = longs[32];
        o.pendingLegQty = longs[33]; o.pendingExpectedOldRemaining = longs[34];
        o.pendingClientOrderIdHigh = longs[35]; o.pendingClientOrderIdLow = longs[36];
        o.marketId = src.getInt(p); p += 4;
        o.flags = src.getInt(p); p += 4;
        o.holdAssetId = src.getInt(p); p += 4;
        o.attempt = src.getInt(p); p += 4;
        o.stateFlags = src.getShort(p) & 0xFFFF; p += 2;
        o.side = src.getByte(p); p += 1;
        o.orderType = src.getByte(p); p += 1;
        o.timeInForce = src.getByte(p); p += 1;
        o.status = src.getByte(p); p += 1;
        o.rejectReason = src.getByte(p); p += 1;
        o.pendingKind = src.getByte(p); p += 1;
        return p;
    }

    /** Section 3: per-user risk, ascending userId, one position per catalog slot. */
    private static int writeUserRiskSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final int[] pos = {start};
        dst.putShort(pos[0], SECTION_USER_RISK);
        pos[0] += 2;
        final int lengthSlot = pos[0];
        pos[0] += 4;
        final int bodyStart = pos[0];
        dst.putInt(pos[0], engine.orders().userCount());
        pos[0] += 4;
        engine.orders().forEachUserByUserId(u -> {
            dst.putLong(pos[0], u.userId); pos[0] += 8;
            dst.putLong(pos[0], u.secBucket); pos[0] += 8;
            dst.putInt(pos[0], u.secCount); pos[0] += 4;
            dst.putLong(pos[0], u.minBucket); pos[0] += 8;
            dst.putInt(pos[0], u.minCount); pos[0] += 4;
            for (int m = 0; m < engine.coreConfig().marketSlots(); m++) {
                dst.putLong(pos[0], u.position[m]); pos[0] += 8;
            }
        });
        dst.putInt(lengthSlot, pos[0] - bodyStart);
        return pos[0];
    }

    /** Section 4: per-market state for marketId 0..MARKETS (slot 0 carries the defaults), MarketRisk.SNAPSHOT_BYTES each. */
    private static int writeMarketStateSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        int p = start;
        dst.putShort(p, SECTION_MARKET_STATE); p += 2;
        final int lengthSlot = p; p += 4;
        final int bodyStart = p;
        dst.putInt(p, engine.coreConfig().marketSlots()); p += 4;
        for (int id = 0; id < engine.coreConfig().marketSlots(); id++) {
            final MarketRisk m = engine.orders().market(id);
            dst.putLong(p, m.configVersion); p += 8;
            dst.putLong(p, m.minQuantity); p += 8;
            dst.putLong(p, m.maxQuantity); p += 8;
            dst.putLong(p, m.minNotional); p += 8;
            dst.putLong(p, m.maxNotional); p += 8;
            dst.putLong(p, m.maxPositionPerMarket); p += 8;
            dst.putLong(p, m.lastTradePrice); p += 8;
            dst.putLong(p, m.lastTradeId); p += 8;
            dst.putLong(p, m.bestBid); p += 8;
            dst.putLong(p, m.bestAsk); p += 8;
            dst.putLong(p, m.bookVersion); p += 8;
            dst.putLong(p, m.lastTickTs); p += 8;
            dst.putInt(p, m.priceCollarBps); p += 4;
            dst.putInt(p, m.maxOrdersPerSec); p += 4;
            dst.putInt(p, m.maxOrdersPerMin); p += 4;
            dst.putInt(p, m.maxOpenOrders); p += 4;
            dst.putInt(p, m.marketBuySlippageBps); p += 4;
            dst.putByte(p, (byte) (m.breakerTripped ? 1 : 0)); p += 1;
        }
        dst.putInt(lengthSlot, p - bodyStart);
        return p;
    }

    /** Section 6: the request table, [nextRequestSeq] then rows ascending (userId, high, low). */
    private static int writeRequestsSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final int[] pos = {start};
        dst.putShort(pos[0], SECTION_REQUEST_IDS);
        pos[0] += 2;
        final int lengthSlot = pos[0];
        pos[0] += 4;
        final int bodyStart = pos[0];
        final RequestTable t = engine.orders().requests();
        dst.putLong(pos[0], t.nextRequestSeq()); pos[0] += 8;
        dst.putInt(pos[0], t.size()); pos[0] += 4;
        t.forEachOrdered(e -> {
            dst.putLong(pos[0], e.userId); pos[0] += 8;
            dst.putLong(pos[0], e.high); pos[0] += 8;
            dst.putLong(pos[0], e.low); pos[0] += 8;
            dst.putLong(pos[0], e.requestSeq); pos[0] += 8;
            dst.putLong(pos[0], e.fingerprint); pos[0] += 8;
            dst.putLong(pos[0], e.expiresAtUs); pos[0] += 8;
            dst.putLong(pos[0], e.orderId); pos[0] += 8;
            dst.putByte(pos[0], e.kind); pos[0] += 1;
            dst.putByte(pos[0], e.reason); pos[0] += 1;
        });
        dst.putInt(lengthSlot, pos[0] - bodyStart);
        return pos[0];
    }

    private static int readOrdersSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        final int count = src.getInt(pos);
        pos += 4;
        if (count < 0 || (long) count * CoreOrder.SNAPSHOT_BYTES != limit - pos) {
            throw new IllegalStateException("balance snapshot ORDERS section declares " + count + " orders");
        }
        final OrderEngine oe = engine.orders();
        for (int i = 0; i < count; i++) {
            final CoreOrder o = oe.orders().acquire();
            pos = readOrder(src, pos, o);
            if (o.marketId < 1 || o.marketId >= engine.coreConfig().marketSlots()) {
                // review Q4: restoreOrder indexes the trigger book by marketId before the restore invariants run; an
                // out-of-range market is refused here (admission keeps it in range on every behaviour)
                throw new IllegalStateException("balance snapshot ORDERS section: order " + o.orderId + " market " + o.marketId
                        + " outside [1, " + (engine.coreConfig().marketSlots() - 1) + "]");
            }
            oe.restoreOrder(o);
        }
        return pos;
    }

    private static int readUserRiskSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        final int count = src.getInt(pos);
        pos += 4;
        if (count < 0 || (long) count * UserRisk.snapshotBytes(engine.coreConfig().marketSlots()) != limit - pos) {
            throw new IllegalStateException("balance snapshot USER_RISK section declares " + count + " users");
        }
        long previousUser = 0;
        for (int i = 0; i < count; i++) {
            final long userId = src.getLong(pos); pos += 8;
            if (userId <= previousUser) {
                throw new IllegalStateException("balance snapshot USER_RISK: expected unique, ascending positive user IDs");
            }
            previousUser = userId;
            final UserRisk u = engine.orders().userOrCreate(userId);
            u.secBucket = src.getLong(pos); pos += 8;
            u.secCount = src.getInt(pos); pos += 4;
            u.minBucket = src.getLong(pos); pos += 8;
            u.minCount = src.getInt(pos); pos += 4;
            for (int m = 0; m < engine.coreConfig().marketSlots(); m++) {
                u.position[m] = src.getLong(pos); pos += 8;
            }
        }
        return pos;
    }

    private static int readMarketStateSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        final int count = src.getInt(pos);
        pos += 4;
        if (count != engine.coreConfig().marketSlots() || (long) count * MarketRisk.SNAPSHOT_BYTES != limit - pos) {
            throw new IllegalStateException("balance snapshot MARKET_STATE section declares " + count + " markets");
        }
        // Every slot's risk record passes the same check a RiskConfigSet does before any slot is installed: an image
        // with a collar or slippage outside [0, MarketRisk.MAX_BPS] (or any other invalid field) is refused.
        for (int id = 0, r = pos; id < count; id++, r += MarketRisk.SNAPSHOT_BYTES) {
            final int priceCollarBps = src.getInt(r + 96);
            final int marketBuySlippageBps = src.getInt(r + 112);
            if (!MarketRisk.valid(src.getLong(r + 8), src.getLong(r + 16), src.getLong(r + 24), src.getLong(r + 32),
                    priceCollarBps, src.getInt(r + 100), src.getInt(r + 104), src.getInt(r + 108), src.getLong(r + 40),
                    marketBuySlippageBps)) {
                throw new IllegalStateException("balance snapshot MARKET_STATE section: market " + id
                        + " carries an invalid risk record (priceCollarBps " + priceCollarBps + ", marketBuySlippageBps "
                        + marketBuySlippageBps + "; MarketRisk.valid)");
            }
        }
        for (int id = 0; id < count; id++) {
            final MarketRisk m = engine.orders().market(id);
            m.configVersion = src.getLong(pos); pos += 8;
            m.minQuantity = src.getLong(pos); pos += 8;
            m.maxQuantity = src.getLong(pos); pos += 8;
            m.minNotional = src.getLong(pos); pos += 8;
            m.maxNotional = src.getLong(pos); pos += 8;
            m.maxPositionPerMarket = src.getLong(pos); pos += 8;
            m.lastTradePrice = src.getLong(pos); pos += 8;
            m.lastTradeId = src.getLong(pos); pos += 8;
            m.bestBid = src.getLong(pos); pos += 8;
            m.bestAsk = src.getLong(pos); pos += 8;
            m.bookVersion = src.getLong(pos); pos += 8;
            m.lastTickTs = src.getLong(pos); pos += 8;
            m.priceCollarBps = src.getInt(pos); pos += 4;
            m.maxOrdersPerSec = src.getInt(pos); pos += 4;
            m.maxOrdersPerMin = src.getInt(pos); pos += 4;
            m.maxOpenOrders = src.getInt(pos); pos += 4;
            m.marketBuySlippageBps = src.getInt(pos); pos += 4;
            m.breakerTripped = src.getByte(pos) != 0; pos += 1;
        }
        return pos;
    }

    private static int readRequestsSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        engine.orders().requests().setNextRequestSeq(src.getLong(pos)); pos += 8;
        final int count = src.getInt(pos); pos += 4;
        if (count < 0 || (long) count * RequestTable.ENTRY_BYTES != limit - pos) {
            throw new IllegalStateException("balance snapshot REQUEST_IDS section declares " + count + " rows");
        }
        for (int i = 0; i < count; i++) {
            final RequestTable.Entry e = new RequestTable.Entry();
            e.userId = src.getLong(pos); pos += 8;
            e.high = src.getLong(pos); pos += 8;
            e.low = src.getLong(pos); pos += 8;
            e.requestSeq = src.getLong(pos); pos += 8;
            e.fingerprint = src.getLong(pos); pos += 8;
            e.expiresAtUs = src.getLong(pos); pos += 8;
            e.orderId = src.getLong(pos); pos += 8;
            e.kind = src.getByte(pos); pos += 1;
            e.reason = src.getByte(pos); pos += 1;
            engine.orders().restoreRequest(e);
        }
        return pos;
    }

    /**
     * Section 5 (layout v2): the order-entry gate, marketId 0 (global) .. MARKETS,
     * {marketId:int, state:u8, reason:u8, reasons:u32}. Every behaviour (v7 is a clean genesis).
     */
    private static int writeGatesSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        int pos = start;
        dst.putShort(pos, SECTION_GATES);
        pos += 2;
        final int lengthSlot = pos;
        pos += 4;
        final int bodyStart = pos;
        final OrderEntryGate gate = engine.gate();
        dst.putInt(pos, engine.coreConfig().marketSlots());
        pos += 4;
        for (int m = 0; m < engine.coreConfig().marketSlots(); m++) {
            dst.putInt(pos, m);
            pos += 4;
            dst.putByte(pos, (byte) gate.state(m).code());
            pos += 1;
            dst.putByte(pos, (byte) gate.reason(m).code());
            pos += 1;
            dst.putInt(pos, gate.reasons(m));
            pos += 4;
        }
        dst.putInt(lengthSlot, pos - bodyStart);
        return pos;
    }

    /**
     * Section 10 FEED_STATE (contract 14, layout v2 with 3.8): the 92-byte head, native order, reserved bytes zero; then
     * {@code freshDigest i64 @92}, {@code digestCount u32 @100} ({@code = min(cursor, DIGEST_WINDOW)}) and the digests of
     * journalSeq {@code (cursor - digestCount, cursor]} in order, 8 bytes each.
     */
    private static int writeFeedStateSection(FeedState f, MutableDirectBuffer dst, int start) {
        final int count = f.digestCount();
        int p = start;
        dst.putShort(p, SECTION_FEED_STATE); p += 2;
        dst.putInt(p, FeedState.DIGEST_HEAD_BYTES + 8 * count); p += 4;
        final int body = p;
        dst.putLong(body, f.boundMeEpoch());
        dst.putLong(body + 8, f.lastAppliedJournalSeq());
        dst.putByte(body + 16, (byte) f.latchReason().code());
        dst.putByte(body + 17, (byte) 0);
        dst.putShort(body + 18, (short) 0);
        dst.putLong(body + 20, f.latchExpectedSeq());
        dst.putLong(body + 28, f.latchSeenSeq());
        dst.putLong(body + 36, f.latchSkipSeq());
        dst.putLong(body + 44, f.latchTradeId());
        dst.putLong(body + 52, f.latchMeEpochSeen());
        dst.putLong(body + 60, f.latchBridgeIdentity());
        dst.putLong(body + 68, f.latchLogPosition());
        dst.putInt(body + 76, (int) f.meConfigVersion());
        dst.putInt(body + 80, (int) f.meBehaviorVersion());
        dst.putInt(body + 84, (int) f.meLedgerCapacity());
        dst.putShort(body + 88, (short) f.meMaxWireVersion());
        dst.putShort(body + 90, (short) 0);
        dst.putLong(body + 92, f.freshDigest());
        dst.putInt(body + 100, count);
        final long c = f.lastAppliedJournalSeq();
        int q = body + FeedState.DIGEST_HEAD_BYTES;
        for (long seq = c - count + 1; seq <= c; seq++) {
            dst.putLong(q, f.digestAt(seq));
            q += 8;
        }
        return q;
    }

    private static void readFeedStateSection(DirectBuffer src, int start, int length, FeedState f) {
        if (length < FeedState.DIGEST_HEAD_BYTES) {
            throw new IllegalStateException("balance snapshot FEED_STATE section is " + length + " bytes, below its "
                    + FeedState.DIGEST_HEAD_BYTES + "-byte head");
        }
        final long cursor = src.getLong(start + 8);
        final int count = src.getInt(start + 100);
        if (cursor < 0 || count != Math.min(cursor, FeedState.DIGEST_WINDOW)
                || length != FeedState.DIGEST_HEAD_BYTES + 8L * count) {
            throw new IllegalStateException("balance snapshot FEED_STATE section: " + count + " digests for cursor " + cursor
                    + " in " + length + " bytes");
        }
        final int reasonCode = src.getByte(start + 16) & 0xFF;
        final FeedHaltReason reason = FeedHaltReason.fromCode(reasonCode);
        if (reason == null || src.getByte(start + 17) != 0 || src.getShort(start + 18) != 0 || src.getShort(start + 90) != 0) {
            throw new IllegalStateException("balance snapshot FEED_STATE section: latchReason " + reasonCode
                    + " or a reserved byte this build does not know");
        }
        f.restore(src.getLong(start), src.getLong(start + 8), reason, src.getLong(start + 20), src.getLong(start + 28),
                src.getLong(start + 36), src.getLong(start + 44), src.getLong(start + 52), src.getLong(start + 60),
                src.getLong(start + 68), src.getInt(start + 76) & 0xFFFFFFFFL, src.getInt(start + 80) & 0xFFFFFFFFL,
                src.getInt(start + 84) & 0xFFFFFFFFL, src.getShort(start + 88) & 0xFFFF);
        final long[] window = new long[count];
        for (int i = 0; i < count; i++) {
            window[i] = src.getLong(start + FeedState.DIGEST_HEAD_BYTES + 8 * i);
        }
        f.restoreDigests(src.getLong(start + 92), window);
    }

    /** Section 12 FEED_HALTS: the payload is the feed package's versioned layout. */
    private static int writeFeedHaltsSection(FeedState f, MutableDirectBuffer dst, int start) {
        int p = start;
        dst.putShort(p, SECTION_FEED_HALTS); p += 2;
        dst.putInt(p, f.haltSectionLength()); p += 4;
        return f.writeHaltSection(dst, p);
    }

    /**
     * Behaviour 6, layout 10: the catalog in section 0 selects the routed encodings of sections 10 and 12.
     * Each is a sorted list, one row per distinct target, including unbound targets. A row embeds an ordinary
     * section with its exact length. Section 11 holds the shared release backlog and no singleton capacity.
     */
    private static int writeSources(CoreEngine engine, MutableDirectBuffer dst, int start, short section) {
        boolean state = section == SECTION_FEED_STATE;
        if (!engine.feeds().routed()) {
            return state ? writeFeedStateSection(engine.feed(), dst, start) : writeFeedHaltsSection(engine.feed(), dst, start);
        }
        dst.putShort(start, section);
        int p = start + SECTION_HEADER;
        dst.putInt(p, engine.feeds().count()); p += 4;
        for (int i = 0; i < engine.feeds().count(); i++) {
            FeedState f = engine.feeds().at(i);
            dst.putLong(p, f.expectedEpoch()); p += 8;
            if (state) {
                dst.putLong(p, f.position()); p += 8;
                dst.putLong(p, f.sourceTradeId()); p += 8;
                dst.putLong(p, f.ledgerSize()); p += 8;
                dst.putByte(p++, (byte) (f.capacityHigh() ? 1 : 0));
                p = writeFeedStateSection(f, dst, p);
            } else {
                p = writeFeedHaltsSection(f, dst, p);
            }
        }
        dst.putInt(start + 2, p - start - SECTION_HEADER);
        return p;
    }

    private static void readSources(CoreEngine engine, DirectBuffer src, int p, int end, short section) {
        boolean state = section == SECTION_FEED_STATE;
        if (!engine.feeds().routed()) {
            if (state) {
                readFeedStateSection(src, p, end - p, engine.feed());
            } else {
                engine.feed().readHaltSection(src, p, end - p, section);
            }
            return;
        }
        if (end - p < 4 || src.getInt(p) != engine.feeds().count()) {
            throw new IllegalStateException("routed snapshot source count disagrees with catalog");
        }
        p += 4;
        for (int i = 0; i < engine.feeds().count(); i++) {
            FeedState f = engine.feeds().at(i);
            if (end - p < (state ? 33 : 8) + SECTION_HEADER || src.getLong(p) != f.expectedEpoch()) {
                throw new IllegalStateException("routed snapshot missing or misplaced source " + f.expectedEpoch());
            }
            p += 8;
            if (state) {
                f.position(src.getLong(p)); p += 8;
                f.sourceTradeId(src.getLong(p)); p += 8;
                f.ledgerSize(src.getLong(p)); p += 8;
                byte high = src.getByte(p++);
                if (high != 0 && high != 1) {
                    throw new IllegalStateException("routed snapshot invalid capacity flag");
                }
                f.capacityHigh(high == 1);
            }
            final int length = src.getInt(p + 2);
            if (src.getShort(p) != section || length < 0 || length > end - p - SECTION_HEADER) {
                throw new IllegalStateException("routed snapshot invalid source section " + section);
            }
            p += SECTION_HEADER;
            if (state) {
                readFeedStateSection(src, p, length, f);
            } else {
                f.readHaltSection(src, p, length, section);
            }
            p += length;
        }
        if (p != end) {
            throw new IllegalStateException("routed snapshot trailing source data");
        }
    }

    /** Section 11 ME_LINK, native byte order; reserved bytes 0. */
    private static int writeMeLinkSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final OrderEngine oe = engine.orders();
        final int count = oe.backlog().size();
        int p = start;
        dst.putShort(p, SECTION_ME_LINK); p += 2;
        dst.putInt(p, ME_LINK_HEAD_BYTES + ME_LINK_ENTRY_BYTES * count); p += 4;
        dst.putLong(p, engine.feed().ledgerSize());
        dst.putInt(p + 8, count);
        dst.putByte(p + 12, (byte) (engine.feed().capacityHigh() ? 1 : 0));
        dst.putByte(p + 13, (byte) 0);
        dst.putShort(p + 14, (short) 0);
        final int[] q = {p + ME_LINK_HEAD_BYTES};
        oe.backlog().forEachByOrderId(e -> {
            final int b = q[0];
            dst.putLong(b, e.orderId);
            dst.putLong(b + 8, e.floor);
            dst.putLong(b + 16, e.dispatchSeq);
            dst.putLong(b + 24, e.userId);
            dst.putLong(b + 32, e.legId);
            dst.putInt(b + 40, e.marketId);
            dst.putInt(b + 44, e.attempt);
            dst.putByte(b + 48, (byte) e.scope);
            dst.putByte(b + 49, (byte) e.stage);
            dst.putByte(b + 50, (byte) e.side);
            dst.putByte(b + 51, (byte) e.meOrderType);
            dst.putByte(b + 52, (byte) e.orphanTries);
            dst.putByte(b + 53, (byte) 0);
            dst.putShort(b + 54, (short) 0);
            q[0] = b + ME_LINK_ENTRY_BYTES;
        });
        return q[0];
    }

    /**
     * Section 11 read: the length rule and the byte-level ranges (reserved 0, capacityHigh 0..1, scope, stage and
     * orphanTries codes); the state invariants of rules 1-7 run in {@code verifyRestoredInvariants} after sections 2, 8,
     * 10, each with its live rule (5.0).
     */
    private static void readMeLinkSection(DirectBuffer src, int start, int length, CoreEngine engine) {
        if (length < ME_LINK_HEAD_BYTES) {
            throw new IllegalStateException("balance snapshot ME_LINK section is " + length + " bytes, below its 16-byte head");
        }
        final long count = src.getInt(start + 8) & 0xFFFFFFFFL;
        if (length != ME_LINK_HEAD_BYTES + ME_LINK_ENTRY_BYTES * count) {
            throw new IllegalStateException("balance snapshot ME_LINK section: " + count + " entries in " + length + " bytes");
        }
        final int high = src.getByte(start + 12) & 0xFF;
        if (high > 1 || src.getByte(start + 13) != 0 || src.getShort(start + 14) != 0) {
            throw new IllegalStateException("balance snapshot ME_LINK section: capacityHigh " + high + " or a reserved byte");
        }
        final OrderEngine oe = engine.orders();
        oe.restoreMeLink(src.getLong(start), high == 1);
        final com.openexchange.core.application.engine.order.ReleaseBacklog.Entry e =
                new com.openexchange.core.application.engine.order.ReleaseBacklog.Entry();
        long previous = 0L;
        for (int i = 0; i < count; i++) {
            final int b = start + ME_LINK_HEAD_BYTES + i * ME_LINK_ENTRY_BYTES;
            e.orderId = src.getLong(b);
            if (e.orderId <= previous) {
                throw new IllegalStateException("balance snapshot ME_LINK entry " + e.orderId + " after " + previous
                        + ": orderIds must be strictly ascending (5.2 rule 2)");
            }
            previous = e.orderId;
            e.floor = src.getLong(b + 8);
            e.dispatchSeq = src.getLong(b + 16);
            e.userId = src.getLong(b + 24);
            e.legId = src.getLong(b + 32);
            e.marketId = src.getInt(b + 40);
            e.attempt = src.getInt(b + 44);
            e.scope = src.getByte(b + 48) & 0xFF;
            e.stage = src.getByte(b + 49) & 0xFF;
            e.side = src.getByte(b + 50) & 0xFF;
            e.meOrderType = src.getByte(b + 51) & 0xFF;
            e.orphanTries = src.getByte(b + 52) & 0xFF;
            if (e.scope > 1 || e.stage > 2 || e.orphanTries > 1 || src.getByte(b + 53) != 0 || src.getShort(b + 54) != 0) {
                throw new IllegalStateException("balance snapshot ME_LINK entry " + e.orderId + ": scope " + e.scope + " stage "
                        + e.stage + " orphanTries " + e.orphanTries + " or a reserved byte this build does not know");
            }
            oe.restoreBacklogEntry(e);
        }
    }

    /**
     * Section 9: every live session authority, ascending by session id:
     * {sessionId:long, registered:u8, resumable:u8, readerKind:u8, reserved:u8, channelMask:int,
     *  identity:long, sourceEpoch:long, principalLength:short, principal bytes}.
     */
    private static final int CORE_MARKET_BYTES = 4 + 16 + 4 + 4 + 8 * 4;
    private static final int CORE_ASSET_BYTES = 4 + 8 + 1;

    /**
     * Section 8 CORE_CONFIG: configVersion, behaviorVersion, genesisId, maxWireVersion (layout v7), then markets and
     * assets ascending by id, fixed-size rows.
     */
    private static int writeCoreConfigSection(CoreEngine engine, MutableDirectBuffer dst, int start, short id) {
        final com.openexchange.core.domain.commands.CoreConfigCommand c = engine.coreConfig().recorded();
        int p = start;
        dst.putShort(p, id); p += 2;
        final int lengthSlot = p; p += 4;
        final int bodyStart = p;
        dst.putLong(p, c.configVersion); p += 8;
        dst.putLong(p, c.behaviorVersion); p += 8;
        dst.putLong(p, c.genesisId); p += 8; // layout v2
        dst.putLong(p, c.maxWireVersion); p += 8; // layout v7
        dst.putInt(p, c.markets.length); p += 4;
        for (final com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef m : c.markets) {
            dst.putInt(p, m.marketId()); p += 4;
            p = putAscii(dst, p, m.symbol(), 16);
            dst.putInt(p, m.baseAssetId()); p += 4;
            dst.putInt(p, m.quoteAssetId()); p += 4;
            dst.putLong(p, m.tickSize()); p += 8;
            dst.putLong(p, m.minPrice()); p += 8;
            dst.putLong(p, m.maxPrice()); p += 8;
            dst.putLong(p, m.lotSize()); p += 8;
            if (engine.coreConfig().routed()) {
                dst.putLong(p, m.meEpoch()); p += 8;
            }
        }
        dst.putInt(p, c.assets.length); p += 4;
        for (final com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef a : c.assets) {
            dst.putInt(p, a.assetId()); p += 4;
            p = putAscii(dst, p, a.code(), 8);
            dst.putByte(p, (byte) a.scale()); p += 1;
        }
        dst.putInt(lengthSlot, p - bodyStart);
        return p;
    }

    private static int putAscii(MutableDirectBuffer dst, int p, String s, int width) {
        for (int i = 0; i < width; i++) {
            dst.putByte(p + i, i < s.length() ? (byte) s.charAt(i) : 0);
        }
        return p + width;
    }

    private static String getAscii(DirectBuffer src, int p, int width) {
        final StringBuilder sb = new StringBuilder(width);
        for (int i = 0; i < width; i++) {
            final byte b = src.getByte(p + i);
            if (b == 0) {
                break;
            }
            sb.append((char) b);
        }
        return sb.toString();
    }

    private static int readCoreConfigSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        if (limit - start < 4 * 8 + 4) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG section is " + (limit - start)
                    + " bytes, below its head");
        }
        final com.openexchange.core.domain.commands.CoreConfigCommand c = new com.openexchange.core.domain.commands.CoreConfigCommand();
        c.reset();
        c.configVersion = src.getLong(pos); pos += 8;
        c.behaviorVersion = src.getLong(pos); pos += 8;
        // An unsupported behaviour is refused before installing the catalog.
        final long behavior = c.behaviorVersion;
        if (java.util.Arrays.stream(engine.coreConfig().supportedBehaviorVersions()).noneMatch(v -> v == behavior)) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG records behaviour " + behavior
                    + "; this build runs only " + java.util.Arrays.toString(engine.coreConfig().supportedBehaviorVersions()));
        }
        c.genesisId = src.getLong(pos); pos += 8;
        c.maxWireVersion = src.getLong(pos); pos += 8;
        // The same rule as a CoreConfig command: a recorded ceiling outside the range is not a state any log produces
        final String wire = com.openexchange.cluster.WireCeiling.invalidReason(c.maxWireVersion,
                com.openexchange.core.application.engine.config.CoreConfigStateMachine.MIN_MAX_WIRE_VERSION);
        if (wire != null) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG: " + wire);
        }
        final boolean routed = behavior == CoreConfigStateMachine.ROUTED_BEHAVIOR_VERSION;
        final int nm = src.getInt(pos); pos += 4;
        if (nm < 0 || nm > CoreConfigStateMachine.MAX_MARKETS || (long) nm * (CORE_MARKET_BYTES + (routed ? 8 : 0)) > limit - pos - 4) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG declares " + nm + " markets");
        }
        c.markets = new com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef[nm];
        for (int i = 0; i < nm; i++) {
            final int id = src.getInt(pos); pos += 4;
            final String symbol = getAscii(src, pos, 16); pos += 16;
            final int base = src.getInt(pos); pos += 4;
            final int quote = src.getInt(pos); pos += 4;
            final long tick = src.getLong(pos); pos += 8;
            final long min = src.getLong(pos); pos += 8;
            final long max = src.getLong(pos); pos += 8;
            final long lot = src.getLong(pos); pos += 8;
            final long epoch = routed ? src.getLong(pos) : 0;
            if (routed) {
                pos += 8;
            }
            c.markets[i] = new com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef(
                    id, symbol, base, quote, tick, min, max, lot, epoch);
        }
        final int na = src.getInt(pos); pos += 4;
        if (na < 0 || na > CoreConfigStateMachine.MAX_ASSETS || (long) na * CORE_ASSET_BYTES != limit - pos) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG declares " + na + " assets");
        }
        c.assets = new com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef[na];
        for (int i = 0; i < na; i++) {
            final int id = src.getInt(pos); pos += 4;
            final String code = getAscii(src, pos, 8); pos += 8;
            final int scale = src.getByte(pos) & 0xFF; pos += 1;
            c.assets[i] = new com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef(id, code, scale);
        }
        engine.coreConfig().restore(c);
        engine.crossCheckConfigOrFail("restore"); // section 4: a restored config this node cannot run stops it
        return pos;
    }

    private static int writeSessionsSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final int[] pos = {start};
        dst.putShort(pos[0], SECTION_SESSIONS);
        pos[0] += 2;
        final int lengthSlot = pos[0];
        pos[0] += 4;
        final int bodyStart = pos[0];
        dst.putInt(pos[0], engine.sessions().size());
        pos[0] += 4;
        engine.sessions().forEachBySessionId(a -> {
            dst.putLong(pos[0], a.sessionId());
            pos[0] += 8;
            dst.putByte(pos[0], (byte) (a.isRegistered() ? 1 : 0));
            pos[0] += 1;
            dst.putByte(pos[0], (byte) (a.isResumable() ? 1 : 0));
            pos[0] += 1;
            dst.putByte(pos[0], (byte) a.readerKind());
            pos[0] += 1;
            dst.putByte(pos[0], (byte) 0);
            pos[0] += 1;
            dst.putInt(pos[0], a.channelMask());
            pos[0] += 4;
            dst.putLong(pos[0], a.identity());
            pos[0] += 8;
            dst.putLong(pos[0], a.sourceEpoch());
            pos[0] += 8;
            final byte[] principal = a.principal().classCode() == 0 // UNSET
                    ? new byte[0] : a.principal().encode();
            dst.putShort(pos[0], (short) principal.length);
            pos[0] += 2;
            dst.putBytes(pos[0], principal);
            pos[0] += principal.length;
        });
        dst.putInt(lengthSlot, pos[0] - bodyStart);
        return pos[0];
    }

    /** Offset of {@code eventSeq} in the payload: after the tag and five scalars (layout above). */
    public static final int EVENT_SEQ_OFFSET = 6 * 8;

    /**
     * The image's eventSeq without decoding it: the restore-side order-journal rule reads it from a loaded, digest-checked
     * payload before the engine is touched. Refuses a layout this build does not read.
     */
    public static long peekEventSeq(final DirectBuffer src, final int payloadOffset, final int payloadLength) {
        return peekEventSeq(LAYOUTS, src, payloadOffset, payloadLength);
    }

    /** {@link #peekEventSeq(DirectBuffer, int, int)} against a given set of layouts. */
    public static long peekEventSeq(final SnapshotLayouts<Layout> layouts, final DirectBuffer src, final int payloadOffset,
                                    final int payloadLength) {
        return layouts.readerFor(layoutTag(src, payloadOffset, payloadLength)).codec()
                .peekEventSeq(src, payloadOffset, payloadLength);
    }

    /** The payload's layout tag, its first long. */
    public static long layoutTag(final DirectBuffer src, final int payloadOffset, final int payloadLength) {
        if (payloadLength < 8) {
            throw new IllegalStateException("balance snapshot payload too short for a layout tag: " + payloadLength);
        }
        return src.getLong(payloadOffset);
    }

    /**
     * Decode a payload into {@code engine}, restoring its accounts, holds and scalars. The engine is
     * assumed fresh (empty); recovery constructs a new engine and restores into it. Refuses, with
     * {@link IllegalStateException}, a layout tag this build does not read (older than the previous layout, or
     * unknown), unknown flag bits, unknown or out-of-order sections, a section whose declared length does not match
     * what it decodes to, and an image whose layout is not the one its recorded behaviour writes.
     */
    public static Decoded deserialize(DirectBuffer src, int offset, int length, CoreEngine engine) {
        return deserialize(LAYOUTS, src, offset, length, engine);
    }

    /** {@link #deserialize(DirectBuffer, int, int, CoreEngine)} against a given set of layouts. */
    public static Decoded deserialize(SnapshotLayouts<Layout> layouts, DirectBuffer src, int offset, int length,
                                      CoreEngine engine) {
        final long tag = layoutTag(src, offset, length);
        final Decoded decoded = layouts.readerFor(tag).codec().read(src, offset, length, engine);
        // the behaviour version the image itself recorded decides which layout it had to be written in
        layouts.requireWrittenBy(tag, layoutBehavior(engine));
        return decoded;
    }

    private static Decoded readPayload(DirectBuffer src, int offset, int length, CoreEngine engine, long expectedTag) {
        final int end = offset + length;
        int pos = offset;
        if (length < 8 + 7 * 8 + 1 + 1 + 4) {
            throw new IllegalStateException("balance snapshot payload too short for the v" + (-expectedTag) + " layout: " + length);
        }
        final long tag = src.getLong(pos);
        pos += 8;
        if (tag != expectedTag) {
            throw new IllegalStateException("balance snapshot layout tag " + tag + " handed to the v" + (-expectedTag) + " reader");
        }
        final boolean catalogFirst = tag == LAYOUT_V10_TAG;
        final long lastAppliedTradeId = src.getLong(pos);
        pos += 8;
        final long consumePosition = src.getLong(pos);
        pos += 8;
        final long journalSeq = src.getLong(pos);
        pos += 8;
        final long lastLogTime = src.getLong(pos);
        pos += 8;
        final long nextOrderId = src.getLong(pos);
        pos += 8;
        final long eventSeq = src.getLong(pos);
        pos += 8;
        final long dispatchSeq = src.getLong(pos);
        pos += 8;
        final int flags = src.getByte(pos) & 0xFF;
        pos += 1;
        if ((flags & ~KNOWN_FLAGS) != 0) {
            throw new IllegalStateException("balance snapshot flags 0x" + Integer.toHexString(flags)
                    + " carry bits this build does not know");
        }
        requireBoundUnit(src.getByte(pos), engine); // before any state is applied
        pos += 1;
        engine.setLastAppliedTradeId(lastAppliedTradeId);
        engine.setConsumePosition(consumePosition);
        engine.setJournalSeq(journalSeq);
        engine.setLastLogTime(lastLogTime);
        engine.setNextOrderId(nextOrderId);
        engine.setEventSeq(eventSeq);
        engine.setDispatchSeq(dispatchSeq);
        engine.setMoneyJournalEnabled((flags & FLAG_JOURNAL_ENABLED) != 0);

        final int sectionCount = src.getInt(pos);
        pos += 4;
        if (sectionCount < 0) {
            throw new IllegalStateException("balance snapshot section count " + sectionCount);
        }
        int accounts = 0;
        int holds = 0;
        if (catalogFirst && sectionCount != 13) {
            throw new IllegalStateException("balance snapshot v10 requires a catalog and all 13 sections");
        }
        int previousId = catalogFirst ? -1 : 0;
        boolean feedSection = false;
        boolean linkSection = false;
        boolean haltsSection = false;
        boolean limitsSection = false;
        boolean ringSection = false;
        for (int s = 0; s < sectionCount; s++) {
            if (end - pos < SECTION_HEADER) {
                throw new IllegalStateException("balance snapshot section " + s + " header runs past the payload");
            }
            final int id = src.getShort(pos);
            pos += 2;
            final int sectionLength = src.getInt(pos);
            pos += 4;
            if (id <= previousId) {
                throw new IllegalStateException("balance snapshot section id " + id + " after " + previousId
                        + ": ids must be strictly ascending and unique");
            }
            if (sectionLength < 0 || sectionLength > end - pos) {
                throw new IllegalStateException("balance snapshot section " + id + " length " + sectionLength
                        + " runs past the payload (" + (end - pos) + " left)");
            }
            final int sectionEnd = pos + sectionLength;
            if (catalogFirst && id != (s <= 6 ? s : s + 2)) {
                throw new IllegalStateException("balance snapshot v10 missing or misplaced section at index " + s);
            }
            switch (id) {
                case SECTION_ACCOUNTS: {
                    final int[] counts = readAccountsSection(src, pos, sectionEnd, engine);
                    accounts = counts[0];
                    holds = counts[1];
                    if (counts[2] != sectionEnd) {
                        throw new IllegalStateException("balance snapshot ACCOUNTS section declares " + sectionLength
                                + " bytes but decodes " + (counts[2] - pos));
                    }
                    break;
                }
                case SECTION_ORDERS: {
                    final int endPos = readOrdersSection(src, pos, sectionEnd, engine);
                    if (endPos != sectionEnd) {
                        throw new IllegalStateException("balance snapshot ORDERS section declares " + sectionLength
                                + " bytes but decodes " + (endPos - pos));
                    }
                    break;
                }
                case SECTION_USER_RISK: {
                    final int endPos = readUserRiskSection(src, pos, sectionEnd, engine);
                    if (endPos != sectionEnd) {
                        throw new IllegalStateException("balance snapshot USER_RISK section length mismatch");
                    }
                    break;
                }
                case SECTION_MARKET_STATE: {
                    final int endPos = readMarketStateSection(src, pos, sectionEnd, engine);
                    if (endPos != sectionEnd) {
                        throw new IllegalStateException("balance snapshot MARKET_STATE section length mismatch");
                    }
                    break;
                }
                case SECTION_REQUEST_IDS: {
                    final int endPos = readRequestsSection(src, pos, sectionEnd, engine);
                    if (endPos != sectionEnd) {
                        throw new IllegalStateException("balance snapshot REQUEST_IDS section length mismatch");
                    }
                    break;
                }
                case SECTION_GATES: {
                    final int endPos = readGatesSection(src, pos, sectionEnd, engine);
                    if (endPos != sectionEnd) {
                        throw new IllegalStateException("balance snapshot GATES section declares " + sectionLength
                                + " bytes but decodes " + (endPos - pos));
                    }
                    break;
                }
                case SECTION_CATALOG:
                case SECTION_CORE_CONFIG: {
                    final int endPos = readCoreConfigSection(src, pos, sectionEnd, engine);
                    if (endPos != sectionEnd) {
                        throw new IllegalStateException("balance snapshot CORE_CONFIG section length mismatch");
                    }
                    break;
                }
                case SECTION_SESSIONS: {
                    final int endPos = readSessionsSection(src, pos, sectionEnd, engine);
                    if (endPos != sectionEnd) {
                        throw new IllegalStateException("balance snapshot SESSIONS section declares " + sectionLength
                                + " bytes but decodes " + (endPos - pos));
                    }
                    break;
                }
                case SECTION_FEED_STATE:
                    readSources(engine, src, pos, sectionEnd, SECTION_FEED_STATE);
                    feedSection = true;
                    break;
                case SECTION_ME_LINK:
                    readMeLinkSection(src, pos, sectionLength, engine);
                    linkSection = true;
                    break;
                case SECTION_LIMITS:
                    readLimitsSection(src, pos, sectionLength, engine);
                    limitsSection = true;
                    break;
                case SECTION_ORDER_EVENT_RING:
                    if (!limitsSection) {
                        throw new IllegalStateException("balance snapshot ORDER_EVENT_RING section (14) without a LIMITS "
                                + "section (13)");
                    }
                    readOrderEventRingSection(src, pos, sectionLength, engine);
                    ringSection = true;
                    break;
                case SECTION_FEED_HALTS:
                    readSources(engine, src, pos, sectionEnd, SECTION_FEED_HALTS);
                    haltsSection = true;
                    break;
                default:
                    throw new IllegalStateException("balance snapshot section id " + id
                            + " is not known to this build (layout page sections 2..8 land with their slices)");
            }
            pos = sectionEnd;
            previousId = id;
        }
        // (review 2 FIX-B): section 10 is mandatory once a CoreConfig is recorded and refused without one
        final boolean configured = engine.configured();
        if (configured && !feedSection) {
            throw new IllegalStateException("balance snapshot of a behaviour-" + engine.coreConfig().behaviorVersion()
                    + " core has no FEED_STATE section (10)");
        }
        if (!configured && feedSection) {
            throw new IllegalStateException("balance snapshot without a CoreConfig carries a FEED_STATE section (10)");
        }
        // Section 11 exactly as section 10
        if (configured && !linkSection) {
            throw new IllegalStateException("balance snapshot of a behaviour-" + engine.coreConfig().behaviorVersion()
                    + " core has no ME_LINK section (11)");
        }
        if (!configured && linkSection) {
            throw new IllegalStateException("balance snapshot without a CoreConfig carries an ME_LINK section (11)");
        }
        // Section 12 exactly as section 10
        if (configured && !haltsSection) {
            throw new IllegalStateException("balance snapshot of a behaviour-" + engine.coreConfig().behaviorVersion()
                    + " core has no FEED_HALTS section (12)");
        }
        if (!configured && haltsSection) {
            throw new IllegalStateException("balance snapshot without a CoreConfig carries a FEED_HALTS section (12)");
        }
        // Sections 13 and 14 are mandatory on every behaviour: an image without them is not a v9 image
        if (!limitsSection) {
            throw new IllegalStateException("balance snapshot has no LIMITS section (13)");
        }
        if (!ringSection) {
            throw new IllegalStateException("balance snapshot has no ORDER_EVENT_RING section (14)");
        }
        engine.orders().rebuildDerived(); // The derived index and gauges, every behaviour
        return new Decoded(lastAppliedTradeId, consumePosition, journalSeq, lastLogTime, accounts, holds,
                sectionCount, pos - offset);
    }

    private static int readGatesSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        final int count = src.getInt(pos);
        pos += 4;
        if (count != engine.coreConfig().marketSlots() || limit - pos < count * 10) {
            throw new IllegalStateException("balance snapshot GATES section declares " + count + " gates");
        }
        engine.gate().reset();
        for (int i = 0; i < count; i++) {
            final int marketId = src.getInt(pos);
            pos += 4;
            final GateState state = GateState.fromCode(src.getByte(pos) & 0xFF);
            pos += 1;
            final GateReason reason = GateReason.fromCode(src.getByte(pos) & 0xFF);
            pos += 1;
            final int reasons = src.getInt(pos);
            pos += 4;
            if (marketId != i || !engine.gate().validMarket(marketId) || state == null || reason == null) {
                throw new IllegalStateException("balance snapshot GATES section: market " + marketId
                        + " state/reason bytes this build does not know");
            }
            engine.gate().restore(marketId, state, reason, reasons); // validated after section 8 (verifyRestoredInvariants)
        }
        return pos;
    }

    private static int readSessionsSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        final int count = src.getInt(pos);
        pos += 4;
        if (count < 0) {
            throw new IllegalStateException("balance snapshot SESSIONS section declares " + count + " sessions");
        }
        for (int i = 0; i < count; i++) {
            if (limit - pos < 8 + 4 + 4 + 8 + 8 + 2) {
                throw new IllegalStateException("balance snapshot SESSIONS section truncated at session " + i);
            }
            final long sessionId = src.getLong(pos);
            pos += 8;
            final boolean registered = src.getByte(pos) != 0;
            pos += 1;
            final boolean resumable = src.getByte(pos) != 0;
            pos += 1;
            final int readerKind = src.getByte(pos) & 0xFF;
            pos += 1;
            pos += 1; // reserved
            final int channelMask = src.getInt(pos);
            pos += 4;
            final long identity = src.getLong(pos);
            pos += 8;
            final long sourceEpoch = src.getLong(pos);
            pos += 8;
            final int principalLength = src.getShort(pos) & 0xFFFF;
            pos += 2;
            if (limit - pos < principalLength) {
                throw new IllegalStateException("balance snapshot SESSIONS section: principal runs past the section");
            }
            final byte[] principal = new byte[principalLength];
            src.getBytes(pos, principal);
            pos += principalLength;
            engine.sessions().restore(sessionId, principal, registered, channelMask, resumable, readerKind, identity, sourceEpoch);
        }
        return pos;
    }

    /** @return {accounts, holds, endPosition} */
    private static int[] readAccountsSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        final int numAccounts = src.getInt(pos);
        pos += 4;
        int holdTotal = 0;
        for (int i = 0; i < numAccounts; i++) {
            if (limit - pos < 8 + 4) {
                throw new IllegalStateException("balance snapshot ACCOUNTS section truncated at account " + i);
            }
            final long userId = src.getLong(pos);
            pos += 8;
            final Account account = engine.getOrCreateAccount(userId);
            final int numAssets = src.getInt(pos);
            pos += 4;
            if (numAssets != engine.coreConfig().assetCount() || limit - pos < numAssets * 16 + 4) {
                throw new IllegalStateException("balance snapshot ACCOUNTS section: account " + userId
                        + " declares " + numAssets + " assets");
            }
            for (int a = 0; a < numAssets; a++) {
                final long available = src.getLong(pos);
                pos += 8;
                final long locked = src.getLong(pos);
                pos += 8;
                account.restoreBalance(a, available, locked);
            }
            final int numHolds = src.getInt(pos);
            pos += 4;
            if (numHolds < 0 || limit - pos < (long) numHolds * HOLD_BYTES) {
                throw new IllegalStateException("balance snapshot ACCOUNTS section: account " + userId
                        + " declares " + numHolds + " holds");
            }
            for (int h = 0; h < numHolds; h++) {
                final long orderId = src.getLong(pos);
                pos += 8;
                final int assetId = src.getInt(pos);
                pos += 4;
                final long remaining = src.getLong(pos);
                pos += 8;
                if (!engine.coreConfig().validAsset(assetId)) {
                    throw new IllegalStateException("balance snapshot ACCOUNTS hold asset " + assetId + " outside catalog");
                }
                account.restoreHold(orderId, assetId, remaining);
            }
            holdTotal += numHolds;
        }
        return new int[] {numAccounts, holdTotal, pos};
    }
}
