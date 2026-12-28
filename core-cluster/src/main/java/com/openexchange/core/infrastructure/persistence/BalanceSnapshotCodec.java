// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.LongWork;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.feed.FeedState;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.AccountLock;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.MarketRisk;
import com.openexchange.core.application.engine.order.ReferencePrice;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.OrderEventRing;
import com.openexchange.core.application.engine.order.RequestTable;
import com.openexchange.core.application.engine.order.UserRisk;
import com.openexchange.core.application.engine.session.SessionAuthority;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.HaltedBy;
import com.openexchange.cluster.SnapshotLayouts;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

/**
 * Pure serialize / deserialize of the core's replicated state to and from a byte buffer, with NO Aeron
 * dependency. An infrastructure adapter: it reads the {@link Account} aggregates through their public
 * accessors and writes bytes; the domain never knows about serialization.
 *
 * <p><b>LAYOUTS.</b> The payload starts with a layout tag. {@link #LAYOUTS} is the set this build carries and it
 * refuses every other tag by name. The layout it WRITES is the one the engine's recorded behaviour version maps to,
 * never a property of the jar, so members running different builds at one log position write identical bytes. An image
 * whose tag is not the one its own recorded behaviour writes is refused.</p>
 *
 * <p><b>PAYLOAD v12.</b> A header of fixed scalars, then sections in the order of {@link #SECTIONS}: every section is
 * one row of that table with its own writer and reader, so a new one is a new row, with the next free id, at the end.
 * An image holds exactly the sections its state calls for, in table order; a missing, unknown or misplaced one is
 * refused. The catalog is first because its asset count fixes the account width and its market count + 1 the risk and
 * gate widths.</p>
 * <pre>
 *   [layoutTag          : long]   // LAYOUT_V12_TAG (-12)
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
 *   repeat sectionCount, in table order:
 *     [sectionId : short][sectionLength : int][payload : sectionLength bytes]
 * </pre>
 * Section 1 ACCOUNTS: {@code [numAccounts:int]} then per account {@code userId:long, numAssets:int,
 * (available:long, locked:long) x numAssets, numHolds:int, (orderId:long, assetId:int, remaining:long) x numHolds}. Sections 0, 10 to 12,
 * 16 to 19 are written once a CoreConfig is recorded and are mandatory then (an image taken before the genesis CoreConfig has
 * none of them); every other section is on every image.
 *
 * <p>The engine scalars are written first, so the consume position and the journal sequence are restored
 * <em>atomically</em> with the balances they produced: recovery has no skew between "which trades are
 * reflected" and "the balances that reflect them".</p>
 *
 * <p><b>No legacy read paths.</b> Every earlier layout is refused, not decoded: every silent "it looked like an old
 * layout" restore is a way to serve a ledger nobody verified. The payload travels inside the kit
 * {@code SnapshotEnvelope} (magic, length, CRC32C); this codec neither writes nor checks the envelope, the service
 * does.</p>
 *
 * <p><b>CANONICAL ORDER (load-bearing).</b> Accounts are written in ascending {@code userId} and each
 * account's holds in ascending {@code orderId}, so the bytes are a function of the engine's STATE and not
 * of the history that produced it. Comparing snapshots is how a bundle replay is verified, and a false
 * divergence alarm on the money path is worse than no check at all.</p>
 *
 * <p>All scalars use the buffer's native byte order (Agrona default).</p>
 */
public final class BalanceSnapshotCodec {

    /** The tag of the only layout this build writes and reads. */
    public static final long LAYOUT_V12_TAG = -12L;

    /** The recorded CoreConfig: versions, genesis, wire ceiling, markets and assets. Read first: it fixes the widths. */
    public static final short SECTION_CATALOG = 0;
    public static final short SECTION_ACCOUNTS = 1;
    public static final short SECTION_ORDERS = 2;
    public static final short SECTION_USER_RISK = 3;
    public static final short SECTION_MARKET_STATE = 4;
    public static final short SECTION_GATES = 5;
    public static final short SECTION_REQUEST_IDS = 6;
    /** Live session authorities (K6): replicated-derived, so a restored member agrees with its peers. */
    public static final short SECTION_SESSIONS = 9;
    /**
     * The feed state ({@code FeedState}), exactly {@link FeedState#SNAPSHOT_BYTES} bytes. Written
     * iff a CoreConfig is recorded, and mandatory then; an image without one that carries it is refused.
     * Presence is tracked by the codec, because an absent section and a present all-zero one restore the same state.
     */
    public static final short SECTION_FEED_STATE = 10;
    /**
     * The ME link (head 16 B: meLedgerSize, backlogCount, capacityHigh, reserved; then 60 B per release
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
     * The limits record ({@code CoreLimits}): version, orderRequestTtlMs, moneyRequestTtlMs, orderEventRingCapacity,
     * maxRememberedRequests, maxUsers, maxOpenOrders; exactly {@link #LIMITS_BYTES} bytes. Mandatory, every behaviour.
     */
    public static final short SECTION_LIMITS = 13;
    /**
     * The order-event replay ring: head {@code capacity:int, firstSeq:long, count:int}, then {@code count} packed
     * OrderEvent bodies in ascending eventSeq. Mandatory, every behaviour. The capacity equals section 13's, the
     * records end at the image's eventSeq, and every record carries its own eventSeq; anything else is refused.
     */
    public static final short SECTION_ORDER_EVENT_RING = 14;
    /**
     * The newest leadership term event applied: its log position and the leader's build as an app version. A member
     * restored in mid-term never sees that event again, and a repeat of it must change nothing.
     */
    public static final short SECTION_LEADERSHIP_TERM = 15;
    public static final int LEADERSHIP_TERM_BYTES = 8 + 4;
    /**
     * The genesis time, the skipped order id ranges, the open start checks and the CORE_BEHIND record
     * ({@code StartCheck#write}). Written iff a CoreConfig is recorded and mandatory then, refused without one.
     */
    public static final short SECTION_START_CHECK = 16;
    /**
     * Since when no forwarder or no bridge is registered, in cluster time; 0 while both are. Written iff a CoreConfig is
     * recorded and mandatory then, refused without one. It has to agree with section 9 and with the global gate.
     */
    public static final short SECTION_NO_MATCHING = 17;
    public static final int NO_MATCHING_BYTES = 8;
    /**
     * The hold and the seal of the exchange ({@code ExchangeHold#write}), a fixed length. Written iff a CoreConfig is
     * recorded and mandatory then, refused without one.
     */
    public static final short SECTION_EXCHANGE_HOLD = 18;
    /**
     * The locks of accounts: {@code count:int}, then per account that ever had one, ascending by user, {@code userId:long,
     * version:int (uint32), requestIdHigh:long, requestIdLow:long, withdrawals:byte, newOrders:byte, reason:byte}. Written iff a
     * CoreConfig is recorded and mandatory then, refused without one.
     */
    public static final short SECTION_ACCOUNT_LOCKS = 19;
    public static final int ACCOUNT_LOCK_BYTES = 8 + 4 + 8 + 8 + 1 + 1 + 1;
    public static final int LIMITS_BYTES = 8 + 8 + 8 + 4 + 4 + 4 + 4;
    public static final int ORDER_EVENT_RING_HEAD_BYTES = 4 + 8 + 4;
    /** Section 11 head and entry sizes. */
    public static final int ME_LINK_HEAD_BYTES = 16;
    public static final int ME_LINK_ENTRY_BYTES = 60;
    /** Section 1 hold record: orderId, assetId, remaining. */
    public static final int HOLD_BYTES = 8 + 4 + 8;

    /** The header's cluster time unit byte: the unit every time field of the image is in. */
    public static final byte UNIT_MILLISECONDS = 1;
    public static final byte UNIT_MICROSECONDS = 2;
    /** The offset of the unit byte in the payload: the tag, seven scalars, the flags byte. */
    public static final int UNIT_OFFSET = 8 + 7 * 8 + 1;

    private static final int FLAG_JOURNAL_ENABLED = 1;
    private static final int KNOWN_FLAGS = FLAG_JOURNAL_ENABLED;
    private static final int SECTION_HEADER = 2 + 4;

    /** The behaviour a genesis of this build records at the earliest; a pre-genesis image is written in its layout. */
    private static final long PRE_GENESIS_BEHAVIOR = com.openexchange.core.application.engine.config.BehaviourTable.CURRENT
            .oldest().behaviour();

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

    public static final SnapshotLayouts<Layout> LAYOUTS = SnapshotLayouts.<Layout>of("balance snapshot")
            .current(12, LAYOUT_V12_TAG, PRE_GENESIS_BEHAVIOR, new BalanceLayout(LAYOUT_V12_TAG))
            .build();

    @FunctionalInterface
    private interface SectionWriter {
        /** Write the section, header included, at {@code start}; returns its end. */
        int write(CoreEngine engine, MutableDirectBuffer dst, int start);
    }

    @FunctionalInterface
    private interface SectionReader {
        /** Decode the body in {@code [start, limit)}; returns where it ended, which must be {@code limit}. */
        int read(DirectBuffer src, int start, int limit, CoreEngine engine);
    }

    /** @param withConfig on the image exactly when a CoreConfig is recorded; else on every image */
    private record Section(short id, String name, boolean withConfig, SectionWriter writer, SectionReader reader) {
    }

    /** The v12 sections in image order. A new section is a new row at the end, with the next free id. */
    private static final Section[] SECTIONS = {
        new Section(SECTION_CATALOG, "CORE_CONFIG", true,
                BalanceSnapshotCodec::writeCoreConfigSection, BalanceSnapshotCodec::readCoreConfigSection),
        new Section(SECTION_ACCOUNTS, "ACCOUNTS", false,
                BalanceSnapshotCodec::writeAccountsSection, BalanceSnapshotCodec::readAccountsSection),
        new Section(SECTION_ORDERS, "ORDERS", false,
                BalanceSnapshotCodec::writeOrdersSection, BalanceSnapshotCodec::readOrdersSection),
        new Section(SECTION_USER_RISK, "USER_RISK", false,
                BalanceSnapshotCodec::writeUserRiskSection, BalanceSnapshotCodec::readUserRiskSection),
        new Section(SECTION_MARKET_STATE, "MARKET_STATE", false,
                BalanceSnapshotCodec::writeMarketStateSection, BalanceSnapshotCodec::readMarketStateSection),
        new Section(SECTION_GATES, "GATES", false,
                BalanceSnapshotCodec::writeGatesSection, BalanceSnapshotCodec::readGatesSection),
        new Section(SECTION_REQUEST_IDS, "REQUEST_IDS", false,
                BalanceSnapshotCodec::writeRequestsSection, BalanceSnapshotCodec::readRequestsSection),
        new Section(SECTION_SESSIONS, "SESSIONS", false,
                BalanceSnapshotCodec::writeSessionsSection, BalanceSnapshotCodec::readSessionsSection),
        new Section(SECTION_FEED_STATE, "FEED_STATE", true,
                BalanceSnapshotCodec::writeFeedStateSection, wholeBody(BalanceSnapshotCodec::readFeedStateSection)),
        new Section(SECTION_ME_LINK, "ME_LINK", true,
                BalanceSnapshotCodec::writeMeLinkSection, wholeBody(BalanceSnapshotCodec::readMeLinkSection)),
        new Section(SECTION_FEED_HALTS, "FEED_HALTS", true,
                BalanceSnapshotCodec::writeFeedHaltsSection, wholeBody((src, start, length, engine) ->
                        engine.feed().readHaltSection(src, start, length, SECTION_FEED_HALTS))),
        new Section(SECTION_LIMITS, "LIMITS", false,
                BalanceSnapshotCodec::writeLimitsSection, wholeBody(BalanceSnapshotCodec::readLimitsSection)),
        new Section(SECTION_ORDER_EVENT_RING, "ORDER_EVENT_RING", false,
                BalanceSnapshotCodec::writeOrderEventRingSection,
                wholeBody(BalanceSnapshotCodec::readOrderEventRingSection)),
        new Section(SECTION_LEADERSHIP_TERM, "LEADERSHIP_TERM", false,
                BalanceSnapshotCodec::writeLeadershipTermSection,
                wholeBody(BalanceSnapshotCodec::readLeadershipTermSection)),
        new Section(SECTION_START_CHECK, "START_CHECK", true,
                BalanceSnapshotCodec::writeStartCheckSection, wholeBody((src, start, length, engine) ->
                        engine.startCheck().read(src, start, length))),
        new Section(SECTION_NO_MATCHING, "NO_MATCHING", true,
                BalanceSnapshotCodec::writeNoMatchingSection, wholeBody(BalanceSnapshotCodec::readNoMatchingSection)),
        new Section(SECTION_EXCHANGE_HOLD, "EXCHANGE_HOLD", true,
                BalanceSnapshotCodec::writeExchangeHoldSection, wholeBody((src, start, length, engine) ->
                        engine.hold().read(src, start, length))),
        new Section(SECTION_ACCOUNT_LOCKS, "ACCOUNT_LOCKS", true,
                BalanceSnapshotCodec::writeAccountLocksSection, wholeBody(BalanceSnapshotCodec::readAccountLocksSection)),
    };

    @FunctionalInterface
    private interface LengthCheckedReader {
        void read(DirectBuffer src, int start, int length, CoreEngine engine);
    }

    /** A reader that checks the length of its body itself. */
    private static SectionReader wholeBody(final LengthCheckedReader reader) {
        return (src, start, limit, engine) -> {
            reader.read(src, start, limit - start, engine);
            return limit;
        };
    }

    /** The section rows an image of a core with or without a recorded CoreConfig holds. */
    private static int sectionCount(final boolean configured) {
        int n = 0;
        for (final Section section : SECTIONS) {
            if (configured || !section.withConfig()) {
                n++;
            }
        }
        return n;
    }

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
                : PRE_GENESIS_BEHAVIOR;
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
     * The cluster time unit a payload's header names, without decoding the image (a self-check binds its scratch
     * engine to it). A payload too short for the header, of another layout, or with a byte that is not a unit is
     * refused by name.
     */
    public static java.util.concurrent.TimeUnit payloadUnit(final DirectBuffer src, final int offset, final int length) {
        if (length < UNIT_OFFSET + 1) {
            throw new IllegalStateException("balance snapshot payload too short for its cluster time unit: " + length);
        }
        final long tag = src.getLong(offset);
        if (tag != LAYOUT_V12_TAG) {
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

        final boolean configured = engine.configured();
        dst.putInt(pos[0], sectionCount(configured));
        pos[0] += 4;
        for (final Section section : SECTIONS) {
            if (configured || !section.withConfig()) {
                pos[0] = section.writer().write(engine, dst, pos[0]);
            }
        }

        return pos[0] - offset;
    }

    /** Section 15: the newest leadership term event. */
    private static int writeLeadershipTermSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        dst.putShort(start, SECTION_LEADERSHIP_TERM);
        dst.putInt(start + 2, LEADERSHIP_TERM_BYTES);
        dst.putLong(start + SECTION_HEADER, engine.coreConfig().termLogPosition());
        dst.putInt(start + SECTION_HEADER + 8, engine.coreConfig().termAppVersion());
        return start + SECTION_HEADER + LEADERSHIP_TERM_BYTES;
    }

    private static void readLeadershipTermSection(DirectBuffer src, int start, int length, CoreEngine engine) {
        if (length != LEADERSHIP_TERM_BYTES) {
            throw new IllegalStateException("balance snapshot LEADERSHIP_TERM section is " + length + " bytes, not "
                    + LEADERSHIP_TERM_BYTES);
        }
        engine.coreConfig().restoreLeadershipTerm(src.getLong(start), src.getInt(start + 8));
    }

    /** Section 18: the hold and the seal of the exchange. */
    private static int writeExchangeHoldSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        dst.putShort(start, SECTION_EXCHANGE_HOLD);
        dst.putInt(start + 2, com.openexchange.core.application.engine.hold.ExchangeHold.IMAGE_BYTES);
        return engine.hold().write(dst, start + SECTION_HEADER);
    }

    /** Section 19: the locks of accounts. */
    private static int writeAccountLocksSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        dst.putShort(start, SECTION_ACCOUNT_LOCKS);
        dst.putInt(start + 2, 4 + engine.accountLockCount() * ACCOUNT_LOCK_BYTES);
        dst.putInt(start + SECTION_HEADER, engine.accountLockCount());
        final int[] pos = {start + SECTION_HEADER + 4};
        engine.forEachAccountLock(account -> {
            LongWork.step();
            final AccountLock lock = account.lock();
            dst.putLong(pos[0], account.userId());
            dst.putInt(pos[0] + 8, (int) lock.version());
            dst.putLong(pos[0] + 12, lock.requestIdHigh());
            dst.putLong(pos[0] + 20, lock.requestIdLow());
            dst.putByte(pos[0] + 28, (byte) (lock.withdrawals() ? 1 : 0));
            dst.putByte(pos[0] + 29, (byte) (lock.newOrders() ? 1 : 0));
            dst.putByte(pos[0] + 30, (byte) lock.reason());
            pos[0] += ACCOUNT_LOCK_BYTES;
        });
        return pos[0];
    }

    private static void readAccountLocksSection(DirectBuffer src, int start, int length, CoreEngine engine) {
        final int count = length < 4 ? -1 : src.getInt(start);
        if (count < 0 || length != 4L + (long) count * ACCOUNT_LOCK_BYTES) {
            throw new IllegalStateException("balance snapshot ACCOUNT_LOCKS section is " + length + " bytes with count " + count);
        }
        long last = 0L;
        for (int i = 0, pos = start + 4; i < count; i++, pos += ACCOUNT_LOCK_BYTES) {
            LongWork.step();
            final long userId = src.getLong(pos);
            final Account account = engine.account(userId);
            final long version = src.getInt(pos + 8) & 0xFFFF_FFFFL;
            final long high = src.getLong(pos + 12), low = src.getLong(pos + 20);
            final int withdrawals = src.getByte(pos + 28), newOrders = src.getByte(pos + 29), reason = src.getByte(pos + 30);
            if (account == null || (i > 0 && userId <= last) || version == 0
                    || !AccountLock.valid(high, low, withdrawals, newOrders, reason)) {
                throw new IllegalStateException("balance snapshot ACCOUNT_LOCKS section: entry " + i + " is no lock (user " + userId
                        + (account == null ? " without an account" : "") + ", version " + version + ", withdrawals " + withdrawals
                        + ", newOrders " + newOrders + ", reason " + reason + ")");
            }
            engine.putAccountLock(account, new AccountLock(version, high, low, withdrawals == 1, newOrders == 1, reason));
            last = userId;
        }
    }

    /** Section 16: the start check. */
    private static int writeStartCheckSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        dst.putShort(start, SECTION_START_CHECK);
        dst.putInt(start + 2, engine.startCheck().imageLength());
        return engine.startCheck().write(dst, start + SECTION_HEADER);
    }

    /** Section 17: since when nothing matches. */
    private static int writeNoMatchingSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        dst.putShort(start, SECTION_NO_MATCHING);
        dst.putInt(start + 2, NO_MATCHING_BYTES);
        dst.putLong(start + SECTION_HEADER, engine.noMatchingSince());
        return start + SECTION_HEADER + NO_MATCHING_BYTES;
    }

    private static void readNoMatchingSection(DirectBuffer src, int start, int length, CoreEngine engine) {
        if (length != NO_MATCHING_BYTES) {
            throw new IllegalStateException("balance snapshot NO_MATCHING section is " + length + " bytes, not "
                    + NO_MATCHING_BYTES);
        }
        engine.restoreNoMatchingSince(src.getLong(start));
    }

    /** Section 13: the limits record. */
    private static int writeLimitsSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        int p = start;
        dst.putShort(p, SECTION_LIMITS); p += 2;
        dst.putInt(p, LIMITS_BYTES); p += 4;
        dst.putLong(p, engine.limits().version()); p += 8;
        dst.putLong(p, engine.limits().orderRequestTtlMs()); p += 8;
        dst.putLong(p, engine.limits().moneyRequestTtlMs()); p += 8;
        dst.putInt(p, engine.limits().orderEventRingCapacity()); p += 4;
        dst.putInt(p, engine.limits().maxRememberedRequests()); p += 4;
        dst.putInt(p, engine.limits().maxUsers()); p += 4;
        dst.putInt(p, engine.limits().maxOpenOrders()); p += 4;
        return p;
    }

    private static void readLimitsSection(DirectBuffer src, int start, int length, CoreEngine engine) {
        if (length != LIMITS_BYTES) {
            throw new IllegalStateException("balance snapshot LIMITS section is " + length + " bytes, not " + LIMITS_BYTES);
        }
        final long version = src.getLong(start);
        final long orderTtl = src.getLong(start + 8);
        final long moneyTtl = src.getLong(start + 16);
        final int ring = src.getInt(start + 24);
        final int remembered = src.getInt(start + 28);
        final int users = src.getInt(start + 32);
        final int openOrders = src.getInt(start + 36);
        if (!com.openexchange.core.application.engine.config.CoreLimits.restorable(version, orderTtl, moneyTtl, ring, remembered,
                users, openOrders)) {
            throw new IllegalStateException("balance snapshot LIMITS section: version " + version + " orderRequestTtlMs " + orderTtl
                    + " moneyRequestTtlMs " + moneyTtl + " orderEventRingCapacity " + ring
                    + " maxRememberedRequests " + remembered + " maxUsers " + users + " maxOpenOrders " + openOrders);
        }
        engine.restoreLimits(version, orderTtl, moneyTtl, ring, remembered, users, openOrders);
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
            LongWork.step();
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
        engine.orders().orders().forEachByOrderId(o -> {
            LongWork.step();
            pos[0] = writeOrder(dst, pos[0], o);
        });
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
                o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow,
                o.protectionPrice};
        for (final long v : longs) {
            dst.putLong(p, v);
            p += 8;
        }
        dst.putInt(p, o.marketId); p += 4;
        dst.putInt(p, o.flags); p += 4;
        dst.putInt(p, o.holdAssetId); p += 4;
        dst.putInt(p, o.attempt); p += 4;
        dst.putInt(p, o.mintBehaviour); p += 4;
        dst.putShort(p, (short) o.stateFlags); p += 2;
        dst.putByte(p, o.side); p += 1;
        dst.putByte(p, o.orderType); p += 1;
        dst.putByte(p, o.timeInForce); p += 1;
        dst.putByte(p, o.status); p += 1;
        dst.putByte(p, o.rejectReason); p += 1;
        dst.putByte(p, o.pendingKind); p += 1;
        dst.putByte(p, o.lastKind); p += 1;
        return p;
    }

    private static int readOrder(DirectBuffer src, int p, CoreOrder o) {
        final long[] longs = new long[38];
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
        o.protectionPrice = longs[37];
        o.marketId = src.getInt(p); p += 4;
        o.flags = src.getInt(p); p += 4;
        o.holdAssetId = src.getInt(p); p += 4;
        o.attempt = src.getInt(p); p += 4;
        o.mintBehaviour = src.getInt(p); p += 4;
        o.stateFlags = src.getShort(p) & 0xFFFF; p += 2;
        o.side = src.getByte(p); p += 1;
        o.orderType = src.getByte(p); p += 1;
        o.timeInForce = src.getByte(p); p += 1;
        o.status = src.getByte(p); p += 1;
        o.rejectReason = src.getByte(p); p += 1;
        o.pendingKind = src.getByte(p); p += 1;
        o.lastKind = src.getByte(p); p += 1;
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
            LongWork.step();
            dst.putLong(pos[0], u.userId); pos[0] += 8;
            dst.putLong(pos[0], u.secBucket); pos[0] += 8;
            dst.putInt(pos[0], u.secCount); pos[0] += 4;
            dst.putLong(pos[0], u.minBucket); pos[0] += 8;
            dst.putInt(pos[0], u.minCount); pos[0] += 4;
            for (int m = 0; m < engine.coreConfig().marketSlots(); m++) {
                dst.putLong(pos[0], u.position(m)); pos[0] += 8;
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
            dst.putByte(p, (byte) m.haltedBy.code()); p += 1;
            dst.putByte(p, (byte) (m.stopsWait ? 1 : 0)); p += 1;
            dst.putLong(p, m.stopsWaitTradeId); p += 8;
            dst.putLong(p, m.lastTradeTime); p += 8;
            m.reference.write(dst, p); p += ReferencePrice.SNAPSHOT_BYTES;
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
            LongWork.step();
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
            LongWork.step();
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
            LongWork.step();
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
                u.setPosition(m, src.getLong(pos)); pos += 8;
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
            final int haltedBy = src.getByte(pos) & 0xFF; pos += 1;
            if (haltedBy != HaltedBy.NONE.code() && haltedBy != HaltedBy.OPERATOR.code()) { // nothing sets AUTOMATIC yet
                throw new IllegalStateException("balance snapshot MARKET_STATE section: market " + id + " haltedBy " + haltedBy);
            }
            m.haltedBy = HaltedBy.fromCode(haltedBy);
            final byte stopsWait = src.getByte(pos); pos += 1;
            if (stopsWait != 0 && stopsWait != 1) {
                throw new IllegalStateException("balance snapshot MARKET_STATE section: market " + id + " stopsWait " + stopsWait);
            }
            m.stopsWait = stopsWait == 1;
            m.stopsWaitTradeId = src.getLong(pos); pos += 8;
            m.lastTradeTime = src.getLong(pos); pos += 8;
            if (m.lastTradeTime < 0 || m.lastTradeTime > engine.getLastLogTime() || (m.lastTradeId == 0 && m.lastTradeTime != 0)) {
                throw new IllegalStateException("balance snapshot MARKET_STATE section: market " + id + " last trade "
                        + m.lastTradeId + " at " + m.lastTradeTime);
            }
            final String reference = m.reference.read(src, pos, engine.coreConfig().market(id), m.lastTradeId,
                    engine.getLastLogTime(), engine.clusterTime());
            pos += ReferencePrice.SNAPSHOT_BYTES;
            if (reference != null) {
                throw new IllegalStateException("balance snapshot MARKET_STATE section: market " + id + " reference price: "
                        + reference);
            }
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
            LongWork.step();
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
     * Section 5: the order-entry gate, marketId 0 (global) .. MARKETS,
     * {marketId:int, state:u8, reason:u8, reasons:u32}.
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
     * Section 10 FEED_STATE: the 116-byte head, native order, reserved bytes zero, its last fields
     * {@code duplicateMismatchCount i64 @92}, {@code lastDuplicateMismatchSeq i64 @100} and
     * {@code lastDuplicateMismatchIdentity i64 @108}; then
     * {@code freshDigest i64 @116}, {@code digestCount u32 @124} ({@code = min(cursor, DIGEST_WINDOW)}) and the digests of
     * journalSeq {@code (cursor - digestCount, cursor]} in order, 8 bytes each.
     */
    private static int writeFeedStateSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final FeedState f = engine.feed();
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
        dst.putLong(body + 92, f.duplicateMismatchCount());
        dst.putLong(body + 100, f.lastDuplicateMismatchSeq());
        dst.putLong(body + 108, f.lastDuplicateMismatchIdentity());
        dst.putLong(body + FeedState.SNAPSHOT_BYTES, f.freshDigest());
        dst.putInt(body + FeedState.SNAPSHOT_BYTES + 8, count);
        final long c = f.lastAppliedJournalSeq();
        int q = body + FeedState.DIGEST_HEAD_BYTES;
        for (long seq = c - count + 1; seq <= c; seq++) {
            dst.putLong(q, f.digestAt(seq));
            q += 8;
        }
        return q;
    }

    private static void readFeedStateSection(DirectBuffer src, int start, int length, CoreEngine engine) {
        if (length < FeedState.DIGEST_HEAD_BYTES) {
            throw new IllegalStateException("balance snapshot FEED_STATE section is " + length + " bytes, below its "
                    + FeedState.DIGEST_HEAD_BYTES + "-byte head");
        }
        final long cursor = src.getLong(start + 8);
        final int count = src.getInt(start + FeedState.SNAPSHOT_BYTES + 8);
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
        engine.feed().restore(src.getLong(start), src.getLong(start + 8), reason, src.getLong(start + 20), src.getLong(start + 28),
                src.getLong(start + 36), src.getLong(start + 44), src.getLong(start + 52), src.getLong(start + 60),
                src.getLong(start + 68), src.getInt(start + 76) & 0xFFFFFFFFL, src.getInt(start + 80) & 0xFFFFFFFFL,
                src.getInt(start + 84) & 0xFFFFFFFFL, src.getShort(start + 88) & 0xFFFF);
        final long[] window = new long[count];
        for (int i = 0; i < count; i++) {
            window[i] = src.getLong(start + FeedState.DIGEST_HEAD_BYTES + 8 * i);
        }
        engine.feed().restoreDigests(src.getLong(start + FeedState.SNAPSHOT_BYTES), window);
        engine.feed().restoreDuplicateMismatch(src.getLong(start + 92), src.getLong(start + 100),
                src.getLong(start + 108));
    }

    /** Section 12 FEED_HALTS: the payload is the feed package's versioned layout. */
    private static int writeFeedHaltsSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final FeedState f = engine.feed();
        int p = start;
        dst.putShort(p, SECTION_FEED_HALTS); p += 2;
        dst.putInt(p, f.haltSectionLength()); p += 4;
        return f.writeHaltSection(dst, p);
    }

    /** Section 11 ME_LINK, native byte order; reserved bytes 0. */
    private static int writeMeLinkSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final OrderEngine oe = engine.orders();
        final int count = oe.backlog().size();
        int p = start;
        dst.putShort(p, SECTION_ME_LINK); p += 2;
        dst.putInt(p, ME_LINK_HEAD_BYTES + ME_LINK_ENTRY_BYTES * count); p += 4;
        dst.putLong(p, oe.meLedgerSize());
        dst.putInt(p + 8, count);
        dst.putByte(p + 12, (byte) (oe.capacityHigh() ? 1 : 0));
        dst.putByte(p + 13, (byte) 0);
        dst.putShort(p + 14, (short) 0);
        final int[] q = {p + ME_LINK_HEAD_BYTES};
        oe.backlog().forEachByOrderId(e -> {
            LongWork.step();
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
            dst.putInt(b + 56, e.mintBehaviour);
            q[0] = b + ME_LINK_ENTRY_BYTES;
        });
        return q[0];
    }

    /**
     * Section 11 read: the length rule and the byte-level ranges (reserved 0, capacityHigh 0..1, scope, stage and
     * orphanTries codes); the state invariants of rules 1-7 run in {@code verifyRestoredInvariants} after sections 0, 2,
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
            LongWork.step();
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
            e.mintBehaviour = src.getInt(b + 56);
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
     * Section 0 CORE_CONFIG: configVersion, behaviorVersion, genesisId, maxWireVersion, then markets and
     * assets ascending by id, fixed-size rows.
     */
    private static int writeCoreConfigSection(CoreEngine engine, MutableDirectBuffer dst, int start) {
        final com.openexchange.core.domain.commands.CoreConfigCommand c = engine.coreConfig().recorded();
        int p = start;
        dst.putShort(p, SECTION_CATALOG); p += 2;
        final int lengthSlot = p; p += 4;
        final int bodyStart = p;
        dst.putLong(p, c.configVersion); p += 8;
        dst.putLong(p, c.behaviorVersion); p += 8;
        dst.putLong(p, c.genesisId); p += 8;
        dst.putLong(p, c.maxWireVersion); p += 8;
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
        if (!engine.coreConfig().table().runs(behavior)) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG records behaviour " + behavior
                    + "; this build runs only " + java.util.Arrays.toString(engine.coreConfig().table().behaviours()));
        }
        c.genesisId = src.getLong(pos); pos += 8;
        c.maxWireVersion = src.getLong(pos); pos += 8;
        // The same rule as a CoreConfig command: a recorded ceiling outside the range is not a state any log produces
        final String wire = com.openexchange.cluster.WireCeiling.invalidReason(c.maxWireVersion,
                com.openexchange.core.application.engine.config.CoreConfigStateMachine.MIN_MAX_WIRE_VERSION);
        if (wire != null) {
            throw new IllegalStateException("balance snapshot CORE_CONFIG: " + wire);
        }
        final int nm = src.getInt(pos); pos += 4;
        if (nm < 0 || nm > CoreConfigStateMachine.MAX_MARKETS || (long) nm * CORE_MARKET_BYTES > limit - pos - 4) {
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
            c.markets[i] = new com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef(id, symbol, base, quote, tick, min, max, lot);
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
        engine.restoreCoreConfig(c);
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
            dst.putByte(pos[0], (byte) (a.differs() ? 1 : 0));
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

    /** Offset of {@code journalSeq} in the payload: after the tag and two scalars (layout above). */
    public static final int JOURNAL_SEQ_OFFSET = 3 * 8;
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
     * {@link IllegalStateException}, a layout tag this build does not read , unknown flag bits,
     * a missing, unknown or misplaced section, a section whose declared length does not match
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
        // The count says whether the image holds a catalog; the catalog section, read first, then decides configured().
        final boolean configured = sectionCount == sectionCount(true);
        if (!configured && sectionCount != sectionCount(false)) {
            throw new IllegalStateException("balance snapshot holds " + sectionCount + " sections, not "
                    + sectionCount(true) + " (or " + sectionCount(false) + " before a CoreConfig)");
        }
        for (final Section section : SECTIONS) {
            if (!configured && section.withConfig()) {
                continue;
            }
            if (end - pos < SECTION_HEADER) {
                throw new IllegalStateException("balance snapshot section " + section.id() + " (" + section.name()
                        + ") header runs past the payload");
            }
            final int id = src.getShort(pos);
            pos += 2;
            final int sectionLength = src.getInt(pos);
            pos += 4;
            if (id != section.id()) {
                throw new IllegalStateException("balance snapshot section id " + id + " where " + section.id() + " ("
                        + section.name() + ") belongs");
            }
            if (sectionLength < 0 || sectionLength > end - pos) {
                throw new IllegalStateException("balance snapshot section " + id + " length " + sectionLength
                        + " runs past the payload (" + (end - pos) + " left)");
            }
            final int sectionEnd = pos + sectionLength;
            final int endPos = section.reader().read(src, pos, sectionEnd, engine);
            if (endPos != sectionEnd) {
                throw new IllegalStateException("balance snapshot " + section.name() + " section declares " + sectionLength
                        + " bytes but decodes " + (endPos - pos));
            }
            pos = sectionEnd;
        }
        final int accounts = engine.accountCount();
        final int[] holds = {0};
        LongWork.serve();
        engine.forEachAccountByUserId(account -> holds[0] += account.holdCount());
        LongWork.serve();
        engine.orders().rebuildDerived(); // The derived index and gauges, every behaviour
        return new Decoded(lastAppliedTradeId, consumePosition, journalSeq, lastLogTime, accounts, holds[0],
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
            engine.gate().restore(marketId, state, reason, reasons); // validated afterwards (verifyRestoredInvariants)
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
            LongWork.step();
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
            final int differs = src.getByte(pos) & 0xFF;
            pos += 1;
            if (differs > 1) {
                throw new IllegalStateException("balance snapshot SESSIONS section: differs byte " + differs + " at session " + i);
            }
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
            engine.sessions().restore(sessionId, principal, registered, channelMask, resumable, readerKind, identity, sourceEpoch,
                    differs == 1);
        }
        return pos;
    }

    private static int readAccountsSection(DirectBuffer src, int start, int limit, CoreEngine engine) {
        int pos = start;
        final int numAccounts = src.getInt(pos);
        pos += 4;
        for (int i = 0; i < numAccounts; i++) {
            LongWork.step();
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
        }
        return pos;
    }
}
