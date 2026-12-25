// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.domain.ReferencePriceRefusal;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.ReferencePriceConfigSetCommand;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

/**
 * The outside price of one market: its settings, the price in use, the sender the market follows and a far price that
 * waits for its confirmations. Replicated state, changed only by ReferencePrices and ReferencePriceConfigSet entries.
 * It is checked, stored and shown; no order, gate, stop or settlement reads it.
 *
 * <p>Every time and duration here is in the cluster's unit. The wire carries microseconds: with a coarser unit a price
 * time and a setting are floored and an age is rounded up. Whether the price is stale is a calculation from the log time
 * ({@link #live}), never an event, so every member and every restart says the same.</p>
 */
public final class ReferencePrice {

    public static final int MODE_OFF = 0;
    public static final int MODE_RECORD = 1;

    /** {@link #state}: nothing accepted since the market was switched on. */
    public static final int STATE_EMPTY = 0;
    /** {@link #state} and the wire: a price. */
    public static final int STATE_LIVE = 1;
    /** {@link #state} and the wire: the price service says it has no price. */
    public static final int STATE_NONE = 2;

    /** {@link #followed} while the market follows nobody: outside the int range of a sender's id. */
    public static final long NOBODY = Long.MIN_VALUE;

    public static final long MIN_AGE_US = 1_000_000L;
    public static final long MAX_AGE_US = 300_000_000L;
    public static final long MAX_SKEW_US = 60_000_000L;
    public static final int MAX_STEP_CONFIRM = 100;
    private static final long MAX_CONFIG_VERSION = 0xFFFF_FFFFL;

    /** 10 longs, 9 ints, 4 bytes, at the end of the market's snapshot record. */
    public static final int SNAPSHOT_BYTES = 8 * 10 + 4 * 9 + 4;

    // settings
    public long configVersion;
    public int mode = MODE_OFF;
    public int sourceId;
    public long maxAge;
    public long maxSkew;
    public int stepBps;
    /** How many entries in a row must confirm a price more than one step away. */
    public int stepConfirm;

    // the price in use
    public int state = STATE_EMPTY;
    public int sources;
    public long price;
    /** The service's own time of the last accepted entry, a NONE included; kept when the price goes stale. */
    public long priceTime;
    /** The last log time at which the price is live. */
    public long validUntil;
    /** The market's own last trade id when the price was accepted. */
    public long acceptedTradeId;
    /** The authenticated id of the sender the market follows, {@link #NOBODY} for none. */
    public long followed = NOBODY;

    // a price more than one step away, waiting; price 0 = none
    public long candidatePrice;
    public long candidateTime;
    /** Entries in a row that confirmed the candidate. */
    public int candidateCount;

    /**
     * The refusal of a settings record, or null when it is valid. In mode OFF each number may also be 0: switching off
     * needs no numbers. A field without a rule in this build must be 0.
     */
    static String invalid(final ReferencePriceConfigSetCommand c) {
        if (c.mode != MODE_OFF && c.mode != MODE_RECORD) {
            return "mode " + c.mode;
        }
        if (c.collarBps != 0 || c.required != 0 || c.haltBps != 0 || c.haltTrades != 0) {
            return "collarBps " + c.collarBps + " required " + c.required + " haltBps " + c.haltBps + " haltTrades "
                    + c.haltTrades + " (no rule yet, must be 0)";
        }
        return invalidNumbers(c.mode, c.sourceId, c.maxAgeUs, MIN_AGE_US, MAX_AGE_US, c.stepBps, c.stepConfirm, c.maxSkewUs,
                MAX_SKEW_US);
    }

    private static String invalidNumbers(final int mode, final int sourceId, final long maxAge, final long lowestAge,
                                         final long highestAge, final int stepBps, final int stepConfirm, final long maxSkew,
                                         final long highestSkew) {
        final boolean off = mode == MODE_OFF;
        if (sourceId < (off ? 0 : 1)) {
            return "sourceId " + sourceId;
        }
        if (!(off && maxAge == 0) && (maxAge < lowestAge || maxAge > highestAge)) {
            return "maxAge " + maxAge;
        }
        if (!(off && stepBps == 0) && (stepBps < 1 || stepBps > MarketRisk.MAX_BPS)) {
            return "stepBps " + stepBps;
        }
        if (!(off && stepConfirm == 0) && (stepConfirm < 1 || stepConfirm > MAX_STEP_CONFIRM)) {
            return "stepConfirm " + stepConfirm;
        }
        return maxSkew < 0 || maxSkew > highestSkew ? "maxSkew " + maxSkew : null;
    }

    /** Microseconds of the wire in cluster units, floored. */
    private static long units(final long micros, final ClusterTime time) {
        return Math.floorDiv(micros, time.toMicros(1L));
    }

    boolean sameConfig(final ReferencePriceConfigSetCommand c, final ClusterTime time) {
        return mode == c.mode && sourceId == c.sourceId && maxAge == units(c.maxAgeUs, time) && stepBps == c.stepBps
                && stepConfirm == c.stepConfirm && maxSkew == units(c.maxSkewUs, time);
    }

    /** Take valid settings. Another source or mode ends the price, the candidate and the following. */
    void applyConfig(final ReferencePriceConfigSetCommand c, final ClusterTime time) {
        if (mode != c.mode || sourceId != c.sourceId) {
            state = STATE_EMPTY;
            sources = 0;
            price = 0L;
            priceTime = 0L;
            validUntil = 0L;
            acceptedTradeId = 0L;
            followed = NOBODY;
            clearCandidate();
        }
        configVersion = c.configVersion;
        mode = c.mode;
        sourceId = c.sourceId;
        maxAge = units(c.maxAgeUs, time);
        stepBps = c.stepBps;
        stepConfirm = c.stepConfirm;
        maxSkew = units(c.maxSkewUs, time);
    }

    /** There is a price and it is not stale at log time {@code now}. */
    public boolean live(final long now) {
        return state == STATE_LIVE && now <= validUntil;
    }

    public boolean hasCandidate() {
        return candidatePrice != 0L;
    }

    private void clearCandidate() {
        candidatePrice = 0L;
        candidateTime = 0L;
        candidateCount = 0;
    }

    /**
     * Judge one entry of a well-formed frame at log time {@code now}. The first rule that fails is the answer, and the
     * price in use is then untouched; {@link ReferencePriceRefusal#NONE} means it was taken.
     *
     * @param sender      the authenticated id of the sending session
     * @param entryState  {@link #STATE_LIVE}, or {@link #STATE_NONE} with price 0
     * @param ageUs       the age the sender states, 0 or more
     * @param lastTradeId the market's own last trade
     */
    ReferencePriceRefusal judge(final long sender, final MarketDef market, final int entrySourceId, final int entryState,
                                final int entrySources, final long entryPrice, final long priceTimeUs, final long ageUs,
                                final long lastTradeId, final long now, final ClusterTime time) {
        if (mode == MODE_OFF) {
            return ReferencePriceRefusal.OFF;
        }
        if (entrySourceId != sourceId) {
            return ReferencePriceRefusal.WRONG_SOURCE;
        }
        final boolean hasPrice = entryState == STATE_LIVE;
        if (hasPrice && (entryPrice < market.minPrice() || entryPrice > market.maxPrice())) {
            return ReferencePriceRefusal.OUT_OF_BAND;
        }
        final long entryTime = units(priceTimeUs, time);
        if (entryTime > now && entryTime - now > maxSkew) { // now is never negative: no overflow
            return ReferencePriceRefusal.AHEAD_OF_TIME;
        }
        final long elapsed = entryTime < now ? now - entryTime : 0L; // negative only when it overflows: older than any limit
        final long age = Math.max(elapsed, -units(-ageUs, time)); // the stated age rounded up
        if (elapsed < 0 || age > maxAge || now > Long.MAX_VALUE - (maxAge - age)) {
            return ReferencePriceRefusal.TOO_OLD;
        }
        final boolean live = live(now);
        if (sender != followed) {
            if (followed != NOBODY && live) {
                return ReferencePriceRefusal.NOT_FOLLOWED;
            }
            followed = sender;
        }
        // a candidate confirms by newer entries only: the same entry sent twice is one entry
        if (entryTime <= priceTime || (live && hasCandidate() && entryTime <= candidateTime)) {
            return ReferencePriceRefusal.NOT_NEWER;
        }
        if (hasPrice && live && moreThanOneStep(price, entryPrice)) {
            final boolean confirms = hasCandidate() && !moreThanOneStep(candidatePrice, entryPrice);
            candidateCount = confirms ? candidateCount + 1 : 0;
            candidatePrice = entryPrice;
            candidateTime = entryTime;
            if (candidateCount < stepConfirm) {
                return ReferencePriceRefusal.STEP_PENDING;
            }
        }
        clearCandidate();
        state = entryState;
        sources = entrySources;
        price = entryPrice;
        priceTime = entryTime;
        validUntil = hasPrice ? now + (maxAge - age) : 0L;
        acceptedTradeId = hasPrice ? lastTradeId : 0L;
        return ReferencePriceRefusal.NONE;
    }

    private boolean moreThanOneStep(final long from, final long to) {
        return Math.abs(to - from) > OrderEngine.bps(from, stepBps); // both inside the market's band: no overflow
    }

    /** Is this the state of a market no reference command ever reached? */
    boolean untouched() {
        return configVersion == 0L && mode == MODE_OFF && sourceId == 0 && maxAge == 0L && maxSkew == 0L && stepBps == 0
                && stepConfirm == 0 && noPrice() && followed == NOBODY;
    }

    private boolean noPrice() {
        return state == STATE_EMPTY && sources == 0 && price == 0L && priceTime == 0L && validUntil == 0L
                && acceptedTradeId == 0L && noCandidate();
    }

    private boolean noCandidate() {
        return candidatePrice == 0L && candidateTime == 0L && candidateCount == 0;
    }

    // ---- snapshot ----

    public void write(final MutableDirectBuffer dst, final int offset) {
        int p = offset;
        dst.putLong(p, configVersion); p += 8;
        dst.putLong(p, maxAge); p += 8;
        dst.putLong(p, maxSkew); p += 8;
        dst.putLong(p, price); p += 8;
        dst.putLong(p, priceTime); p += 8;
        dst.putLong(p, validUntil); p += 8;
        dst.putLong(p, followed); p += 8;
        dst.putLong(p, candidatePrice); p += 8;
        dst.putLong(p, candidateTime); p += 8;
        dst.putLong(p, acceptedTradeId); p += 8;
        dst.putInt(p, sourceId); p += 4;
        dst.putInt(p, stepBps); p += 4;
        dst.putInt(p, stepConfirm); p += 4;
        dst.putInt(p, candidateCount); p += 4;
        for (int i = 0; i < 5; i++) { // collarBps, haltBps, haltTrades, breach count, reserved: no rule yet
            dst.putInt(p, 0); p += 4;
        }
        dst.putByte(p, (byte) mode); p += 1;
        dst.putByte(p, (byte) state); p += 1;
        dst.putByte(p, (byte) sources); p += 1;
        dst.putByte(p, (byte) 0); // required: no rule yet
    }

    /**
     * Read the record and check it; null when it holds, else what does not.
     *
     * @param market      the catalog's market, null for the defaults slot, which no command reaches
     * @param lastTradeId the market's own last trade on the image
     * @param now         the image's log time
     */
    public String read(final DirectBuffer src, final int offset, final MarketDef market, final long lastTradeId,
                       final long now, final ClusterTime time) {
        int p = offset;
        configVersion = src.getLong(p); p += 8;
        maxAge = src.getLong(p); p += 8;
        maxSkew = src.getLong(p); p += 8;
        price = src.getLong(p); p += 8;
        priceTime = src.getLong(p); p += 8;
        validUntil = src.getLong(p); p += 8;
        followed = src.getLong(p); p += 8;
        candidatePrice = src.getLong(p); p += 8;
        candidateTime = src.getLong(p); p += 8;
        acceptedTradeId = src.getLong(p); p += 8;
        sourceId = src.getInt(p); p += 4;
        stepBps = src.getInt(p); p += 4;
        stepConfirm = src.getInt(p); p += 4;
        candidateCount = src.getInt(p); p += 4;
        for (int i = 0; i < 5; i++) {
            if (src.getInt(p) != 0) {
                return "a field without a rule is " + src.getInt(p);
            }
            p += 4;
        }
        mode = src.getByte(p) & 0xFF; p += 1;
        state = src.getByte(p) & 0xFF; p += 1;
        sources = src.getByte(p) & 0xFF; p += 1;
        if (src.getByte(p) != 0) {
            return "required " + src.getByte(p);
        }
        return breach(market, lastTradeId, now, time);
    }

    private String breach(final MarketDef market, final long lastTradeId, final long now, final ClusterTime time) {
        if (configVersion == 0L || market == null) {
            return untouched() ? null : "state without a settings record";
        }
        if (configVersion < 0 || configVersion > MAX_CONFIG_VERSION || (mode != MODE_OFF && mode != MODE_RECORD)) {
            return "configVersion " + configVersion + " mode " + mode;
        }
        final String numbers = invalidNumbers(mode, sourceId, maxAge, units(MIN_AGE_US, time), units(MAX_AGE_US, time), stepBps,
                stepConfirm, maxSkew, units(MAX_SKEW_US, time));
        if (numbers != null) {
            return numbers;
        }
        if (followed != NOBODY && (mode == MODE_OFF || followed != (int) followed)) {
            return "followed sender " + followed + " in mode " + mode;
        }
        if (state == STATE_EMPTY || mode == MODE_OFF) {
            return noPrice() ? null : "a price in state " + state + ", mode " + mode;
        }
        // The settings may have changed since the entry was accepted, so the limits here are the widest settings
        final long latestTime = time.plus(now, units(MAX_SKEW_US, time));
        if (followed == NOBODY || priceTime <= 0 || priceTime > latestTime) {
            return "priceTime " + priceTime + " followed sender " + followed;
        }
        if (state == STATE_NONE) {
            return price == 0L && validUntil == 0L && acceptedTradeId == 0L && noCandidate() ? null : "a price in state NONE";
        }
        if (state != STATE_LIVE || sources == 0 || !inBand(price, market)) {
            return "state " + state + " sources " + sources + " price " + price;
        }
        if (validUntil < 0 || validUntil > time.plus(now, units(MAX_AGE_US, time)) || acceptedTradeId < 0
                || acceptedTradeId > lastTradeId) {
            return "validUntil " + validUntil + " accepted at trade " + acceptedTradeId;
        }
        if (!noCandidate() && (!inBand(candidatePrice, market) || candidateTime <= priceTime || candidateTime > latestTime
                || candidateCount < 0 || candidateCount >= MAX_STEP_CONFIRM)) {
            return "candidate " + candidatePrice + " at " + candidateTime + " count " + candidateCount;
        }
        return null;
    }

    private static boolean inBand(final long price, final MarketDef market) {
        return price >= market.minPrice() && price <= market.maxPrice();
    }
}
