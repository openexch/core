// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.startcheck;

import com.openexchange.core.domain.CoreBehindCause;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.StartCheckView;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

import java.util.Arrays;

/**
 * What a core has to know after a leader change to find out that it lost the end of its log: the order ids it skipped,
 * the checks that are still open, and, once it is proven, the record of what the match engine or the money database
 * has and this core does not.
 *
 * <p><b>Order ids.</b> At every term event after the genesis the next order id moves up to the microseconds since the
 * genesis, so an id given out in a lost part is never given out again. The last {@link #MAX_RANGES} skipped ranges are
 * kept: an entry that names an id in one of them is about an order of the lost part.</p>
 *
 * <p><b>Open checks.</b> Every term event after the genesis opens one. The leader of that term closes its own check at
 * once when its process already ran in an earlier term, because then nothing can be lost. Otherwise the newest check
 * waits for two answers: the match engine's journal head, which the feed cursor has to reach, and the money database's
 * highest sequence from before each check, which must not be above the money sequence this core had then. When both
 * passed, the check still waits for the operator: nothing answers for him, and his pass closes every check. A pass is for
 * the newest check, so a newer one asks again.</p>
 *
 * <p><b>Unread entries.</b> The highest head the match engine ever reported above the feed cursor is kept until the cursor
 * reaches it, across checks and also with none open: the entries up to it can still prove that this core lost something.
 * While it stands no answer and no ordinary pass of the operator ends the match part. An operator who knows that those
 * entries will never come says so by naming that head; the last such statement is kept for good.</p>
 *
 * <p>All of it is replicated and in the snapshot; the counters at the end are node-local. Times are microseconds of
 * the monotone log time. This class decides nothing about gates or the feed: the engine reads it and acts.</p>
 */
public final class StartCheck implements StartCheckView {

    public static final int MAX_CHECKS = 8;
    public static final int MAX_RANGES = 64;

    /** What became of a report ({@link #reportMatch}, {@link #reportMoney}). */
    public enum Report {
        TAKEN,
        /** The money database is ahead of a check: proof that this core is older. */
        MONEY_AHEAD,
        /** No check is open. */
        NO_CHECK,
        /** The last entry is not the newest open check. */
        NOT_NEWEST,
        /** The other entries are not the open checks in their order, or there are too many or none. */
        NOT_THE_OPEN_ONES,
        /** A negative value. */
        INVALID
    }

    // ---- replicated ----
    private long genesisTimeUs;
    /** Skipped ids {@code [from, to)}, ascending. */
    private final long[] rangeFrom = new long[MAX_RANGES];
    private final long[] rangeTo = new long[MAX_RANGES];
    private int rangeCount;
    private long rangesDropped;

    private final long[] term = new long[MAX_CHECKS];
    private final long[] timeUs = new long[MAX_CHECKS];
    private final long[] journalSeq = new long[MAX_CHECKS];
    private final long[] cursor = new long[MAX_CHECKS];
    /** The money journal was on when the check opened. */
    private final boolean[] money = new boolean[MAX_CHECKS];
    private int count;
    private boolean dropped;

    /** The highest match journal head reported for the newest check; -1 = no answer yet. */
    private long matchHead = NO_ANSWER;
    private static final long NO_ANSWER = -1L;
    private boolean matchByOperator;
    private boolean moneyAnswered;
    private boolean moneyByOperator;
    /** The latest answer of the match engine was older; it stays until a newer answer says otherwise. */
    private boolean matchOlder;
    /**
     * The money database was ahead of a check. It stays for good, also when the check closes: the numbers it has are
     * taken, and a lower answer after it is another database or a restored one.
     */
    private boolean moneyOlder;

    /** The highest match journal head reported in any check that the feed cursor has not reached; 0 = none. */
    private long unreadHead;
    /** The operator passed the match part of the newest check by naming {@link #gaveUpHead}. */
    private boolean matchByHead;
    /** The last head an operator gave up, the feed cursor and the log time then; 0 = never. */
    private long gaveUpHead;
    private long gaveUpCursor;
    private long gaveUpAtUs;

    private CoreBehindCause cause = CoreBehindCause.NONE;
    private long behindSeq;
    private long behindOrderId;
    private long behindSinceUs;

    // ---- node-local ----
    private final long[] reportCount = new long[Report.values().length];
    private long passRefusedCount;
    private long passCount;

    // ---------------------------------------------------------------- the genesis and the order ids

    /** The accepted genesis. */
    public void genesis(final long logTimeUs) {
        genesisTimeUs = logTimeUs;
    }

    public long genesisTimeUs() {
        return genesisTimeUs;
    }

    /** The next order id after a term event at {@code nowUs}; the ids in between are recorded as skipped. */
    public long skipIds(final long nextOrderId, final long nowUs) {
        final long from = Math.max(1L, nextOrderId); // 0 = no order yet, the first id is 1
        final long to = nowUs - genesisTimeUs;
        if (to <= from) {
            return nextOrderId;
        }
        if (rangeCount == MAX_RANGES) {
            System.arraycopy(rangeFrom, 1, rangeFrom, 0, MAX_RANGES - 1);
            System.arraycopy(rangeTo, 1, rangeTo, 0, MAX_RANGES - 1);
            rangeCount--;
            rangesDropped++;
        }
        rangeFrom[rangeCount] = from;
        rangeTo[rangeCount] = to;
        rangeCount++;
        return to;
    }

    /** This core never gave {@code orderId} out: it lies in a skipped range, or at or above the next id. */
    public boolean neverGiven(final long orderId, final long nextOrderId) {
        if (orderId < 1) {
            return false;
        }
        if (orderId >= Math.max(1L, nextOrderId)) {
            return true;
        }
        for (int i = rangeCount - 1; i >= 0; i--) {
            if (orderId >= rangeFrom[i]) {
                return orderId < rangeTo[i];
            }
        }
        return false;
    }

    public int rangeCount() {
        return rangeCount;
    }

    public long rangeFrom(final int i) {
        return rangeFrom[i];
    }

    public long rangeTo(final int i) {
        return rangeTo[i];
    }

    public long rangesDropped() {
        return rangesDropped;
    }

    // ---------------------------------------------------------------- the checks

    /**
     * A term event after the genesis. A ninth open check takes the place of the eighth, so the newest one is always listed
     * and an answer or a pass can only name that one; from then on only the operator can pass.
     */
    public void open(final long newTerm, final long nowUs, final long moneySeq, final long feedCursor, final boolean moneyOn) {
        forgetAnswers();
        if (count == MAX_CHECKS) {
            dropped = true;
            count--;
        }
        final boolean moneyBefore = dropped && money[count];
        term[count] = newTerm;
        timeUs[count] = nowUs;
        journalSeq[count] = moneySeq;
        cursor[count] = feedCursor;
        money[count] = moneyOn || moneyBefore; // the money part of the check it replaces still applies
        count++;
    }

    /**
     * The timer entry of the leader of {@code ofTerm}, whose process ran in an earlier term: its own check closes, when
     * it is the newest open one. An older check stays open, and so does everything once a check was dropped.
     *
     * @return whether a check closed
     */
    public boolean closeOwn(final long ofTerm) {
        if (count == 0 || dropped || term[count - 1] != ofTerm) {
            return false;
        }
        count--;
        clearCheck(count);
        forgetAnswers();
        if (count == 0) {
            closeAll();
        }
        return true;
    }

    /**
     * Another check is the newest now: the answers and passes were for the one before. "Older" of the match part stays
     * until an answer, that of the money part for good, and the unread head until the feed cursor reaches it.
     */
    private void forgetAnswers() {
        matchHead = NO_ANSWER;
        matchByOperator = false;
        matchByHead = false;
        moneyAnswered = false;
        moneyByOperator = false;
    }

    /** The feed cursor moved, or a check opened: the match part is judged against it. */
    public void cursorAt(final long feedCursor) {
        this.cursorNow = feedCursor;
        if (feedCursor >= unreadHead) {
            unreadHead = 0L;
        }
    }

    /** The operator passes the last part, and every check closes; the caller refused it while another part was open. */
    public void passOperator() {
        closeAll();
        passCount++;
    }

    private void closeAll() {
        for (int i = 0; i < count; i++) {
            clearCheck(i);
        }
        count = 0;
        dropped = false;
        forgetAnswers();
        matchOlder = false;
    }

    private void clearCheck(final int i) {
        term[i] = 0L;
        timeUs[i] = 0L;
        journalSeq[i] = 0L;
        cursor[i] = 0L;
        money[i] = false;
    }

    /** The feed cursor as the engine last gave it ({@link #cursorAt}); derived, not part of the image. */
    private long cursorNow;

    /** A check is open and nobody has answered for the match engine: no forwarder has asked this core for its commands since. */
    public boolean matchUnanswered() {
        return count > 0 && matchHead == NO_ANSWER && !matchByOperator;
    }

    private boolean matchPassed() {
        return matchByOperator || (!dropped && !matchOlder && matchHead != NO_ANSWER && unreadHead == 0L);
    }

    /**
     * The highest head the match engine reported, in this check or an earlier one, that this core has not read up to; 0 =
     * none. An ordinary pass of the match part is refused while it stands, and a pass from before such an answer ends.
     */
    public long unreadHead() {
        return unreadHead;
    }

    /** The match part of the newest check is passed, and the operator named {@code head} for it. */
    public boolean gaveUp(final long head) {
        return matchByHead && gaveUpHead == head;
    }

    /** The last head an operator gave up ({@link #giveUp}); 0 = never. */
    public long gaveUpHead() {
        return gaveUpHead;
    }

    /** The feed cursor when he did: the entries above it, up to the head, are the ones given up. */
    public long gaveUpCursor() {
        return gaveUpCursor;
    }

    public long gaveUpAtUs() {
        return gaveUpAtUs;
    }

    private boolean moneyPassed() {
        return moneyByOperator || !moneyApplies() || (!dropped && !moneyOlder && moneyAnswered);
    }

    /** With the money journal off at every open check there is nothing the database could show. */
    private boolean moneyApplies() {
        for (int i = 0; i < count; i++) {
            if (money[i]) {
                return true;
            }
        }
        return false;
    }

    // ---------------------------------------------------------------- the reports and the operator

    /** Does a report's list name the open checks? {@code terms} and {@code times} hold {@code n} entries, newest last. */
    private Report names(final long[] terms, final long[] times, final int n, final boolean newestOnly) {
        if (count == 0) {
            return Report.NO_CHECK;
        }
        if (n < 1) {
            return Report.NOT_THE_OPEN_ONES;
        }
        if (terms[n - 1] != term[count - 1] || times[n - 1] != timeUs[count - 1]) {
            return Report.NOT_NEWEST;
        }
        if (n != (newestOnly ? 1 : count)) {
            return Report.NOT_THE_OPEN_ONES;
        }
        for (int i = 0; i < n - 1; i++) {
            if (terms[i] != term[i] || times[i] != timeUs[i]) {
                return Report.NOT_THE_OPEN_ONES;
            }
        }
        return Report.TAKEN;
    }

    /**
     * The match engine's journal head for the newest check. Older = the highest head reported for this check is below
     * the cursor this core had when the check opened; judged again on every report. A head above the cursor of now
     * ({@link #cursorAt}, given by the caller) stands until the cursor reaches it, unless the operator gave it up in this
     * check.
     */
    public Report reportMatch(final long[] terms, final long[] times, final long[] values, final int n) {
        Report r = names(terms, times, n, true);
        if (r == Report.TAKEN && values[0] < 0) {
            r = Report.INVALID;
        }
        if (r == Report.TAKEN) {
            matchHead = Math.max(matchHead, values[0]);
            matchOlder = matchHead < cursor[count - 1];
            if (values[0] > cursorNow && !(matchByHead && values[0] <= gaveUpHead)) {
                unreadHead = Math.max(unreadHead, values[0]);
            }
            if (matchOlder || unreadHead != 0L) {
                matchByOperator = false;
                matchByHead = false;
            }
        }
        reportCount[r.ordinal()]++;
        return r;
    }

    /** The money database's highest sequence from before each open check. */
    public Report reportMoney(final long[] terms, final long[] times, final long[] values, final int n) {
        Report r = names(terms, times, n, false);
        for (int i = 0; r == Report.TAKEN && i < n; i++) {
            if (values[i] < 0) {
                r = Report.INVALID;
            }
        }
        if (r == Report.TAKEN) {
            moneyAhead = 0L;
            for (int i = 0; i < n; i++) {
                if (values[i] > journalSeq[i]) {
                    moneyAhead = Math.max(moneyAhead, values[i]);
                }
            }
            moneyAnswered = true;
            if (moneyAhead != 0L) {
                moneyOlder = true;
                moneyByOperator = false;
                r = Report.MONEY_AHEAD;
            }
        }
        reportCount[r.ordinal()]++;
        return r;
    }

    /** The sequence that proved it in the last {@link #reportMoney}; scratch, valid right after {@link Report#MONEY_AHEAD}. */
    private long moneyAhead;

    public long moneyAhead() {
        return moneyAhead;
    }

    public boolean isNewest(final long ofTerm, final long checkTimeUs) {
        return count > 0 && term[count - 1] == ofTerm && timeUs[count - 1] == checkTimeUs;
    }

    /**
     * The operator passes the match or the money part of the newest check; the caller refused what {@link #matchOlder} and
     * {@link #unreadHead} say.
     */
    public void pass(final int part) {
        if (part == PART_MATCH) {
            matchByOperator = true;
        } else {
            moneyByOperator = true;
        }
        passCount++;
    }

    /**
     * The operator passes the match part of the newest check by naming {@link #unreadHead}: the entries up to it will never
     * be read. The caller refused every other number.
     */
    public void giveUp(final long nowUs) {
        gaveUpHead = unreadHead;
        gaveUpCursor = cursorNow;
        gaveUpAtUs = nowUs;
        unreadHead = 0L;
        matchByHead = true;
        pass(PART_MATCH);
    }

    public void countPassRefused() {
        passRefusedCount++;
    }

    public boolean matchOlder() {
        return matchOlder;
    }

    public boolean moneyOlder() {
        return moneyOlder;
    }

    // ---------------------------------------------------------------- the proof

    /** Record the first proof that this core is older; nothing leaves this state. @return whether it was the first */
    public boolean proveBehind(final CoreBehindCause why, final long seq, final long orderId, final long nowUs) {
        if (cause != CoreBehindCause.NONE) {
            return false;
        }
        cause = why;
        behindSeq = seq;
        behindOrderId = orderId;
        behindSinceUs = nowUs;
        return true;
    }

    public boolean behind() {
        return cause != CoreBehindCause.NONE;
    }

    /**
     * Why a deposit waits, or null. The next number of the money journal may belong to a movement of a lost part that the
     * money database has: while nobody has answered for the database it is not known ({@link RejectReason#START_CHECK}),
     * and once the database is ahead it is certain ({@link RejectReason#CORE_BEHIND}, for good). A deposit booked under it
     * would give one number two contents; one that waits is sent again. With another proof the money part decides alone.
     */
    @Override
    public RejectReason depositWait() {
        if (cause == CoreBehindCause.MONEY_AHEAD || moneyOlder) {
            return RejectReason.CORE_BEHIND;
        }
        return count != 0 && !moneyPassed() ? RejectReason.START_CHECK : null;
    }

    // ---------------------------------------------------------------- the view

    @Override
    public int openChecks() {
        return count;
    }

    @Override
    public long checkTerm(final int index) {
        return term[index];
    }

    @Override
    public long checkTimeUs(final int index) {
        return timeUs[index];
    }

    /** The highest match journal head reported for the newest check; -1 = no answer yet. */
    public long matchHead() {
        return matchHead;
    }

    /** The money database answered for the newest check. */
    public boolean moneyAnswered() {
        return moneyAnswered;
    }

    public long checkJournalSeq(final int index) {
        return journalSeq[index];
    }

    public long checkCursor(final int index) {
        return cursor[index];
    }

    @Override
    public int openParts() {
        return count == 0 ? 0 : PART_OPERATOR | (matchPassed() ? 0 : PART_MATCH) | (moneyPassed() ? 0 : PART_MONEY);
    }

    @Override
    public int olderParts() {
        return openParts() & ((matchOlder ? PART_MATCH : 0) | (moneyOlder ? PART_MONEY : 0));
    }

    @Override
    public boolean checksDropped() {
        return dropped;
    }

    @Override
    public CoreBehindCause behindCause() {
        return cause;
    }

    @Override
    public long behindSeq() {
        return behindSeq;
    }

    @Override
    public long behindOrderId() {
        return behindOrderId;
    }

    @Override
    public long behindSinceUs() {
        return behindSinceUs;
    }

    /** Everything the view shows besides the list itself, in one word: a change of it is announced. */
    public int visible() {
        return openParts() | olderParts() << 3 | (dropped ? 64 : 0) | cause.code() << 7;
    }

    public long reports(final Report r) {
        return reportCount[r.ordinal()];
    }

    public long passes() {
        return passCount;
    }

    public long passesRefused() {
        return passRefusedCount;
    }

    // ---------------------------------------------------------------- the image

    /** The fixed head: see {@link #write}. */
    public static final int HEAD_BYTES = 96;
    public static final int RANGE_BYTES = 16;
    public static final int CHECK_BYTES = 40;
    private static final int FLAG_DROPPED = 1;
    private static final int FLAG_MATCH_BY_OPERATOR = 2;
    private static final int FLAG_MONEY_ANSWERED = 4;
    private static final int FLAG_MONEY_BY_OPERATOR = 8;
    private static final int FLAG_MATCH_OLDER = 16;
    private static final int FLAG_MONEY_OLDER = 32;
    private static final int FLAG_MATCH_BY_HEAD = 64;
    private static final int KNOWN_FLAGS = 127;

    public int imageLength() {
        return HEAD_BYTES + rangeCount * RANGE_BYTES + count * CHECK_BYTES;
    }

    /**
     * Native byte order: {@code genesisTimeUs i64 @0, rangesDropped i64 @8, matchHead i64 @16, behindSeq i64 @24,
     * behindOrderId i64 @32, behindSinceUs i64 @40, rangeCount i32 @48, checkCount i32 @52, flags i32 @56,
     * cause i32 @60, unreadHead i64 @64, gaveUpHead i64 @72, gaveUpCursor i64 @80, gaveUpAtUs i64 @88}, then the ranges {from, to} and the checks {term, timeUs, journalSeq, cursor,
     * money i64 0/1}, each oldest first.
     */
    public int write(final MutableDirectBuffer dst, final int at) {
        dst.putLong(at, genesisTimeUs);
        dst.putLong(at + 8, rangesDropped);
        dst.putLong(at + 16, matchHead);
        dst.putLong(at + 24, behindSeq);
        dst.putLong(at + 32, behindOrderId);
        dst.putLong(at + 40, behindSinceUs);
        dst.putInt(at + 48, rangeCount);
        dst.putInt(at + 52, count);
        dst.putInt(at + 56, (dropped ? FLAG_DROPPED : 0) | (matchByOperator ? FLAG_MATCH_BY_OPERATOR : 0)
                | (moneyAnswered ? FLAG_MONEY_ANSWERED : 0) | (moneyByOperator ? FLAG_MONEY_BY_OPERATOR : 0)
                | (matchOlder ? FLAG_MATCH_OLDER : 0) | (moneyOlder ? FLAG_MONEY_OLDER : 0)
                | (matchByHead ? FLAG_MATCH_BY_HEAD : 0));
        dst.putInt(at + 60, cause.code());
        dst.putLong(at + 64, unreadHead);
        dst.putLong(at + 72, gaveUpHead);
        dst.putLong(at + 80, gaveUpCursor);
        dst.putLong(at + 88, gaveUpAtUs);
        int p = at + HEAD_BYTES;
        for (int i = 0; i < rangeCount; i++, p += RANGE_BYTES) {
            dst.putLong(p, rangeFrom[i]);
            dst.putLong(p + 8, rangeTo[i]);
        }
        for (int i = 0; i < count; i++, p += CHECK_BYTES) {
            dst.putLong(p, term[i]);
            dst.putLong(p + 8, timeUs[i]);
            dst.putLong(p + 16, journalSeq[i]);
            dst.putLong(p + 24, cursor[i]);
            dst.putLong(p + 32, money[i] ? 1L : 0L);
        }
        return p;
    }

    /** Restore only; the state rules run in {@link #restoreBreach} once the rest of the image is read. */
    public void read(final DirectBuffer src, final int at, final int length) {
        if (length < HEAD_BYTES) {
            throw new IllegalStateException("balance snapshot START_CHECK section is " + length + " bytes, below its "
                    + HEAD_BYTES + "-byte head");
        }
        final int ranges = src.getInt(at + 48);
        final int checks = src.getInt(at + 52);
        final int flags = src.getInt(at + 56);
        final CoreBehindCause why = CoreBehindCause.fromCode(src.getInt(at + 60));
        if (ranges < 0 || ranges > MAX_RANGES || checks < 0 || checks > MAX_CHECKS
                || length != HEAD_BYTES + ranges * RANGE_BYTES + checks * CHECK_BYTES) {
            throw new IllegalStateException("balance snapshot START_CHECK section: " + ranges + " ranges and " + checks
                    + " checks in " + length + " bytes");
        }
        if ((flags & ~KNOWN_FLAGS) != 0 || why == null) {
            throw new IllegalStateException("balance snapshot START_CHECK section: flags 0x" + Integer.toHexString(flags)
                    + ", cause " + src.getInt(at + 60) + " this build does not know");
        }
        genesisTimeUs = src.getLong(at);
        rangesDropped = src.getLong(at + 8);
        matchHead = src.getLong(at + 16);
        behindSeq = src.getLong(at + 24);
        behindOrderId = src.getLong(at + 32);
        behindSinceUs = src.getLong(at + 40);
        rangeCount = ranges;
        count = checks;
        dropped = (flags & FLAG_DROPPED) != 0;
        matchByOperator = (flags & FLAG_MATCH_BY_OPERATOR) != 0;
        moneyAnswered = (flags & FLAG_MONEY_ANSWERED) != 0;
        moneyByOperator = (flags & FLAG_MONEY_BY_OPERATOR) != 0;
        matchOlder = (flags & FLAG_MATCH_OLDER) != 0;
        moneyOlder = (flags & FLAG_MONEY_OLDER) != 0;
        matchByHead = (flags & FLAG_MATCH_BY_HEAD) != 0;
        unreadHead = src.getLong(at + 64);
        gaveUpHead = src.getLong(at + 72);
        gaveUpCursor = src.getLong(at + 80);
        gaveUpAtUs = src.getLong(at + 88);
        cause = why;
        Arrays.fill(rangeFrom, 0L);
        Arrays.fill(rangeTo, 0L);
        int p = at + HEAD_BYTES;
        for (int i = 0; i < ranges; i++, p += RANGE_BYTES) {
            rangeFrom[i] = src.getLong(p);
            rangeTo[i] = src.getLong(p + 8);
        }
        for (int i = 0; i < MAX_CHECKS; i++) {
            clearCheck(i);
        }
        for (int i = 0; i < checks; i++, p += CHECK_BYTES) {
            term[i] = src.getLong(p);
            timeUs[i] = src.getLong(p + 8);
            journalSeq[i] = src.getLong(p + 16);
            cursor[i] = src.getLong(p + 24);
            final long on = src.getLong(p + 32);
            if (on != 0L && on != 1L) {
                throw new IllegalStateException("balance snapshot START_CHECK section: check " + i + " money " + on);
            }
            money[i] = on == 1L;
        }
    }

    /**
     * The rules a restored state must keep, each one held by the entries that write it; null when they hold. The
     * arguments are the image's own scalars.
     */
    public String restoreBreach(final long nextOrderId, final long nowUs, final long moneySeq, final long feedCursor) {
        this.cursorNow = feedCursor;
        if (genesisTimeUs < 0 || genesisTimeUs > nowUs || rangesDropped < 0
                || (rangesDropped > 0 && rangeCount != MAX_RANGES)) {
            return "genesis time " + genesisTimeUs + " (log time " + nowUs + "), " + rangeCount + " ranges, "
                    + rangesDropped + " dropped";
        }
        for (int i = 0; i < rangeCount; i++) {
            if (rangeFrom[i] < 1 || rangeTo[i] <= rangeFrom[i] || (i > 0 && rangeFrom[i] < rangeTo[i - 1])
                    || rangeTo[i] > nextOrderId) {
                return "skipped range " + i + " [" + rangeFrom[i] + ", " + rangeTo[i] + ") with next order id " + nextOrderId;
            }
        }
        for (int i = 0; i < count; i++) {
            if (term[i] < 1 || (i > 0 && (term[i] <= term[i - 1] || timeUs[i] < timeUs[i - 1]
                    || journalSeq[i] < journalSeq[i - 1] || cursor[i] < cursor[i - 1]))) {
                return "check " + i + " of term " + term[i] + " does not follow the one before";
            }
            if (timeUs[i] < genesisTimeUs || timeUs[i] > nowUs || journalSeq[i] < 0 || journalSeq[i] > moneySeq
                    || cursor[i] < 0 || cursor[i] > feedCursor) {
                return "check of term " + term[i] + " {" + timeUs[i] + ", " + journalSeq[i] + ", " + cursor[i]
                        + "} is ahead of the image {" + nowUs + ", " + moneySeq + ", " + feedCursor + "}";
            }
        }
        if (matchHead < NO_ANSWER) {
            return "match head " + matchHead;
        }
        if (count == 0 && (dropped || matchHead != NO_ANSWER || matchByOperator || moneyAnswered || moneyByOperator
                || matchOlder)) {
            return "answers without an open check";
        }
        if (dropped && count != MAX_CHECKS) {
            return "a dropped check beside " + count + " open ones";
        }
        if ((matchOlder && matchByOperator) || (moneyOlder && moneyByOperator)) {
            return "an older part passed by the operator";
        }
        if (unreadHead != 0L && unreadHead <= feedCursor) {
            return "unread match entries up to " + unreadHead + " with the feed at " + feedCursor;
        }
        if (matchByOperator && unreadHead != 0L) {
            return "the match part passed by the operator with the match head at " + unreadHead + " and the feed at " + feedCursor;
        }
        if (matchHead > feedCursor && matchHead > (matchByHead ? gaveUpHead : unreadHead)) {
            return "match head " + matchHead + " with the feed at " + feedCursor + " is not kept as unread";
        }
        if (matchByHead && (!matchByOperator || gaveUpHead == 0L)) {
            return "a head given up without a pass of the match part";
        }
        if (gaveUpHead == 0L ? gaveUpCursor != 0L || gaveUpAtUs != 0L : gaveUpCursor < 0L || gaveUpHead <= gaveUpCursor
                || gaveUpCursor > feedCursor || gaveUpAtUs < genesisTimeUs || gaveUpAtUs > nowUs) {
            return "match entries given up {" + gaveUpHead + ", " + gaveUpCursor + ", " + gaveUpAtUs + "}";
        }
        if (matchHead != NO_ANSWER && matchOlder != matchHead < cursor[count - 1]) {
            return "match head " + matchHead + " with the cursor at " + cursor[count - 1] + " says older = " + matchOlder;
        }
        if (moneyOlder && cause == CoreBehindCause.NONE) {
            return "a money database ahead without CORE_BEHIND";
        }
        final boolean record = behindSeq != 0 || behindOrderId != 0 || behindSinceUs != 0;
        if (cause == CoreBehindCause.NONE ? record : behindSeq < 1 || behindSinceUs < genesisTimeUs || behindSinceUs > nowUs
                || (cause == CoreBehindCause.MONEY_AHEAD || cause == CoreBehindCause.UNKNOWN_MARKET) != (behindOrderId == 0)
                || (cause == CoreBehindCause.UNKNOWN_MARKET && behindSeq <= feedCursor) || behindOrderId < 0) {
            return "CORE_BEHIND " + cause + " {" + behindSeq + ", " + behindOrderId + ", " + behindSinceUs + "}";
        }
        return null;
    }
}
