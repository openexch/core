// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

import java.util.List;

/**
 * Why the feed or the exchange stands still, as an operator needs it to name what a FeedLatchClear (76) would clear or
 * skip and what a StartCheckPass (84) would pass.
 *
 * @param feedCursor the last journalSeq applied from the match journal
 * @param skipSeq    the one entry a FeedLatchClear of {@code latchReason} skips; 0 = it skips nothing
 * @param skipTradeId the trade id the skip uses up, the next one expected; 0 = the entry is not a trade
 * @param openParts  {@link StartCheckView#openParts}, bits {@code PART_*}
 * @param matchHead  the highest match journal head reported for the newest check; -1 = no answer
 * @param unreadHead the highest one reported in any check that the feed has not reached; 0 = none. A pass of the match part
 *                   must name it
 * @param gaveUpHead the last head an operator gave up; 0 = never
 * @param gaveUpCursor the feed cursor then, {@code gaveUpAtUs} the log time
 */
public record HaltState(int gateReasons, long feedCursor, FeedHaltReason latchReason, long latchExpectedSeq,
                        long latchSeenSeq, long skipSeq, long skipTradeId, long latchLogPosition, boolean gapOverflow,
                        long overflowExpectedSeq, long overflowSeenSeq, int openParts, int olderParts,
                        boolean checksDropped, long matchHead, boolean moneyAnswered, CoreBehindCause behindCause,
                        long unreadHead, long gaveUpHead, long gaveUpCursor, long gaveUpAtUs,
                        List<Gap> gaps, List<Check> checks) {

    /** An open gap of the feed. {@code bridgeIdentity} 0 = the core found it itself. */
    public record Gap(long bridgeIdentity, long expectedSeq, long seenSeq, long logPosition) { }

    /** An open start check, oldest first; the last one is the one a pass names. */
    public record Check(long term, long checkTimeUs, long feedCursor, long moneySeq) { }
}
