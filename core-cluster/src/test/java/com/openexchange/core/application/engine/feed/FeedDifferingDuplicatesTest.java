// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.feed;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.SettleRejectReason;
import com.openexchange.core.feedharness.CoreFrames;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Arrays;
import java.util.List;

import static com.openexchange.core.application.engine.feed.V3Rig.EPOCH;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The replicated count of duplicates whose content differed: what a lane still reads in the feed report after another
 * lane's next entry cleared the latch.
 */
public class FeedDifferingDuplicatesTest {

    private static final long A = 11, B = 22, LANE_A = 7_000_000_001L, LANE_B = 7_000_000_002L;

    private static V3Rig book() {
        final V3Rig r = V3Rig.open();
        r.twoParty();
        assertTrue(r.sellHitsAt(4, EPOCH, 40, 1, ONE / 4));
        return r;
    }

    /** The {@link #book} with two registered lanes. */
    private static V3Rig lanes() {
        final V3Rig r = book();
        final CoreFrames f = new CoreFrames();
        for (final long[] lane : new long[][] {{A, LANE_A}, {B, LANE_B}}) {
            r.openSession(lane[0], SessionClass.BRIDGE);
            r.dispatch(lane[0], r.load(f.register(lane[0], SessionClass.BRIDGE, lane[1], 0L)));
        }
        return r;
    }

    private static V3Rig.BatchEntry trade(final long seq, final long quantity) {
        return new V3Rig.BatchEntry(seq, EPOCH, seq * 10, seq - 3, 0, quantity);
    }

    private static void offer(final V3Rig r, final long lane, final V3Rig.BatchEntry... entries) {
        r.dispatch(lane, r.tradeBatch(List.of(entries)));
    }

    private static void ask(final V3Rig r, final long lane, final long seen) {
        r.dispatch(lane, r.load(new CoreFrames().query(9L, seen)));
    }

    /** The entry is refused with the lane's own reason, and nothing but the count of refusals moves. */
    private static void assertRefused(final String what, final V3Rig r, final long lane, final V3Rig.BatchEntry entry) {
        final long cursor = r.cursor(), count = r.feed().duplicateMismatchCount(), position = r.engine.getConsumePosition();
        final FeedHaltReason latch = r.feed().latchReason();
        r.mark();
        offer(r, lane, entry);
        final CoreEngineEvent.SettleRejected told = r.first(CoreEngineEvent.SettleRejected.class);
        assertEquals(what, 1, r.events().size());
        assertEquals(what, SettleRejectReason.LANE_DIFFERS, told.reason());
        assertEquals(what, entry.jseq(), told.journalPosition());
        assertEquals(what, count, told.detail());
        assertEquals(what + ": cursor", cursor, r.cursor());
        assertEquals(what + ": position", position, r.engine.getConsumePosition());
        assertEquals(what + ": latch", latch, r.feed().latchReason());
        assertEquals(what + ": count", count, r.feed().duplicateMismatchCount());
    }

    private static CoreEngineEvent.FeedPositionReport report(final V3Rig r) {
        r.mark();
        r.engine.reportFeedPosition(9L);
        return r.first(CoreEngineEvent.FeedPositionReport.class);
    }

    private static void assertReport(final String what, final V3Rig r, final long count, final long seq, final long identity) {
        final CoreEngineEvent.FeedPositionReport p = report(r);
        assertEquals(what + ": count", count, p.differingDuplicates());
        assertEquals(what + ": journalSeq", seq, p.lastDifferingDuplicateSeq());
        assertEquals(what + ": sender", identity, p.lastDifferingDuplicateIdentity());
        assertEquals(what + ": the cursor of the same moment", r.cursor(), p.lastAppliedJournalSeq());
    }

    private static byte[] image(final V3Rig r) {
        final ExpandableArrayBuffer out = new ExpandableArrayBuffer();
        final byte[] b = new byte[BalanceSnapshotCodec.serialize(r.engine, out, 0)];
        out.getBytes(0, b);
        return b;
    }

    @Test
    public void aLaneLearnsOfTheDifferenceAfterAnotherLaneClearedTheLatch() {
        final V3Rig r = lanes();
        offer(r, A, trade(5, ONE / 4), trade(6, ONE / 4));
        assertReport("nothing differs", r, 0, 0, 0);
        offer(r, B, trade(5, ONE / 8), trade(6, ONE / 8));
        assertEquals(FeedHaltReason.SOURCE_SCHEMA, r.feed().latchReason());
        offer(r, A, trade(7, ONE / 4));
        r.assertNotLatched("the next entry of the other lane clears the latch");
        final CoreEngineEvent.FeedPositionReport p = report(r);
        assertFalse(p.feedHalted());
        assertReport("the batch stopped at its first differing entry", r, 1, 5, LANE_B);
        r.assertGloballyHalted("orders wait for an operator all the same");
        offer(r, A, trade(6, ONE / 8));
        assertReport("the other sender", r, 2, 6, LANE_A);
    }

    @Test
    public void everyDeliveryCountsForEveryTemplateAndAtTheCursor() {
        final V3Rig r = book();
        long n = 0;
        assertFalse(r.sellHitsAt(4, EPOCH, 40, 1, ONE / 2));
        assertReport("61 at the cursor", r, ++n, 4, 0);
        assertFalse(r.sellHitsAt(4, EPOCH, 40, 1, ONE / 2));
        assertReport("the same record again", r, ++n, 4, 0);
        r.dispatchTrusted(r.tradeBatch(List.of(trade(4, ONE / 4), new V3Rig.BatchEntry(3, EPOCH, 3, 1, 0, ONE / 4),
                new V3Rig.BatchEntry(2, EPOCH, 2, 1, 0, ONE / 4))));
        assertReport("62 behind an equal entry, one for the frame", r, ++n, 3, 0);
        assertFalse(r.terminalAt(3, EPOCH, 3, 2, 202, 2, V3Rig.ME_CANCELLED, 0));
        assertReport("63", r, ++n, 3, 0);
        assertFalse(r.outcomeAt(3, EPOCH, 3, 2, 0, V3Rig.KIND_CREATE, 0, 999, 0, false));
        assertReport("64", r, ++n, 3, 0);
        assertFalse(r.releaseAt(2, EPOCH, 2));
        assertReport("67", r, ++n, 2, 0);
        assertFalse(r.configAt(3, EPOCH, 3, 2, 2, 4096, 12, ConfigDecision.BUMP));
        assertReport("68", r, ++n, 3, 0);
        assertFalse(r.configAt(1, EPOCH, 99, 1, 2, 4096, 12, ConfigDecision.FRESH));
        assertReport("another FRESH", r, ++n, 1, 0);
        assertEquals(FeedHaltReason.EPOCH_MISMATCH, r.feed().latchReason());
        assertFalse(r.sellHitsAt(4, EPOCH, 40, 1, ONE / 2));
        assertReport("under a latch it cannot replace", r, ++n, 4, 0);
        r.engine.verifyRestoredInvariants();
    }

    /** A copy with a value out of range cannot be the entry that was applied; it still raises no latch. */
    @Test
    public void aCorruptCopyOfAnAppliedEntryCounts() {
        final V3Rig r = lanes();
        offer(r, B, trade(4, 0));
        assertReport("quantity 0", r, 1, 4, LANE_B);
        r.assertNotLatched("a corrupt copy does not stop the feed");
        offer(r, A, trade(4, ONE / 4), new V3Rig.BatchEntry(4, EPOCH, 40, 1, 7, ONE / 4), trade(5, ONE / 4));
        assertReport("inside a batch", r, 2, 4, LANE_A);
        assertEquals("the lane is blocked from there on, so 5 is refused", 4L, r.cursor());
        r.engine.sender(com.openexchange.core.application.engine.session.SessionAuthority.TRUSTED); // no session from here on
        r.poison(68, 1, EPOCH, 0);
        assertReport("seq 1", r, 3, 1, 0);
        r.poison(63, 4, EPOCH + 1, 0);
        r.poison(63, 9, EPOCH, 0);
        r.poison(63, 0, EPOCH, 0);
        assertReport("another epoch, above the cursor, no journalSeq", r, 3, 1, 0);
        r.poison(63, 5, EPOCH, 0);
        r.clear(FeedHaltReason.SOURCE_SCHEMA, 5);
        assertEquals(5L, r.cursor());
        r.poison(63, 5, EPOCH, 0);
        assertReport("the corrupt entry an operator skipped", r, 3, 1, 0);
    }

    @Test
    public void equalSkippedForeignAndNewEntriesDoNotCount() {
        final V3Rig r = book();
        assertTrue(r.sellHitsAt(4, EPOCH, 40, 1, ONE / 4));
        assertTrue(r.configAt(1, EPOCH, 1, 1, 2, 4096, 12, ConfigDecision.FRESH));
        assertReport("equal", r, 0, 0, 0);
        r.poison(63, 5, EPOCH, 0);
        r.clear(FeedHaltReason.SOURCE_SCHEMA, 5);
        assertEquals(5L, r.cursor());
        assertTrue(r.terminalAt(5, EPOCH, 50, 1, 101, 1, V3Rig.ME_CANCELLED, 0));
        assertReport("skipped by an operator", r, 0, 0, 0);
        assertFalse(r.sellHitsAt(4, EPOCH + 1, 40, 1, ONE / 2));
        assertReport("another epoch", r, 0, 0, 0);
        assertFalse(r.sellHitsAt(9, EPOCH, 90, 2, ONE / 2));
        assertReport("above the cursor", r, 0, 0, 0);
    }

    @Test
    public void aRestoredCoreGoesOnAsTheOneThatRan() {
        final V3Rig r = lanes();
        offer(r, A, trade(5, ONE / 4));
        offer(r, B, trade(4, ONE / 8));
        offer(r, A, trade(6, ONE / 4));
        r.assertNotLatched("cleared before the snapshot");
        final V3Rig back = r.fork();
        assertReport("restored", back, 1, 4, LANE_B);
        assertArrayEquals("the same image", image(r), image(back));
        for (final V3Rig x : new V3Rig[] {r, back}) {
            offer(x, B, trade(6, ONE / 8));
            offer(x, A, trade(7, ONE / 4));
            assertReport("goes on", x, 2, 6, LANE_B);
        }
        assertArrayEquals("the same image after the same entries", image(r), image(back));
        final V3Rig replayed = lanes();
        offer(replayed, A, trade(5, ONE / 4));
        offer(replayed, B, trade(4, ONE / 8));
        offer(replayed, A, trade(6, ONE / 4));
        offer(replayed, B, trade(6, ONE / 8));
        offer(replayed, A, trade(7, ONE / 4));
        assertArrayEquals("the same image from the log alone", image(r), image(replayed));
    }

    @Test
    public void theReportCarriesThemOnTheWire() {
        final V3Rig r = lanes();
        offer(r, B, trade(4, ONE / 8));
        offer(r, B, trade(4, ONE / 8));
        final byte[][] frame = new byte[1][];
        r.engine.setEventSink(new CoreEventPublisher((buffer, offset, length, channel, routing) -> {
            frame[0] = new byte[length];
            buffer.getBytes(offset, frame[0]);
        }));
        r.engine.reportFeedPosition(9L);
        final FeedPositionReportDecoder d = new FeedPositionReportDecoder()
                .wrapAndApplyHeader(new UnsafeBuffer(frame[0]), 0, new MessageHeaderDecoder());
        assertEquals(2L, d.differingDuplicates());
        assertEquals(4L, d.lastDifferingDuplicateSeq());
        assertEquals(LANE_B, d.lastDifferingDuplicateIdentity());
        assertEquals(4L, d.lastAppliedJournalSeq());
        assertEquals(4L, d.lastComparableJournalSeq());
    }

    @Test
    public void aStateThatCannotBeIsRefused() {
        for (final long[] bad : new long[][] {{-1, 4, 0}, {0, 4, 0}, {1, 0, 0}, {1, -1, 0}, {1, 5, 0}, {0, 0, 7}}) {
            final V3Rig r = book();
            r.feed().restoreDuplicateMismatch(bad[0], bad[1], bad[2]);
            try {
                r.engine.verifyRestoredInvariants();
            } catch (final RuntimeException refused) {
                assertTrue(refused.getMessage(), refused.getMessage().contains("duplicateMismatchCount"));
                continue;
            }
            throw new AssertionError("accepted " + Arrays.toString(bad));
        }
    }

    @Test
    public void oneLineASecondWhateverALaneOffers() {
        final PrintStream err = System.err, out = System.out;
        final ByteArrayOutputStream said = new ByteArrayOutputStream();
        final PrintStream to = new PrintStream(said, true);
        System.setErr(to);
        System.setOut(to);
        try {
            final V3Rig r = lanes();
            for (int i = 0; i < 50; i++) {
                offer(r, B, trade(4, ONE / 8));
            }
            r.now += 1_000_000L;
            offer(r, B, trade(4, ONE / 8));
        } finally {
            System.setErr(err);
            System.setOut(out);
        }
        final List<String> lines = said.toString().lines().filter(l -> l.contains("FEED DUPLICATE DIFFERS")).toList();
        assertEquals(said.toString(), 2, lines.size());
        assertTrue(lines.get(1), lines.get(1).contains("journalSeq 4 from identity " + LANE_B) && lines.get(1).contains("51 in all"));
    }

    @Test
    public void onlyThePresentCountEndsTheBlockOfALane() {
        final V3Rig r = lanes();
        r.mark();
        offer(r, B, trade(4, ONE / 8));
        assertEquals("told with the difference itself", SettleRejectReason.LANE_DIFFERS,
                r.first(CoreEngineEvent.SettleRejected.class).reason());
        assertRefused("the next entry", r, B, trade(5, ONE / 4));
        for (final long old : new long[] {0, -1, 2, Long.MIN_VALUE}) {
            ask(r, B, old); // 0: the periodic query that was already on its way
            assertRefused("behind a query with " + old, r, B, trade(5, ONE / 4));
        }
        ask(r, A, 1);
        assertRefused("behind the other lane's query", r, B, trade(5, ONE / 4));
        ask(r, B, 1);
        offer(r, B, trade(5, ONE / 4));
        assertEquals("booked", 5L, r.cursor());
    }

    @Test
    public void theOtherLaneGoesOnWithoutAPause() {
        final V3Rig r = lanes();
        offer(r, B, trade(4, ONE / 8));
        for (long s = 5; s <= 7; s++) {
            r.mark();
            offer(r, A, trade(s, ONE / 4));
            assertEquals(s, r.cursor());
            assertEquals(0, r.count(CoreEngineEvent.SettleRejected.class));
            assertRefused("the blocked lane at " + (s + 1), r, B, trade(s + 1, ONE / 4));
        }
    }

    @Test
    public void aBlockedLaneIsStillComparedAndMovesNoLatch() {
        final V3Rig r = lanes();
        offer(r, B, trade(4, ONE / 8));
        offer(r, A, trade(5, ONE / 4));
        r.assertNotLatched("cleared by the other lane");
        assertRefused("a gap", r, B, trade(9, ONE / 4));
        assertRefused("a corrupt next entry", r, B, trade(6, 0));
        assertRefused("another epoch", r, B, new V3Rig.BatchEntry(6, EPOCH + 1, 60, 3, 0, ONE / 4));
        r.mark();
        offer(r, B, trade(5, ONE / 4));
        assertEquals("an equal copy is a duplicate", 0, r.events().size());
        offer(r, B, trade(5, ONE / 8));
        assertReport("a differing one counts", r, 2, 5, LANE_B);
        r.assertNotLatched("from a blocked lane");
        ask(r, B, 1);
        assertRefused("the count went on", r, B, trade(6, ONE / 4));
    }

    @Test
    public void theSameDifferenceBlocksAgain() {
        final V3Rig r = lanes();
        offer(r, B, trade(4, ONE / 8));
        offer(r, A, trade(5, ONE / 4));
        ask(r, B, 1);
        offer(r, B, trade(4, ONE / 8));
        assertReport("the check finds it again", r, 2, 4, LANE_B);
        assertEquals("a lane that was open latches", FeedHaltReason.SOURCE_SCHEMA, r.feed().latchReason());
        assertRefused("blocked again", r, B, trade(6, ONE / 4));
        ask(r, B, 1);
        assertRefused("the old count", r, B, trade(6, ONE / 4));
        ask(r, B, 2);
        offer(r, B, trade(6, ONE / 4));
        assertEquals(6L, r.cursor());
    }

    @Test
    public void theBlockSurvivesARestoreAndANewRegistrationButNotTheSession() {
        final V3Rig r = lanes();
        offer(r, B, trade(4, ONE / 8));
        final V3Rig back = r.fork();
        assertRefused("restored", back, B, trade(5, ONE / 4));
        assertArrayEquals("refusals leave no trace in the state", image(r), image(back));
        back.dispatch(B, back.load(new CoreFrames().register(3L, SessionClass.BRIDGE, LANE_B, EPOCH)));
        assertRefused("registered again", back, B, trade(5, ONE / 4));
        back.engine.sessions().close(B);
        back.openSession(33, SessionClass.BRIDGE);
        back.dispatch(33, back.load(new CoreFrames().register(4L, SessionClass.BRIDGE, LANE_B, 0L)));
        offer(back, 33, trade(5, ONE / 4));
        assertEquals("a new session", 5L, back.cursor());
        ask(r, B, 1);
        final V3Rig open = r.fork();
        offer(open, B, trade(5, ONE / 4));
        assertEquals("an ended block stays ended", 5L, open.cursor());
    }

    @Test
    public void anEntryAnOperatorSkippedDoesNotBlock() {
        final V3Rig r = lanes();
        r.poison(63, 5, EPOCH, 0);
        r.clear(FeedHaltReason.SOURCE_SCHEMA, 5);
        offer(r, B, trade(5, ONE / 8));
        offer(r, B, trade(5, 0));
        assertReport("not counted", r, 0, 0, 0);
        offer(r, B, new V3Rig.BatchEntry(6, EPOCH, 60, 2, 0, ONE / 4));
        assertEquals(6L, r.cursor());
    }

    /** Entries before the difference are applied already, the ones behind it are new. */
    @Test
    public void aBatchAcrossTheCursorBooksNothingBehindItsDifference() {
        final V3Rig r = lanes();
        offer(r, A, trade(5, ONE / 4));
        final long usd = r.total(1, V3Rig.USD), btc = r.total(1, V3Rig.BTC), position = r.engine.getConsumePosition();
        r.mark();
        offer(r, B, trade(4, ONE / 4), trade(5, ONE / 8), trade(6, ONE / 4), trade(7, ONE / 4));
        assertEquals("one refusal", 1, r.count(CoreEngineEvent.SettleRejected.class));
        assertEquals("nothing settled", 0, r.count(CoreEngineEvent.Settled.class));
        assertReport("one difference", r, 1, 5, LANE_B);
        assertEquals("cursor", 5L, r.cursor());
        assertEquals("position", position, r.engine.getConsumePosition());
        assertEquals("money", usd, r.total(1, V3Rig.USD));
        assertEquals("money", btc, r.total(1, V3Rig.BTC));
        assertRefused("the same entries again, right this time", r, B, trade(6, ONE / 4));
        offer(r, A, trade(6, ONE / 4), trade(7, ONE / 4));
        assertEquals("from the other lane they are booked", 7L, r.cursor());
    }

    private static void skip(final V3Rig r) {
        final long next = r.cursor() + 1;
        r.poison(63, next, EPOCH, 0);
        r.clear(FeedHaltReason.SOURCE_SCHEMA, next);
        assertEquals("skipped", next, r.cursor());
    }

    private static void assertComparable(final String what, final long expected, final V3Rig... members) {
        for (final V3Rig r : members) {
            assertEquals(what, expected, report(r).lastComparableJournalSeq());
        }
    }

    /** What a lane has to offer so that its copy of the journal is compared: the entry below the skipped ones. */
    @Test
    public void theReportNamesTheLastEntryACopyIsComparedWith() {
        final V3Rig r = lanes(), replayed = lanes();
        assertComparable("nothing skipped: the cursor", 4, r, replayed);
        skip(r);
        skip(replayed);
        assertComparable("one skip", 4, r, replayed, r.fork());
        skip(r);
        skip(replayed);
        final V3Rig back = r.fork();
        assertComparable("two in a row", 4, r, replayed, back);
        for (final V3Rig x : new V3Rig[] {r, replayed, back}) {
            offer(x, B, trade(6, ONE / 8));
            assertReport("another copy of a skipped entry says nothing", x, 0, 0, 0);
            offer(x, B, trade(4, ONE / 8));
            assertReport("another copy of the named entry does", x, 1, 4, LANE_B);
            assertRefused("so nothing of it is booked", x, B, new V3Rig.BatchEntry(7, EPOCH, 70, 2, 0, ONE / 4));
            offer(x, A, new V3Rig.BatchEntry(7, EPOCH, 70, 2, 0, ONE / 4));
            assertEquals(7L, x.cursor());
        }
        assertComparable("a true entry behind the skips", 7, r, replayed, back, back.fork());
        assertArrayEquals("restored in between", image(r), image(back));
        assertArrayEquals("from the log alone", image(r), image(replayed));
        skip(r);
        assertComparable("skipped again", 7, r);
    }

    @Test
    public void withoutAnAppliedEntryThereIsNothingToCompare() {
        final V3Rig r = V3Rig.unbound();
        assertComparable("before the genesis", 0, r, r.fork());
        assertTrue(r.configAt(1, EPOCH, 1, 1, 2, 4096, 12, ConfigDecision.FRESH));
        assertComparable("the genesis entry itself", 1, r, r.fork());
        skip(r);
        assertComparable("a skip right behind it", 1, r, r.fork());
    }

    @Test
    public void anEntryOlderThanTheWindowIsNotNamed() {
        final FeedState feed = book().feed();
        for (long s = 5; s < 4 + FeedState.DIGEST_WINDOW; s++) {
            feed.advanceCursorTo(s);
            feed.recordDigest(s, 0L);
        }
        assertEquals("the oldest one held", 4L, feed.lastComparableJournalSeq());
        feed.advanceCursorTo(4 + FeedState.DIGEST_WINDOW);
        feed.recordDigest(4 + FeedState.DIGEST_WINDOW, 0L);
        assertEquals("a window of skips", 0L, feed.lastComparableJournalSeq());
    }
}
