// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.BehaviourTable;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.Market;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.SetMoneyJournalCommand;
import com.openexchange.core.infrastructure.generated.FeedLatchClearDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.RequestHaltStateDecoder;
import com.openexchange.core.infrastructure.generated.RequestUserBalancesDecoder;
import com.openexchange.core.infrastructure.generated.StartCheckPassDecoder;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxer;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The two operator exits against a real engine: what they show, what they send for which confirmation, and what they refuse. */
public class CoreHaltExitTest {

    private static final long EPOCH = 0x5EEDL;
    private static final CoreHaltExit.Waits SHORT = new CoreHaltExit.Waits(200, 40);
    private static final String BOTH = "--accounts-locked=1,2";
    private static final Pattern CONFIRM = Pattern.compile("\"confirm\":\"([^\"]+)\"");

    /** One core, the frames it answers, and a hook before each frame is applied. */
    private static final class Core implements AdminSession.Link {
        final CoreEngine engine = new CoreEngine(ClusterTime.of(java.util.concurrent.TimeUnit.MICROSECONDS));
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
        final ArrayDeque<byte[]> replies = new ArrayDeque<>();
        long position = 1_000L;
        long now = 1_700_000_000_000_000L;
        long journalSeq = 1L;
        int reads;
        int accountsAsked;
        int commands;
        /** Runs before the n-th frame a tool sends is applied; true = the frame is lost. */
        java.util.function.IntPredicate lose = n -> false;
        Consumer<Integer> before = n -> { };
        int frames;
        CoreHaltExit.Conversation talk;
        final ByteArrayOutputStream out = new ByteArrayOutputStream();

        Core() {
            engine.setEventSink(new CoreEventPublisher((buffer, offset, length, channel, routing) -> {
                if (routing == CoreEventPublisher.Routing.ORIGIN) {
                    final byte[] frame = new byte[length];
                    buffer.getBytes(offset, frame);
                    replies.add(frame);
                }
            }));
            apply(e -> e.applyCoreConfig(genesis(), now));
            apply(e -> e.applyCoreLimitsSet(1, 1, 60_000L, 900_000L, 65_536, 1_000_000, 1_000_000, 100_000, now));
            apply(e -> e.onMeEngineConfig(1L, 1L, EPOCH, 1L, 2L, 1_000_000L, 12, ConfigDecision.FRESH, now, id -> { }));
            apply(e -> e.applyOrderEntryGate(1L, 0, GateState.OPEN, GateReason.ADMIN, now));
        }

        void apply(final Consumer<CoreEngine> entry) {
            position += 64;
            now += 1_000;
            engine.setLogPosition(position);
            entry.accept(engine);
            replies.clear();
        }

        /** The next journal entry is a trade the core refuses (its trade id is not the next one): the feed latches. */
        void refusedTrade() {
            apply(e -> assertFalse(e.onMeTrade(2, engine.feed().lastAppliedJournalSeq() + 1, 5, 1, 11, 1, 12, 2, 100, 1, true, now,
                    0, 0, EPOCH, now)));
            assertEquals(FeedHaltReason.SETTLE_REFUSED, engine.feed().latchReason());
        }

        /** The next journal entry fails its value ranges: the core cannot read it. */
        void unreadable(final int template) {
            apply(e -> assertTrue(e.onFeedPoison(template, e.feed().lastAppliedJournalSeq() + 1, EPOCH, 0, now)));
            assertEquals(FeedHaltReason.SOURCE_SCHEMA, engine.feed().latchReason());
        }

        void account(final long user) {
            final DepositCommand d = new DepositCommand();
            d.reset();
            d.setUserId(user);
            d.setAssetId(0);
            d.setAmount(100);
            d.setRequestIdHigh(4);
            d.setRequestIdLow(user);
            apply(e -> e.applyCommand(CoreEngine.CMD_DEPOSIT, d, now));
            assertNotNull(engine.account(user));
        }

        void lock(final long user, final int withdrawals, final int orders) {
            final var is = engine.account(user).lock();
            final long version = is == null ? 0 : is.version();
            apply(e -> e.applySetAccountLock(9L, 5L, 100 * user + version + 1, user, version, withdrawals, orders,
                    withdrawals + orders == 0 ? 0 : 3, now));
            assertEquals(version + 1, engine.account(user).lock().version());
        }

        /** The buyer and the seller of {@link #refusedTrade}, locked. */
        void bothLocked() {
            for (final long user : new long[] {1, 2}) {
                account(user);
                lock(user, 1, 1);
            }
        }

        /** An entry far above the cursor: a gap. */
        void gap(final long seen) {
            apply(e -> e.onMeTrade(9, seen, 5, 1, 11, 1, 12, 2, 100, 1, true, now, 0, 0, EPOCH, now));
            assertTrue(engine.feed().gapLatched());
        }

        void moneyJournalOn() {
            final SetMoneyJournalCommand c = new SetMoneyJournalCommand();
            c.reset();
            c.setEnabled(true);
            apply(e -> e.applyCommand(CoreEngine.CMD_SET_MONEY_JOURNAL, c, now));
        }

        void term(final long term) {
            apply(e -> assertTrue(e.onLeadershipTerm(term, position, now, APP_VERSION)));
        }

        void matchHead(final long head) {
            final var c = engine.startCheck();
            final int last = c.openChecks() - 1;
            apply(e -> {
                e.startCheckEntry(0, c.checkTerm(last), c.checkTimeUs(last), head);
                e.applyStartCheckReport(true, 1, now);
            });
        }

        int run(final boolean feed, final String... args) {
            out.reset();
            replies.clear();
            talk = new CoreHaltExit.Conversation(CoreHaltExit.parse(feed, args));
            final PrintStream shown = new PrintStream(out, true, StandardCharsets.UTF_8);
            try {
                return CoreHaltExit.converse(this, talk, SHORT, shown);
            } catch (final IllegalStateException lost) {
                return talk.unanswered(shown); // as AdminSession.run: a frame may meet its deadline while it is sent
            }
        }

        String text() {
            return out.toString(StandardCharsets.UTF_8);
        }

        String confirm(final int index) {
            final Matcher m = CONFIRM.matcher(text());
            for (int i = 0; i <= index; i++) {
                assertTrue("a choice " + index + " in " + text(), m.find());
            }
            return m.group(1);
        }

        @Override
        public boolean offer(final DirectBuffer buffer, final int length) {
            final int n = ++frames;
            final int template = new MessageHeaderDecoder().wrap(buffer, 0).templateId();
            if (template == RequestHaltStateDecoder.TEMPLATE_ID) {
                reads++;
            } else if (template == RequestUserBalancesDecoder.TEMPLATE_ID) {
                accountsAsked++;
            } else {
                assertTrue("only the two exits are sent, not " + template, template == FeedLatchClearDecoder.TEMPLATE_ID
                        || template == StartCheckPassDecoder.TEMPLATE_ID);
                commands++;
            }
            before.accept(n);
            if (lose.test(n)) {
                return true;
            }
            position += 64;
            now += 1_000;
            engine.setLogPosition(position);
            demuxer.dispatchTrusted(buffer, 0, length, now);
            return true;
        }

        @Override
        public int poll() {
            final byte[] frame = replies.poll();
            if (frame == null) {
                return 0;
            }
            talk.onMessage(0L, 0L, new UnsafeBuffer(frame), 0, frame.length, null);
            return 1;
        }

        @Override
        public void keepAlive() {
        }
    }

    private static final int APP_VERSION = com.openexchange.cluster.MemberCompat.of(BehaviourTable.MEMBER_GENERATION, 0).appVersion();

    private static CoreConfigCommand genesis() {
        final CoreConfigCommand c = new CoreConfigCommand();
        c.reset();
        c.genesisId = EPOCH;
        c.maxWireVersion = MessageHeaderDecoder.SCHEMA_VERSION;
        c.configVersion = 4L;
        c.behaviorVersion = CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION;
        c.markets = Arrays.stream(Market.ALL).map(m -> new CoreConfigCommand.MarketDef(m.marketId(), m.symbol(),
                m.baseAsset().id(), m.quoteAsset().id(), 500_000L, 500_000L, 1_000_000_000_000_000L, 1L))
                .toArray(CoreConfigCommand.MarketDef[]::new);
        c.assets = Arrays.stream(Asset.values()).map(a -> new CoreConfigCommand.AssetDef(a.id(), a.name(), 8))
                .toArray(CoreConfigCommand.AssetDef[]::new);
        return c;
    }

    // ---------------------------------------------------------------- the feed

    @Test
    public void showsExactlyTheEntryItWouldSkipAndChangesNothing() {
        final Core c = new Core();
        c.refusedTrade();
        assertEquals(0, c.run(true));
        assertEquals("skip:SETTLE_REFUSED:2:1", c.confirm(0));
        assertTrue(c.text(), c.text().contains("SKIPS match journal entry 2 for good"));
        assertTrue(c.text(), c.text().contains("\"latch\":{\"reason\":\"SETTLE_REFUSED\",\"expectedSeq\":2,\"seenSeq\":2,"
                + "\"skipSeq\":2,\"skipTradeId\":1,"));
        assertTrue(c.text(), c.text().contains("\"gateReasons\":[\"BRIDGE_HALT\"]"));
        assertEquals("one JSON line", 1, c.text().lines().count());
        assertEquals("nothing sent", 0, c.commands);
        assertEquals(FeedHaltReason.SETTLE_REFUSED, c.engine.feed().latchReason());
        assertEquals(1L, c.engine.feed().lastAppliedJournalSeq());
    }

    @Test
    public void skipsTheNamedEntryAndReadsItBack() {
        final Core c = new Core();
        c.refusedTrade();
        c.bothLocked();
        c.run(true);
        assertEquals(0, c.run(true, c.confirm(0), BOTH));
        assertEquals(1, c.commands);
        assertEquals(FeedHaltReason.NONE, c.engine.feed().latchReason());
        assertEquals("the cursor passed the entry", 2L, c.engine.feed().lastAppliedJournalSeq());
        assertEquals(1L, c.engine.getLastAppliedTradeId());
        final String t = c.text();
        assertTrue(t, t.contains("\"outcome\":\"DONE\"") && t.contains("\"answer\":{\"result\":\"ACCEPTED\",\"reason\":"));
        assertTrue("the state before and after are in the record", t.contains("\"before\":{") && t.contains("\"feedCursor\":1")
                && t.contains("\"after\":{") && t.contains("\"feedCursor\":2"));
        assertTrue(t, t.contains("\"accounts\":[{\"userId\":1,\"known\":true,\"withdrawalsBlocked\":true,\"newOrdersBlocked\":true,"
                + "\"reason\":\"OPERATOR\",\"lockVersion\":1},{\"userId\":2,"));
        assertTrue("the gate stays closed", c.engine.gate().reasons(0) != 0);
        // the same confirmation again: the entry is behind the cursor, nothing is sent
        assertEquals(CoreHaltExit.EXIT_NOT_SENT, c.run(true, "skip:SETTLE_REFUSED:2:1", BOTH));
        assertEquals(1, c.commands);
    }

    /** The negative control of the confirmation: every other text, near or far, sends nothing. */
    @Test
    public void anotherConfirmationSendsNothing() {
        final Core c = new Core();
        c.refusedTrade();
        c.bothLocked();
        for (final String wrong : new String[] {"skip:SETTLE_REFUSED:3:1", "skip:SETTLE_REFUSED:2:2", "skip:SETTLE_REFUSED:2",
            "skip:SOURCE_SCHEMA:2:1", "SKIP:SETTLE_REFUSED:2:1", "yes", "clear:GAP:2:2"}) {
            assertEquals(wrong, CoreHaltExit.EXIT_NOT_SENT, c.run(true, wrong, BOTH));
            assertTrue(c.text(), c.text().contains("\"outcome\":\"NOT_SENT\"") && c.text().contains("\"requestId\":null"));
        }
        assertEquals(0, c.commands);
        assertEquals(1L, c.engine.feed().lastAppliedJournalSeq());
    }

    /** What was shown is gone and another entry is refused by the time the operator confirms. */
    @Test
    public void aStateThatMovedOnIsNotSkipped() {
        final Core c = new Core();
        c.bothLocked();
        c.refusedTrade();
        c.run(true);
        final String shown = c.confirm(0);
        c.apply(e -> e.applyFeedLatchClear(1L, FeedHaltReason.SETTLE_REFUSED, 2L, c.now));
        c.refusedTrade();
        assertEquals(CoreHaltExit.EXIT_NOT_SENT, c.run(true, shown, BOTH));
        assertEquals(0, c.commands);
        assertEquals("the second entry is still there", 2L, c.engine.feed().lastAppliedJournalSeq());
    }

    /** Every way in which the two accounts are not both locked: the trade stays, and what is missing is named. */
    @Test
    public void aTradeIsSkippedOnlyWhenItsBuyerAndItsSellerAreLocked() {
        final Core c = new Core();
        c.refusedTrade();
        c.run(true);
        final String skip = c.confirm(0);
        assertTrue(c.text(), c.text().contains("\"needs\":\"--accounts-locked=<buyer>,<seller>\"")
                && c.text().contains("MATCH TRADE REFUSED line names them"));
        refused(c, "needs --accounts-locked=<buyer>,<seller>", skip);
        refused(c, "needs --accounts-locked=<buyer>,<seller>", skip, "--accounts-locked=none");
        refused(c, "needs --accounts-locked=<buyer>,<seller>", skip, "--accounts-locked=1");
        assertEquals("without two names the core is not asked", 0, c.accountsAsked);
        refused(c, "user 1 has no account in this core; user 2 has no account in this core", skip, BOTH);
        c.account(1);
        c.account(2);
        refused(c, "user 1 is not locked for withdrawals and new orders; user 2 is not", skip, BOTH);
        c.lock(1, 1, 1);
        refused(c, "nothing was sent: user 2 is not locked for withdrawals and new orders", skip, BOTH);
        c.lock(2, 1, 0);
        refused(c, "nothing was sent: user 2 is not locked for new orders", skip, BOTH);
        c.lock(2, 0, 1);
        refused(c, "nothing was sent: user 2 is not locked for withdrawals\"", skip, BOTH);
        c.lock(2, 1, 1);
        c.lock(1, 0, 0);
        refused(c, "nothing was sent: user 1 is not locked for withdrawals and new orders", skip, BOTH);
        c.lock(1, 1, 1);
        c.frames = 0;
        c.lose = n -> n > 2; // the second account is never answered
        assertEquals(AdminSession.EXIT_NO_ANSWER, c.run(true, skip, BOTH));
        assertEquals(0, c.commands);
        c.lose = n -> false;
        assertEquals(0, c.run(true, skip, BOTH));
        assertEquals(1, c.commands);
        assertEquals(2L, c.engine.feed().lastAppliedJournalSeq());
    }

    private static void refused(final Core c, final String why, final String... args) {
        assertEquals(CoreHaltExit.EXIT_NOT_SENT, c.run(true, args));
        assertTrue(c.text(), c.text().contains("\"outcome\":\"NOT_SENT\"") && c.text().contains(why));
        assertEquals("nothing sent", 0, c.commands);
    }

    @Test
    public void anUnreadableTradeNeedsBothAndAnotherEntryNamesItsAccountsOrSaysNone() {
        final Core trade = new Core();
        trade.bothLocked();
        trade.unreadable(61);
        trade.run(true);
        assertEquals("skip:SOURCE_SCHEMA:2:1", trade.confirm(0));
        assertTrue(trade.text(), trade.text().contains("it is a trade this core cannot read") && trade.text().contains("journal names them: entry 2"));
        refused(trade, "needs --accounts-locked=<buyer>,<seller>", trade.confirm(0));
        assertEquals(0, trade.run(true, "skip:SOURCE_SCHEMA:2:1", BOTH));

        final Core end = new Core();
        end.bothLocked();
        end.unreadable(63);
        end.run(true);
        assertEquals("skip:SOURCE_SCHEMA:2:0", end.confirm(0));
        assertTrue(end.text(), end.text().contains("--accounts-locked=<user>[,<user>] or --accounts-locked=none"));
        refused(end, "or --accounts-locked=none when it names none", "skip:SOURCE_SCHEMA:2:0");
        end.lock(2, 0, 0);
        refused(end, "user 2 is not locked", "skip:SOURCE_SCHEMA:2:0", "--accounts-locked=2");
        assertEquals(0, end.run(true, "skip:SOURCE_SCHEMA:2:0", "--accounts-locked=1"));

        final Core none = new Core();
        none.unreadable(69);
        assertEquals(0, none.run(true, "skip:SOURCE_SCHEMA:2:0", "--accounts-locked=none"));
        assertEquals(2L, none.engine.feed().lastAppliedJournalSeq());
    }

    @Test
    public void aGapIsForgottenAndSkipsNothing() {
        final Core c = new Core();
        c.gap(7);
        assertEquals(0, c.run(true));
        assertEquals("clear:GAP:2:7", c.confirm(0));
        assertTrue(c.text(), c.text().contains("skips nothing") && !c.text().contains("\"needs\""));
        refused(c, "this skips nothing: leave it out", "clear:GAP:2:7", "--accounts-locked=none");
        assertEquals(0, c.run(true, "clear:GAP:2:7"));
        assertFalse(c.engine.feed().gapLatched());
        assertEquals("nothing skipped", 1L, c.engine.feed().lastAppliedJournalSeq());
    }

    /** A gap that comes back between the command and the read is another record: the clear itself is confirmed. */
    @Test
    public void aNewGapAfterTheClearDoesNotDenyIt() {
        final Core c = new Core();
        c.gap(7);
        c.run(true);
        c.frames = 0;
        c.before = n -> {
            if (n == 3) { // the read after the command
                c.gap(9);
            }
        };
        assertEquals(0, c.run(true, "clear:GAP:2:7"));
        assertTrue(c.text(), c.text().contains("\"seenSeq\":9"));
    }

    @Test
    public void aGapBesideALatchIsAChoiceOfItsOwn() {
        final Core c = new Core();
        c.gap(7);
        c.refusedTrade();
        c.run(true);
        assertEquals("skip:SETTLE_REFUSED:2:1", c.confirm(0));
        assertEquals("clear:GAP:2:7", c.confirm(1));
        assertEquals(0, c.run(true, "clear:GAP:2:7"));
        assertEquals("the latch is untouched", FeedHaltReason.SETTLE_REFUSED, c.engine.feed().latchReason());
        assertEquals(1L, c.engine.feed().lastAppliedJournalSeq());
    }

    @Test
    public void whatOnlyAGenesisEndsHasNoChoice() {
        final Core c = new Core();
        c.apply(e -> e.onMeTrade(9, 2, 1, 1, 11, 1, 12, 2, 100, 1, true, c.now, 1, 2, EPOCH + 1, c.now));
        assertEquals(FeedHaltReason.EPOCH_MISMATCH, c.engine.feed().latchReason());
        assertEquals(0, c.run(true));
        assertTrue(c.text(), c.text().contains("\"choices\":[]") && c.text().contains("only a new genesis"));
        assertEquals(0, new Core().run(true));
    }

    @Test
    public void aFeedThatRunsHasNoChoice() {
        final Core c = new Core();
        assertEquals(0, c.run(true));
        assertTrue(c.text(), c.text().contains("\"choices\":[],\"refused\":[\"the feed is not halted\"]"));
    }

    // ---------------------------------------------------------------- the start check

    private static final int MONEY_LEFT = com.openexchange.core.domain.StartCheckView.PART_MONEY
            | com.openexchange.core.domain.StartCheckView.PART_OPERATOR;

    @Test
    public void passesExactlyTheNamedPartOfTheNamedCheck() {
        final Core c = new Core();
        c.moneyJournalOn();
        c.term(2);
        final var check = c.engine.startCheck();
        final String of = ":2:" + check.checkTimeUs(0);
        c.run(false);
        assertEquals("pass:MATCH" + of, c.confirm(0));
        assertEquals("pass:MONEY" + of, c.confirm(1));
        for (final String wrong : new String[] {"pass:MATCH:3:" + check.checkTimeUs(0), "pass:MATCH:2:1", "pass:MATCH", "MATCH"}) {
            assertEquals(wrong, CoreHaltExit.EXIT_NOT_SENT, c.run(false, wrong));
        }
        assertEquals(0, c.commands);
        assertEquals(0, c.run(false, "pass:MATCH" + of));
        assertEquals("money is left", MONEY_LEFT, check.openParts());
        assertTrue(c.text(), c.text().contains("The other part stays open"));
        c.run(false);
        assertTrue(c.text(), c.text().contains("OPERATOR: the last part, after the others have passed"));
        assertEquals("too early", CoreHaltExit.EXIT_NOT_SENT, c.run(false, "pass:OPERATOR" + of));
        assertEquals("the part has passed", CoreHaltExit.EXIT_NOT_SENT, c.run(false, "pass:MATCH" + of));
        assertEquals(0, c.run(false, "pass:MONEY" + of));
        assertTrue(c.text(), c.text().contains("The start check then waits for the operator's pass"));
        assertEquals("both parts have passed and nothing opens", 1, check.openChecks());
        c.run(false);
        assertEquals("pass:OPERATOR" + of, c.confirm(0));
        assertTrue(c.text(), c.text().contains("OPENS the exchange") && c.text().contains("\"operator\":{\"open\":true}"));
        assertEquals(CoreHaltExit.EXIT_NOT_SENT, c.run(false, "pass:OPERATOR:3:" + check.checkTimeUs(0)));
        assertEquals(2, c.commands);
        assertEquals(0, c.run(false, "pass:OPERATOR" + of));
        assertTrue(c.text(), c.text().contains("\"outcome\":\"DONE\""));
        assertEquals("the check closed", 0, check.openChecks());
        assertEquals(3, c.commands);
    }

    /** The match engine answered with entries this core has not read: passing would hide the very proof the check waits for. */
    @Test
    public void aPartThatAnsweredAndIsWaitingForTheFeedIsRefused() {
        final Core c = new Core();
        c.term(2);
        c.matchHead(5);
        assertEquals(0, c.run(false));
        assertTrue(c.text(), c.text().contains("reported head 5 and the feed is at 1")
                && c.text().contains("entries 2 to 5 are not read") && c.text().contains("An ordinary pass is refused"));
        assertEquals(CoreHaltExit.EXIT_NOT_SENT, c.run(false, "pass:MATCH:2:" + c.engine.startCheck().checkTimeUs(0)));
        assertEquals(0, c.commands);
        assertEquals(1, c.engine.startCheck().openChecks());
    }

    /** The head was reported in an earlier check. The tool shows the number, and the operator has to put it in himself. */
    @Test
    public void entriesThatWillNeverComeArePassedByTypingTheirHead() {
        final Core c = new Core();
        c.moneyJournalOn();
        c.term(2);
        c.matchHead(5);
        c.term(3);
        final var check = c.engine.startCheck();
        final String text = "pass:MATCH:3:" + check.checkTimeUs(1);
        assertEquals(0, c.run(false));
        assertEquals("one confirmation without the number", text + ":never-read:<head>", c.confirm(0));
        final String t = c.text();
        assertTrue(t, t.contains("\"type\":\"put the number 5 in place of <head>\"") && t.contains("\"unreadHead\":5,\"gaveUp\":null")
                && t.contains("match journal entries 2 to 5 will never come")
                && t.contains("The trades in those entries will be missing in the books"));
        for (final String wrong : new String[] {text, text + ":never-read:<head>", text + ":never-read:4", text + ":never-read:6",
            text + ":never-read:0", "pass:MATCH:2:" + check.checkTimeUs(0) + ":never-read:5"}) {
            assertEquals(wrong, CoreHaltExit.EXIT_NOT_SENT, c.run(false, wrong));
        }
        assertEquals(0, c.commands);
        assertEquals(0, c.run(false, text + ":never-read:5"));
        assertEquals(1, c.commands);
        assertTrue(c.text(), c.text().contains("\"outcome\":\"DONE\"")
                && c.text().contains("\"unreadHead\":null,\"gaveUp\":{\"head\":5,\"feedCursor\":1,\"atUs\":"));
        assertEquals("money is left", MONEY_LEFT, check.openParts());
        assertEquals("no feed moved", 1L, c.engine.feed().lastAppliedJournalSeq());
    }

    /** A higher head between the look and the command: the core refuses the number the operator typed. */
    @Test
    public void aHigherHeadBeforeTheCommandIsNotGivenUp() {
        final Core c = new Core();
        c.term(2);
        c.matchHead(5);
        c.frames = 0;
        c.before = n -> {
            if (n == 2) {
                c.matchHead(6);
            }
        };
        assertEquals(AdminSession.EXIT_CORE_REFUSED, c.run(false, "pass:MATCH:2:" + c.engine.startCheck().checkTimeUs(0)
                + ":never-read:5"));
        assertEquals(1, c.engine.startCheck().openChecks());
        assertEquals(6L, c.engine.startCheck().unreadHead());
        assertEquals(0L, c.engine.startCheck().gaveUpHead());
    }

    /** The entry to skip can be the very last one the start check waits for; the text says what the skip ends. */
    @Test
    public void theSkipSaysWhatItDoesToTheStartCheckAndToTheTwoUsers() {
        final String completes = "so the skip also completes the match part of the start check";
        final Core c = new Core();
        c.term(2);
        c.matchHead(3);
        c.refusedTrade();
        c.run(true);
        assertTrue(c.text(), c.text().contains("no money moves for it") && c.text().contains("their holds are released, so both"
                + " users then differ from the match engine's record"));
        assertFalse("entry 3 is still to come", c.text().contains(completes));
        final Core last = new Core();
        last.term(2);
        last.matchHead(2);
        last.refusedTrade();
        last.bothLocked();
        last.run(true);
        assertTrue(last.text(), last.text().contains(completes + "; the operator's pass stays open."));
        assertEquals(0, last.run(true, last.confirm(0), BOTH));
        assertEquals("as it said", com.openexchange.core.domain.StartCheckView.PART_OPERATOR, last.engine.startCheck().openParts());

        final Core other = new Core();
        other.term(2);
        other.matchHead(2);
        other.refusedTrade();
        other.bothLocked();
        other.term(3);
        other.run(true);
        assertTrue(other.text(), other.text().contains(completes + " as soon as the match engine answers for the newest check."));
        assertEquals(0, other.run(true, other.confirm(0), BOTH));
        assertEquals("as it said", 2, other.engine.startCheck().openChecks());
        other.matchHead(2);
        assertEquals(com.openexchange.core.domain.StartCheckView.PART_OPERATOR, other.engine.startCheck().openParts());
    }

    /** The answer comes between the look and the command: the core itself refuses the pass. */
    @Test
    public void anAnswerBeforeTheCommandIsRefusedByTheCore() {
        final Core c = new Core();
        c.term(2);
        c.run(false);
        final String shown = c.confirm(0);
        c.frames = 0;
        c.before = n -> {
            if (n == 2) { // the command, after the read
                c.matchHead(5);
            }
        };
        assertEquals(AdminSession.EXIT_CORE_REFUSED, c.run(false, shown));
        assertTrue(c.text(), c.text().contains("\"outcome\":\"REFUSED\"") && c.text().contains("START_CHECK"));
        assertEquals(1, c.engine.startCheck().openChecks());
    }

    @Test
    public void anOlderMatchEngineIsRefused() {
        final Core c = new Core();
        c.term(2);
        c.matchHead(0);
        assertEquals(0, c.run(false));
        assertTrue(c.text(), c.text().contains("\"choices\":[]") && c.text().contains("the match engine is older"));
    }

    /** The leader changes between the look and the command: the pass names the old check and the core refuses it. */
    @Test
    public void aNewCheckBeforeTheCommandIsNotPassed() {
        final Core c = new Core();
        c.term(2);
        c.run(false);
        final String shown = c.confirm(0);
        c.frames = 0;
        c.before = n -> {
            if (n == 2) {
                c.term(3);
            }
        };
        assertEquals(AdminSession.EXIT_CORE_REFUSED, c.run(false, shown));
        assertTrue(c.text(), c.text().contains("\"outcome\":\"REFUSED\"") && c.text().contains("\"reason\":\"INVALID\""));
        assertEquals("both checks are open", 2, c.engine.startCheck().openChecks());
    }

    @Test
    public void aNewCheckAfterTheCommandIsNotCalledDone() {
        final Core c = new Core();
        c.term(2);
        c.run(false);
        final String shown = c.confirm(0);
        c.frames = 0;
        c.before = n -> {
            if (n == 3) {
                c.term(3);
            }
        };
        assertEquals(CoreHaltExit.EXIT_NOT_CONFIRMED, c.run(false, shown));
        assertTrue(c.text(), c.text().contains("\"outcome\":\"NOT_CONFIRMED\""));
    }

    // ---------------------------------------------------------------- silence

    @Test
    public void aLostReadIsAskedAgainAndALostCommandIsUnknown() {
        final Core c = new Core();
        c.refusedTrade();
        c.bothLocked();
        c.lose = n -> n == 1;
        assertEquals(0, c.run(true));
        assertEquals(2, c.reads);
        final String shown = c.confirm(0);
        c.frames = 0;
        c.lose = n -> n == 4; // after the state and the two accounts
        assertEquals(AdminSession.EXIT_NO_ANSWER, c.run(true, shown, BOTH));
        assertTrue(c.text(), c.text().contains("\"outcome\":\"UNKNOWN\"") && c.text().contains("NOT KNOWN"));
        c.frames = 0;
        c.lose = n -> n > 4;
        assertEquals("taken, and no state after it", CoreHaltExit.EXIT_NOT_CONFIRMED, c.run(true, shown, BOTH));
        c.lose = n -> true;
        assertEquals(AdminSession.EXIT_NO_ANSWER, c.run(true));
        assertEquals("nothing was sent, nothing printed", "", c.text());
    }

    @Test
    public void onlyTheConfirmationAndTheAccounts() {
        for (final String wrong : new String[] {"--accounts-locked=", "--accounts-locked", "--accounts-locked=1,", "--accounts-locked=0,1",
            "--accounts-locked=-1", "--accounts-locked=1, 2", "--accounts-locked=none,1", "--accounts-locked=NONE", "--accounts-locked=1;2",
            "--accounts-locked=12345678901234567890", "1,2", ""}) {
            assertNull(wrong, CoreHaltExit.parse(true, new String[] {"a", wrong}));
        }
        assertEquals(java.util.List.of(7L, 8L), CoreHaltExit.parse(true, new String[] {"a", "--accounts-locked=7,8"}).accounts());
        assertEquals(java.util.List.of(), CoreHaltExit.parse(true, new String[] {"a", "--accounts-locked=none"}).accounts());
        assertNull("no flag", CoreHaltExit.parse(true, new String[] {"a"}).accounts());
        assertNull("the accounts alone", CoreHaltExit.parse(true, new String[] {"--accounts-locked=7,8"}));
        assertNull("three", CoreHaltExit.parse(true, new String[] {"a", "--accounts-locked=7,8", "b"}));
        assertNull("not for a start check", CoreHaltExit.parse(false, new String[] {"a", "--accounts-locked=7,8"}));
        assertNull(CoreHaltExit.parse(true, new String[] {"a", "b"}));
        assertNull(CoreHaltExit.parse(true, new String[] {" "}));
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"feed-latch-clear", "a", "b"}));
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"start-check-pass", "a", "b"}));
    }
}
