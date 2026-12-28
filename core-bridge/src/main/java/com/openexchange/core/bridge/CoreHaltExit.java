// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CoreBehindCause;
import com.openexchange.core.infrastructure.generated.FeedHaltReason;
import com.openexchange.core.infrastructure.generated.FeedLatchClearEncoder;
import com.openexchange.core.infrastructure.generated.GateReason;
import com.openexchange.core.infrastructure.generated.HaltStateDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.RequestHaltStateEncoder;
import com.openexchange.core.infrastructure.generated.RequestUserBalancesEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckPart;
import com.openexchange.core.infrastructure.generated.StartCheckPassEncoder;
import com.openexchange.core.infrastructure.generated.UserBalancesDecoder;
import io.aeron.cluster.client.EgressListener;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongToIntFunction;
import java.util.stream.Collectors;

import static com.openexchange.core.bridge.AdminSession.EXIT_CORE_REFUSED;
import static com.openexchange.core.bridge.AdminSession.EXIT_NO_ANSWER;
import static com.openexchange.core.bridge.AdminSession.EXIT_OK;
import static com.openexchange.core.bridge.AdminSession.adminResult;
import static com.openexchange.core.bridge.AdminSession.offer;
import static com.openexchange.core.bridge.AdminSession.reason;

/**
 * The operator's two exits from a halt, sent with an ADMIN key: {@code feed-latch-clear} clears what stopped the settlement
 * feed, {@code start-check-pass} passes a part of the start check that does not answer, and the last part, which is his own:
 * after the whole core stopped, the exchange opens with that pass only.
 *
 * <p>Both take two steps. Without an argument the command changes nothing: it reads the core's state and prints it with the
 * {@code choices}, each with what it would skip or pass and the {@code confirm} text that names exactly that. With that text
 * as the argument it reads the state again, sends the command only when one choice still has that very text, and reads the
 * state once more to see that it took effect. A state with no safe exit has no choice, and {@code refused} says why. One
 * confirmation is not printed whole: a pass of the match part over entries this core has not read shows {@link #HEAD_HERE}
 * where the operator has to put the number of the last of them himself.</p>
 *
 * <p>A skip also needs {@link #LOCKED} with the accounts the skipped entry names; the match engine's journal names them.
 * Each of them has to be locked for withdrawals and new orders before the skip. For a
 * trade that is always the buyer and the seller, the same user twice when he traded with himself; an entry that is no trade
 * may name one account or none.</p>
 *
 * <p>Stdout is one JSON object in every case that reached the core; everything else goes to stderr. Exit codes: {@code 0}
 * the choices printed, or done and read back; {@code 3} no answer; {@code 4} the core refused; {@code 5} the core took the
 * command and the state read afterwards does not show it, or did not come; {@code 6} nothing was sent: no choice has that
 * confirmation now; {@code 64} usage; {@code 78} a refused setting; {@code 1} no active external media driver. The settings
 * are those of {@link CoreOrderDump}.</p>
 */
public final class CoreHaltExit {

    static final int EXIT_NOT_CONFIRMED = 5;
    static final int EXIT_NOT_SENT = 6;

    private static final String TOOL = "CoreHaltExit";
    private static final long KEEP_ALIVE_MS = 500;
    private static final String FEED = "feed-latch-clear";
    private static final String START = "start-check-pass";

    /** How long to wait for each answer, and before a read is sent again. */
    record Waits(long answerMs, long readAgainMs) {
        static final Waits REAL = new Waits(30_000, 2_000);
    }

    static final String LOCKED = "--accounts-locked=";
    private static final String NO_ACCOUNT = "none";

    /**
     * One parsed command line; {@code confirm} null = show only. {@code accounts} null = {@link #LOCKED} is not there, empty =
     * the operator states that the entry names no account.
     */
    record Request(boolean feed, String confirm, List<Long> accounts) {
        String command() {
            return feed ? FEED : START;
        }
    }

    record Gap(long bridgeIdentity, long expectedSeq, long seenSeq, long logPosition) { }

    record Check(long term, long checkTimeUs, long feedCursor, long moneySeq) { }

    /** The core's answer to RequestHaltState. */
    record State(long asOfLogPosition, int gateReasons, long feedCursor, FeedHaltReason latchReason, long latchExpectedSeq,
                 long latchSeenSeq, long skipSeq, long skipTradeId, long latchLogPosition, boolean gapOverflow,
                 long overflowExpectedSeq, long overflowSeenSeq, boolean matchOpen, boolean moneyOpen, boolean matchOlder,
                 boolean moneyOlder, boolean operatorOpen, boolean checksDropped, long matchHead, boolean moneyAnswered,
                 CoreBehindCause behindCause, long unreadHead, long gaveUpHead, long gaveUpCursor, long gaveUpAtUs,
                 List<Gap> gaps, List<Check> checks) {

        boolean gapOpen() {
            return gapOverflow || !gaps.isEmpty();
        }

        Check newest() {
            return checks.isEmpty() ? null : checks.get(checks.size() - 1);
        }

        String json() {
            final String gapList = gaps.stream().map(g -> "{\"bridgeIdentity\":" + g.bridgeIdentity + ",\"expectedSeq\":"
                    + g.expectedSeq + ",\"seenSeq\":" + g.seenSeq + ",\"logPosition\":" + g.logPosition + "}")
                    .collect(Collectors.joining(",", "[", "]"));
            final String checkList = checks.stream().map(c -> "{\"term\":" + c.term + ",\"checkTimeUs\":" + c.checkTimeUs
                    + ",\"feedCursor\":" + c.feedCursor + ",\"moneySeq\":" + c.moneySeq + "}")
                    .collect(Collectors.joining(",", "[", "]"));
            return "{\"asOfLogPosition\":" + asOfLogPosition + ",\"gateReasons\":" + gateNames(gateReasons) + ",\"feedCursor\":"
                    + feedCursor + ",\"latch\":" + (latchReason == FeedHaltReason.NONE ? "null" : "{\"reason\":\"" + latchReason
                    + "\",\"expectedSeq\":" + latchExpectedSeq + ",\"seenSeq\":" + latchSeenSeq + ",\"skipSeq\":" + skipSeq
                    + ",\"skipTradeId\":" + skipTradeId + ",\"logPosition\":" + latchLogPosition + "}") + ",\"gaps\":" + gapList
                    + ",\"moreGaps\":" + (gapOverflow ? "{\"expectedSeq\":" + overflowExpectedSeq + ",\"seenSeq\":"
                    + overflowSeenSeq + "}" : "null") + ",\"checks\":" + checkList + ",\"checksDropped\":" + checksDropped
                    + ",\"match\":{\"open\":" + matchOpen + ",\"older\":" + matchOlder + ",\"head\":"
                    + (matchHead < 0 ? "null" : matchHead) + ",\"unreadHead\":" + (unreadHead == 0 ? "null" : unreadHead)
                    + ",\"gaveUp\":" + (gaveUpHead == 0 ? "null" : "{\"head\":" + gaveUpHead + ",\"feedCursor\":"
                    + gaveUpCursor + ",\"atUs\":" + gaveUpAtUs + "}") + "},\"money\":{\"open\":" + moneyOpen + ",\"older\":" + moneyOlder
                    + ",\"answered\":" + moneyAnswered + "},\"operator\":{\"open\":" + operatorOpen + "},\"coreBehind\":"
                    + (behindCause == CoreBehindCause.NONE ? "null" : quote(behindCause.name())) + "}";
        }
    }

    /**
     * One thing the command can do now. {@code confirm} names it exactly: a text built from another state differs.
     * {@code neverReadHead} not 0 = a pass over unread entries: its number is shown and not part of the printed text.
     * {@code done} judges the state read after the command.
     */
    record Choice(String confirm, String effect, FeedHaltReason latch, long skipSeq, boolean trade, StartCheckPart part,
                  Check check, long neverReadHead, Function<State, Boolean> done) {

        Choice(final String confirm, final String effect, final FeedHaltReason latch, final long skipSeq, final boolean trade,
               final Function<State, Boolean> done) {
            this(confirm, effect, latch, skipSeq, trade, null, null, 0L, done);
        }

        String json() {
            return "{\"confirm\":" + (neverReadHead == 0 ? quote(confirm) + (skipSeq == 0 ? "" : ",\"needs\":"
                    + quote(LOCKED + (trade ? "<buyer>,<seller>" : "<user>[,<user>] or " + LOCKED + NO_ACCOUNT)))
                    : quote(NEVER_READ.formatted(check.term, check.checkTimeUs, HEAD_HERE)) + ",\"type\":"
                    + quote("put the number " + neverReadHead + " in place of " + HEAD_HERE))
                    + ",\"effect\":" + quote(effect) + "}";
        }
    }

    /** What a state allows: the choices, and why the rest is not one. */
    record Exits(List<Choice> choices, List<String> refused) { }

    private CoreHaltExit() {
    }

    public static int runFeed(final String[] args) {
        return run(parse(true, args));
    }

    public static int runStartCheck(final String[] args) {
        return run(parse(false, args));
    }

    static Request parse(final boolean feed, final String[] args) {
        if (args.length > (feed ? 2 : 1) || args.length > 0 && (args[0].isBlank() || args[0].startsWith("--"))) {
            return null;
        }
        if (args.length < 2) {
            return new Request(feed, args.length == 0 ? null : args[0], null);
        }
        final List<Long> accounts = accounts(args[1]);
        return accounts == null ? null : new Request(true, args[0], accounts);
    }

    /** The accounts of a {@link #LOCKED} argument, or null when it is not one. */
    private static List<Long> accounts(final String arg) {
        if (!arg.startsWith(LOCKED)) {
            return null;
        }
        final String value = arg.substring(LOCKED.length());
        if (value.equals(NO_ACCOUNT)) {
            return List.of();
        }
        if (!value.matches("[1-9][0-9]{0,17}(,[1-9][0-9]{0,17})*")) {
            return null;
        }
        return java.util.Arrays.stream(value.split(",")).map(Long::valueOf).toList();
    }

    private static int run(final Request request) {
        if (request == null) {
            System.err.println("usage: " + FEED + " [<confirmation> [" + LOCKED + "<user>,<user>|" + NO_ACCOUNT + "]] | " + START
                    + " [<confirmation>]; without a confirmation it changes nothing and prints the choices");
            return BridgeMain.EXIT_USAGE;
        }
        return AdminSession.fromEnv(TOOL, (driverChoice, config) -> run(request, driverChoice, config, System::getenv, System.out));
    }

    static int run(final Request request, final CoreDumpDriver driverChoice, final BridgeConfig config,
                   final Function<String, String> env, final PrintStream out) {
        final Conversation talk = new Conversation(request);
        return AdminSession.run(TOOL, "aeron-aehaltexit", driverChoice, config, env, talk,
                link -> converse(link, talk, Waits.REAL, out),
                () -> talk.unanswered(out));
    }

    // ---------------------------------------------------------------- what a state allows

    private static final String GONE = "If the match engine's journal does not have those entries any more, no command helps:"
            + " restore the core from a newer backup, or start again with a new genesis";

    static final String HEAD_HERE = "<head>";
    private static final String NEVER_READ = "pass:MATCH:%s:%s:never-read:%s";

    static Exits feedExits(final State s) {
        final List<Choice> choices = new ArrayList<>();
        final List<String> refused = new ArrayList<>();
        if (s.behindCause != CoreBehindCause.NONE) {
            refused.add("the core is behind its match engine or its money database (" + s.behindCause + "): the feed stays"
                    + " stopped, no command leaves that state");
            return new Exits(choices, refused);
        }
        final String gate = " The order entry gate keeps BRIDGE_HALT until an ADMIN session opens it.";
        switch (s.latchReason) {
            case NONE:
                break;
            case SOURCE_SCHEMA:
            case SETTLE_REFUSED:
                if (s.skipSeq != 0) {
                    choices.add(new Choice("skip:" + s.latchReason + ":" + s.skipSeq + ":" + s.skipTradeId,
                            "SKIPS match journal entry " + s.skipSeq + " for good: " + (s.skipTradeId != 0
                                    ? "it is a trade " + (s.latchReason == FeedHaltReason.SETTLE_REFUSED
                                    ? "this core read and refused" : "this core cannot read") + " (" + s.skipTradeId
                                    + " is the next it expects) and is never settled"
                                    + " here; no money moves for it. Its buyer and seller keep the balances and holds they"
                                    + " have now; when those orders end in the match engine their holds are released, so both"
                                    + " users then differ from the match engine's record until somebody corrects them by hand."
                                    + " Lock both accounts for withdrawals and new orders first (account-lock), so that nobody"
                                    + " takes out what is owed to the other. " + (s.latchReason == FeedHaltReason.SETTLE_REFUSED
                                    ? "Every member's MATCH TRADE REFUSED line names them" : "The match engine's journal names"
                                    + " them: entry " + s.skipSeq)
                                    : "it is not a trade; what it says (an order's end, a command's outcome) is never applied"
                                    + " here; when it is the book of an added market, that market never opens. When it names an"
                                    + " order, lock the account of that order for withdrawals and new orders first; the match"
                                    + " engine's journal names it: entry " + s.skipSeq)
                                    + ". The feed goes on with entry " + (s.skipSeq + 1) + "." + completes(s) + gate,
                            s.latchReason, s.skipSeq, s.skipTradeId != 0,
                            after -> after.feedCursor >= s.skipSeq && !sameLatch(s, after)));
                } else {
                    choices.add(new Choice("clear:" + s.latchReason + ":" + s.latchLogPosition,
                            "clears the halt and skips nothing: the feed goes on with entry " + (s.feedCursor + 1)
                                    + ", and stops again if that entry is still refused." + gate,
                            s.latchReason, 0L, false, after -> !sameLatch(s, after)));
                }
                break;
            default:
                refused.add(s.latchReason + ": the match engine is not the one this core was bound to; only a new genesis ends"
                        + " it");
        }
        if (s.gapOpen()) {
            long expected = s.gapOverflow ? s.overflowExpectedSeq : Long.MAX_VALUE;
            long seen = s.gapOverflow ? s.overflowSeenSeq : 0L;
            for (final Gap g : s.gaps) {
                expected = Math.min(expected, g.expectedSeq);
                seen = Math.max(seen, g.seenSeq);
            }
            choices.add(new Choice("clear:GAP:" + expected + ":" + seen,
                    "forgets the open gaps (entry " + expected + " expected, " + seen + " seen) and skips nothing: the feed"
                            + " goes on with entry " + (s.feedCursor + 1) + ", and stops again if that entry is still missing. "
                            + GONE + "." + gate,
                    FeedHaltReason.GAP, 0L, false, after -> !after.gapOverflow
                            && after.gaps.stream().allMatch(g -> g.logPosition > s.asOfLogPosition)));
        }
        if (choices.isEmpty() && refused.isEmpty()) {
            refused.add("the feed is not halted");
        }
        return new Exits(choices, refused);
    }

    /** What the skip does to an open start check: the entry can be the last one its match part waits for. */
    private static String completes(final State s) {
        if (!s.matchOpen || s.matchOlder || s.unreadHead != s.skipSeq) {
            return "";
        }
        if (s.checksDropped) {
            return " It is the last entry the match engine reported: after the skip an operator can pass the match part of the"
                    + " start check.";
        }
        return " It is the last entry the match engine reported, so the skip also completes the match part of the start check"
                + (s.matchHead < 0 ? " as soon as the match engine answers for the newest check"
                : "; the " + (s.moneyOpen ? "money part and the " : "") + "operator's pass stay" + (s.moneyOpen ? "" : "s")
                + " open") + ".";
    }

    private static boolean sameLatch(final State before, final State after) {
        return after.latchReason == before.latchReason && after.latchLogPosition == before.latchLogPosition;
    }

    static Exits startCheckExits(final State s) {
        final List<Choice> choices = new ArrayList<>();
        final List<String> refused = new ArrayList<>();
        final Check newest = s.newest();
        if (s.behindCause != CoreBehindCause.NONE) {
            refused.add("the core is behind its match engine or its money database (" + s.behindCause + "): no command leaves"
                    + " that state");
        } else if (newest == null) {
            refused.add("no start check is open");
        } else {
            if (s.matchOpen) {
                if (s.matchOlder) {
                    refused.add("MATCH: the match engine is older than this core (head " + s.matchHead + ")");
                } else if (s.unreadHead != 0) {
                    final String entries = "entries " + (s.feedCursor + 1) + " to " + s.unreadHead;
                    refused.add("MATCH: the match engine reported head " + s.unreadHead + " and the feed is at " + s.feedCursor
                            + ": " + entries + " are not read, and they could still prove that this core lost orders. An"
                            + " ordinary pass is refused. The part passes by itself when the feed gets there"
                            + (s.gapOpen() || s.latchReason != FeedHaltReason.NONE ? "; the feed is halted, see " + FEED : ""));
                    choices.add(pass(s, newest, StartCheckPart.MATCH, s.unreadHead, "ONLY when it is certain that match journal "
                            + entries + " will never come: you state that they will never be read. The trades in those entries"
                            + " will be missing in the books: no money moves for them here, and nobody is told if this core lost"
                            + " orders. It moves no feed: if that head was wrong, the feed goes on with entry "
                            + (s.feedCursor + 1) + "; if the entries are gone and the match engine goes on after them, the feed"
                            + " stops again at its next entry, and then only a newer backup or a new genesis helps"));
                } else {
                    choices.add(pass(s, newest, StartCheckPart.MATCH, 0L, "passes the match part of the start check"
                            + (s.matchHead < 0 ? " although the match engine did not answer" : "") + ": if this core lost orders"
                            + " the match engine still has, nobody is told before the exchange takes orders again"));
                }
            }
            if (s.moneyOpen) {
                if (s.moneyOlder) {
                    refused.add("MONEY: the money database and this core do not agree");
                } else {
                    choices.add(pass(s, newest, StartCheckPart.MONEY, 0L, "passes the money part of the start check"
                            + (s.moneyAnswered ? "" : " although the money database did not answer") + ": if this core lost"
                            + " deposits, withdrawals or trades the money database still has, nobody is told before the"
                            + " exchange takes orders and withdrawals again"));
                }
            }
            if (s.matchOpen || s.moneyOpen) {
                refused.add("OPERATOR: the last part, after the others have passed");
            } else {
                choices.add(new Choice(confirm(newest, StartCheckPart.OPERATOR), "OPENS the exchange: the whole core had"
                        + " stopped, its match engine and its money database answered or were passed, and orders and"
                        + " withdrawals are taken again. Read /health of EVERY core member first: one that says \"possible loss"
                        + " of acknowledged data\", or one that cannot be read, means that the last seconds before the stop can"
                        + " be missing, and a person decides whether to go on. It closes every open check.",
                        null, 0L, false, StartCheckPart.OPERATOR, newest, 0L, after -> after.newest() == null));
            }
        }
        return new Exits(choices, refused);
    }

    private static Choice pass(final State s, final Check check, final StartCheckPart part, final long neverReadHead,
                               final String effect) {
        final boolean last = part == StartCheckPart.MATCH ? !s.moneyOpen : !s.matchOpen;
        return new Choice(neverReadHead == 0 ? confirm(check, part)
                : NEVER_READ.formatted(check.term, check.checkTimeUs, neverReadHead),
                effect + "." + (last ? " The start check then waits for the operator's pass." : " The other part stays open."),
                null, 0L, false, part, check, neverReadHead,
                after -> (neverReadHead == 0 || after.gaveUpHead == neverReadHead) && (after.newest() == null
                        || check.equals(after.newest()) && !(part == StartCheckPart.MATCH ? after.matchOpen : after.moneyOpen)));
    }

    private static String confirm(final Check check, final StartCheckPart part) {
        return "pass:" + part + ":" + check.term + ":" + check.checkTimeUs;
    }

    // ---------------------------------------------------------------- the conversation

    static int converse(final AdminSession.Link link, final Conversation talk, final Waits waits, final PrintStream out) {
        talk.link = link;
        talk.waits = waits;
        talk.before = talk.read();
        if (talk.before == null) {
            return talk.unanswered(out);
        }
        final Exits exits = talk.request.feed ? feedExits(talk.before) : startCheckExits(talk.before);
        if (talk.request.confirm == null) {
            out.println("{\"command\":" + quote(talk.request.command()) + ",\"state\":" + talk.before.json() + ",\"choices\":"
                    + exits.choices.stream().map(Choice::json).collect(Collectors.joining(",", "[", "]")) + ",\"refused\":"
                    + exits.refused.stream().map(CoreHaltExit::quote).collect(Collectors.joining(",", "[", "]")) + "}");
            return EXIT_OK;
        }
        final Choice choice = exits.choices.stream().filter(c -> c.confirm.equals(talk.request.confirm)).findFirst()
                .orElse(null);
        if (choice == null) {
            return talk.end("NOT_SENT", "nothing was sent: the state read now has no choice with that confirmation"
                    + (exits.refused.isEmpty() ? "" : " (" + String.join("; ", exits.refused) + ")")
                    + ". Run it without an argument to see the choices", EXIT_NOT_SENT, out);
        }
        talk.effect = choice.effect;
        final String unsafe = notLocked(choice, talk);
        if (talk.silent) {
            return talk.unanswered(out);
        }
        if (unsafe != null) {
            return talk.end("NOT_SENT", "nothing was sent: " + unsafe, EXIT_NOT_SENT, out);
        }
        talk.send(choice);
        if (!talk.await(() -> talk.answer != null)) {
            return talk.unanswered(out);
        }
        if (!talk.accepted) {
            return talk.end("REFUSED", "the core refused it: nothing changed", EXIT_CORE_REFUSED, out);
        }
        talk.after = talk.read();
        if (talk.after == null || !choice.done.apply(talk.after)) {
            return talk.end("NOT_CONFIRMED", talk.after == null ? "the core took it, and the state did not come afterwards"
                    : "the core took it, and the state read afterwards does not show it", EXIT_NOT_CONFIRMED, out);
        }
        return talk.end("DONE", talk.duplicate ? "it was done already" : "done", EXIT_OK, out);
    }

    /** Why the accounts of this choice do not allow it, or null: they are locked, or it skips nothing. Asks the core. */
    private static String notLocked(final Choice choice, final Conversation talk) {
        final List<Long> accounts = talk.request.accounts;
        if (choice.skipSeq == 0) {
            return accounts == null ? null : LOCKED + " belongs to a skip, and this skips nothing: leave it out";
        }
        if (choice.trade && (accounts == null || accounts.size() != 2)) {
            return "a skip of a trade needs " + LOCKED + "<buyer>,<seller>, both locked for withdrawals and new orders before it."
                    + " Match journal entry " + choice.skipSeq + " names them";
        }
        if (accounts == null) {
            return "a skip needs " + LOCKED + " with the accounts match journal entry " + choice.skipSeq + " names, locked for"
                    + " withdrawals and new orders before it, or " + LOCKED + NO_ACCOUNT + " when it names none";
        }
        final List<String> open = new ArrayList<>();
        for (final long user : accounts) {
            final CoreAccountLock.State lock = talk.lockOf(user);
            if (lock == null) {
                talk.silent = true;
                return null;
            }
            talk.locks.add(lock);
            if (!lock.known()) {
                open.add("user " + user + " has no account in this core");
            } else if (!lock.withdrawals() || !lock.orders()) {
                open.add("user " + user + " is not locked for " + (lock.withdrawals() ? "new orders" : lock.orders() ? "withdrawals"
                        : "withdrawals and new orders"));
            }
        }
        return open.isEmpty() ? null : String.join("; ", open);
    }

    /** The frames of one command, decoupled from Aeron so a test drives it with a real engine or hand-built answers. */
    static final class Conversation implements EgressListener {

        private final Request request;
        private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final AdminAckDecoder adminAck = new AdminAckDecoder();
        private final OrderRejectDecoder reject = new OrderRejectDecoder();
        private final HaltStateDecoder haltState = new HaltStateDecoder();
        private final UserBalancesDecoder balances = new UserBalancesDecoder();
        private final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        private final IdleStrategy idle = new BackoffIdleStrategy();
        private final long commandCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE - 1_000_000);
        private AdminSession.Link link;
        private Waits waits;
        private long nextKeepAliveWallMs;
        /** Every read has its own id, so an answer to an earlier one is never taken for the state after the command. */
        private long readCorr = commandCorr;
        private long firstReadCorr;
        private State state;
        private String readRefusal;
        private CoreAccountLock.State lock;
        private final List<CoreAccountLock.State> locks = new ArrayList<>();
        /** The core did not say how an account is locked. */
        private boolean silent;

        private State before;
        private State after;
        private String effect;
        private boolean sent;
        private String answer;
        private boolean accepted;
        private boolean duplicate;

        Conversation(final Request request) {
            this.request = request;
        }

        private boolean await(final BooleanSupplier arrived) {
            final long until = System.currentTimeMillis() + waits.answerMs;
            while (!arrived.getAsBoolean()) {
                if (System.currentTimeMillis() > until) {
                    return false;
                }
                poll();
            }
            return true;
        }

        private void poll() {
            final long wallMs = System.currentTimeMillis();
            if (wallMs >= nextKeepAliveWallMs) {
                nextKeepAliveWallMs = wallMs + KEEP_ALIVE_MS;
                link.keepAlive();
            }
            idle.idle(link.poll());
        }

        /** The core's state now, or null when no answer came. */
        private State read() {
            state = null;
            ask(corr -> new RequestHaltStateEncoder().wrapAndApplyHeader(buf, 0, headerEnc).correlationId(corr).encodedLength(),
                    () -> state != null);
            return state;
        }

        /** How the core has locked an account now, or null when no answer came. */
        private CoreAccountLock.State lockOf(final long user) {
            lock = null;
            ask(corr -> new RequestUserBalancesEncoder().wrapAndApplyHeader(buf, 0, headerEnc).correlationId(corr).userId(user)
                    .encodedLength(), () -> lock != null && lock.user() == user);
            return lock;
        }

        private void ask(final LongToIntFunction frame, final BooleanSupplier arrived) {
            firstReadCorr = readCorr + 1;
            final long until = System.currentTimeMillis() + waits.answerMs;
            long nextReadWallMs = 0L;
            while (!arrived.getAsBoolean() && readRefusal == null) {
                final long wallMs = System.currentTimeMillis();
                if (wallMs > until) {
                    return;
                }
                if (wallMs >= nextReadWallMs) {
                    nextReadWallMs = wallMs + waits.readAgainMs;
                    offer(link, buf, MessageHeaderEncoder.ENCODED_LENGTH + frame.applyAsInt(++readCorr), until);
                }
                poll();
            }
        }

        private void send(final Choice choice) {
            final int length;
            if (choice.part == null) {
                final FeedLatchClearEncoder c = new FeedLatchClearEncoder();
                c.wrapAndApplyHeader(buf, 0, headerEnc).correlationId(commandCorr).haltReason(choice.latch)
                        .journalSeq(choice.skipSeq);
                length = c.encodedLength();
            } else {
                final StartCheckPassEncoder p = new StartCheckPassEncoder();
                p.wrapAndApplyHeader(buf, 0, headerEnc).correlationId(commandCorr).term(choice.check.term)
                        .checkTimeUs(choice.check.checkTimeUs).part(choice.part).neverReadHead(choice.neverReadHead);
                length = p.encodedLength();
            }
            System.err.println(TOOL + ": sending " + choice.confirm + " as request " + commandCorr);
            sent = true;
            offer(link, buf, MessageHeaderEncoder.ENCODED_LENGTH + length, System.currentTimeMillis() + waits.answerMs);
        }

        /** The core was lost or silent; what that means depends on how far the command got. */
        int unanswered(final PrintStream out) {
            if (readRefusal != null && !sent) {
                System.err.println(TOOL + ": the core refused to show its state: " + readRefusal + "; nothing was sent");
                return EXIT_CORE_REFUSED;
            }
            if (accepted) {
                return end("NOT_CONFIRMED", "the core took it, and was lost before the state came", EXIT_NOT_CONFIRMED, out);
            }
            if (sent) {
                return end("UNKNOWN", "no answer: it is NOT KNOWN whether the core took it. Run it without an argument to see"
                        + " the state", EXIT_NO_ANSWER, out);
            }
            System.err.println(TOOL + ": no answer from the core; nothing was sent");
            return EXIT_NO_ANSWER;
        }

        private int end(final String outcome, final String message, final int exit, final PrintStream out) {
            out.println("{\"command\":" + quote(request.command()) + ",\"confirm\":" + quote(request.confirm)
                    + ",\"outcome\":" + quote(outcome) + ",\"message\":" + quote(message) + ",\"effect\":"
                    + (effect == null ? "null" : quote(effect)) + ",\"accounts\":"
                    + locks.stream().map(CoreAccountLock.State::json).collect(Collectors.joining(",", "[", "]"))
                    + ",\"requestId\":" + (sent ? commandCorr : "null")
                    + ",\"atUnixMs\":" + System.currentTimeMillis() + ",\"answer\":" + (answer == null ? "null" : answer)
                    + ",\"before\":" + (before == null ? "null" : before.json()) + ",\"after\":"
                    + (after == null ? "null" : after.json()) + "}");
            System.err.println(TOOL + ": " + outcome + ": " + message);
            return exit;
        }

        private boolean isRead(final long correlationId) {
            return correlationId >= firstReadCorr && correlationId <= readCorr;
        }

        @Override
        public void onMessage(final long clusterSessionId, final long timestamp, final DirectBuffer buffer, final int offset,
                              final int length, final Header aeronHeader) {
            if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case AdminAckDecoder.TEMPLATE_ID:
                    adminAck.wrapAndApplyHeader(buffer, offset, header);
                    if (sent && adminAck.correlationId() == commandCorr) {
                        final int result = adminAck.resultRaw();
                        duplicate = result == AdminResult.DUPLICATE.value();
                        accepted = duplicate || result == AdminResult.ACCEPTED.value();
                        answer = answer(adminResult(result), adminAck.reason());
                    }
                    break;
                case OrderRejectDecoder.TEMPLATE_ID:
                    reject.wrapAndApplyHeader(buffer, offset, header);
                    if (sent && reject.correlationId() == commandCorr) {
                        answer = answer("REJECTED", reject.reasonRaw());
                    } else if (isRead(reject.correlationId())) {
                        readRefusal = reason(reject.reasonRaw());
                    }
                    break;
                case HaltStateDecoder.TEMPLATE_ID:
                    haltState.wrapAndApplyHeader(buffer, offset, header);
                    if (isRead(haltState.correlationId())) {
                        state = decode(haltState, buffer, offset + MessageHeaderDecoder.ENCODED_LENGTH);
                    }
                    break;
                case UserBalancesDecoder.TEMPLATE_ID:
                    balances.wrapAndApplyHeader(buffer, offset, header);
                    if (isRead(balances.correlationId())) {
                        lock = CoreAccountLock.State.of(balances);
                    }
                    break;
                default:
                    break;
            }
        }

        private static String answer(final String result, final int reasonRaw) {
            return "{\"result\":" + quote(result) + ",\"reason\":" + quote(reason(reasonRaw)) + "}";
        }
    }

    private static State decode(final HaltStateDecoder d, final DirectBuffer buffer, final int body) {
        final int gate = buffer.getInt(body + HaltStateDecoder.gateReasonsEncodingOffset(), java.nio.ByteOrder.LITTLE_ENDIAN);
        final List<Gap> gaps = new ArrayList<>();
        final List<Check> checks = new ArrayList<>();
        for (final HaltStateDecoder.GapsDecoder g : d.gaps()) {
            gaps.add(new Gap(g.bridgeIdentity(), g.expectedSeq(), g.seenSeq(), g.logPosition()));
        }
        for (final HaltStateDecoder.ChecksDecoder c : d.checks()) {
            checks.add(new Check(c.term(), c.checkTimeUs(), c.feedCursor(), c.moneySeq()));
        }
        return new State(d.asOfLogPosition(), gate, d.feedCursor(), d.latchReason(), d.latchExpectedSeq(), d.latchSeenSeq(),
                d.skipSeq(), d.skipTradeId(), d.latchLogPosition(), d.gapOverflow() == BoolFlag.TRUE, d.overflowExpectedSeq(),
                d.overflowSeenSeq(), d.openParts().match(), d.openParts().money(), d.olderParts().match(),
                d.olderParts().money(), d.openParts().operatorPass(), d.checksDropped() == BoolFlag.TRUE, d.matchHead(),
                d.moneyAnswered() == BoolFlag.TRUE,
                d.behindCause(), d.unreadHead(), d.gaveUpHead(), d.gaveUpCursor(), d.gaveUpAtUs(), List.copyOf(gaps), List.copyOf(checks));
    }

    private static String gateNames(final int raw) {
        final List<String> names = new ArrayList<>();
        for (int bit = 0; bit < 32; bit++) {
            if ((raw & (1 << bit)) != 0) {
                names.add(quote(gateName(bit)));
            }
        }
        return names.stream().collect(Collectors.joining(",", "[", "]"));
    }

    private static String gateName(final int code) {
        for (final GateReason r : GateReason.values()) {
            if (r != GateReason.NULL_VAL && r.value() == code) {
                return r.name();
            }
        }
        return "UNKNOWN_" + code;
    }

    private static String quote(final String s) {
        final StringBuilder b = new StringBuilder("\"");
        for (final char c : s.toCharArray()) {
            if (c == '"' || c == '\\') {
                b.append('\\').append(c);
            } else if (c < ' ') {
                b.append(String.format("\\u%04x", (int) c));
            } else {
                b.append(c);
            }
        }
        return b.append('"').toString();
    }
}
