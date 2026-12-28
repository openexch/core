// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.AccountLockReason;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.RequestUserBalancesEncoder;
import com.openexchange.core.infrastructure.generated.SetAccountLockEncoder;
import com.openexchange.core.infrastructure.generated.UserBalancesDecoder;
import io.aeron.cluster.client.EgressListener;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.PrintStream;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntSupplier;

import static com.openexchange.core.bridge.AdminSession.EXIT_CORE_REFUSED;
import static com.openexchange.core.bridge.AdminSession.EXIT_NO_ANSWER;
import static com.openexchange.core.bridge.AdminSession.EXIT_OK;
import static com.openexchange.core.bridge.AdminSession.adminResult;
import static com.openexchange.core.bridge.AdminSession.offer;
import static com.openexchange.core.bridge.AdminSession.positive;
import static com.openexchange.core.bridge.AdminSession.reason;

/**
 * The operator's lock of one account, sent with an ADMIN key: {@code account-lock} blocks withdrawals, new orders or both,
 * {@code account-unlock} takes blocks away and wants the user number twice.
 *
 * <p>{@code SetAccountLock} carries the whole lock of an account. So the command reads the lock first, shows it, and sends the
 * new one with the version it read: when somebody else changed it in between, the core refuses. {@code account-lock} never
 * takes a block away: an account that is blocked for more than asked is left as it is and the command says so. When the
 * account is as asked already, nothing is sent and that is a success. After the command the lock is read again.</p>
 *
 * <p>Exit codes: {@code 0} the account is as asked, read back from the core; {@code 3} no answer; {@code 4} the core refused;
 * {@code 5} the core took the command and the read-back says otherwise or did not come; {@code 6} nothing was sent: the
 * account does not exist, or a block would have gone; {@code 64} usage; {@code 78} a refused setting; {@code 1} no active
 * external media driver. The settings are those of {@link CoreOrderDump}.</p>
 */
public final class CoreAccountLock {

    static final String USAGE_LOCK = "usage: account-lock <userId> withdrawals|orders|withdrawals,orders"
            + " UNSETTLED_DEBT|SUSPECTED_ABUSE|OPERATOR";
    static final String USAGE_UNLOCK = "usage: account-unlock <userId> <userId again> [withdrawals|orders]";
    static final int EXIT_NOT_CONFIRMED = 5;
    static final int EXIT_NOT_SENT = 6;

    private static final String TOOL = "CoreAccountLock";
    private static final long KEEP_ALIVE_MS = 500;

    /** How long to wait for each answer, and before a read is sent again. */
    record Waits(long answerMs, long readAgainMs) {
        static final Waits REAL = new Waits(30_000, 2_000);
    }

    /** What the core says about one account's lock. */
    record State(long user, boolean known, boolean withdrawals, boolean orders, AccountLockReason reason, long version) {

        static State of(final UserBalancesDecoder d) {
            return new State(d.userId(), d.known() == BoolFlag.TRUE, d.withdrawalsBlocked() == BoolFlag.TRUE,
                    d.newOrdersBlocked() == BoolFlag.TRUE, d.lockReason(), d.lockVersion());
        }

        String json() {
            return "{\"userId\":" + user + ",\"known\":" + known + ",\"withdrawalsBlocked\":" + withdrawals
                    + ",\"newOrdersBlocked\":" + orders + ",\"reason\":\"" + reason + "\",\"lockVersion\":" + version + "}";
        }

        private String describe() {
            return "user=" + user + (known ? " withdrawals=" + (withdrawals ? "BLOCKED" : "open") + " newOrders="
                    + (orders ? "BLOCKED" : "open") + " reason=" + reason + " lockVersion=" + version : " has no account");
        }
    }

    /** One parsed command line: the blocks to set or to take away; {@code reason} NONE for an unlock. */
    record Request(boolean lock, long user, boolean withdrawals, boolean orders, AccountLockReason reason) {

        /** The lock to send for an account that is locked as {@code now}: an unlock keeps the reason of what stays. */
        State wanted(final State now) {
            final boolean w = lock ? withdrawals : now.withdrawals && !withdrawals;
            final boolean o = lock ? orders : now.orders && !orders;
            return new State(user, true, w, o, !w && !o ? AccountLockReason.NONE : lock ? reason : now.reason, now.version + 1);
        }
    }

    private CoreAccountLock() {
    }

    public static int runLock(final String[] args) {
        return run(parseLock(args), USAGE_LOCK);
    }

    public static int runUnlock(final String[] args) {
        return run(parseUnlock(args), USAGE_UNLOCK);
    }

    static Request parseLock(final String[] args) {
        final long user = args.length == 3 ? positive(args[0]) : 0L;
        if (user == 0) {
            return null;
        }
        final boolean both = args[1].equals("withdrawals,orders");
        final boolean withdrawals = both || args[1].equals("withdrawals");
        final boolean orders = both || args[1].equals("orders");
        if (!withdrawals && !orders) {
            return null;
        }
        return switch (args[2]) {
            case "UNSETTLED_DEBT", "SUSPECTED_ABUSE", "OPERATOR" -> new Request(true, user, withdrawals, orders,
                    AccountLockReason.valueOf(args[2]));
            default -> null;
        };
    }

    static Request parseUnlock(final String[] args) {
        final long user = args.length == 2 || args.length == 3 ? positive(args[0]) : 0L;
        if (user == 0 || !args[0].equals(args[1])) {
            return null;
        }
        if (args.length == 2) {
            return new Request(false, user, true, true, AccountLockReason.NONE);
        }
        return switch (args[2]) {
            case "withdrawals" -> new Request(false, user, true, false, AccountLockReason.NONE);
            case "orders" -> new Request(false, user, false, true, AccountLockReason.NONE);
            default -> null;
        };
    }

    private static int run(final Request request, final String usage) {
        if (request == null) {
            System.err.println(usage);
            return BridgeMain.EXIT_USAGE;
        }
        return AdminSession.fromEnv(TOOL, (driverChoice, config) -> run(request, driverChoice, config, System::getenv, System.out));
    }

    static int run(final Request request, final CoreDumpDriver driverChoice, final BridgeConfig config,
                   final Function<String, String> env, final PrintStream out) {
        final Conversation talk = new Conversation(request.user);
        return AdminSession.run(TOOL, "aeron-aeaccountlock", driverChoice, config, env, talk,
                link -> converse(link, request, talk, Waits.REAL, out), () -> talk.unanswered(out));
    }

    static int converse(final AdminSession.Link link, final Request request, final Conversation talk, final Waits waits,
                        final PrintStream out) {
        talk.link = link;
        talk.waits = waits;
        final State before = talk.read();
        if (before == null) {
            return talk.unanswered(out);
        }
        out.println("before: " + before.describe());
        if (!before.known) {
            return notSent("user " + request.user + " has no account in this core", out);
        }
        final State wanted = request.wanted(before);
        if (request.lock && (before.withdrawals && !wanted.withdrawals || before.orders && !wanted.orders)) {
            return notSent("the account is blocked for more than that, and a lock takes no block away. Name both, or use"
                    + " account-unlock", out);
        }
        if (same(before, wanted)) {
            out.println("done: nothing to do, the account is like that already");
            return EXIT_OK;
        }
        out.println("request: " + (request.lock ? "account-lock " : "account-unlock ") + wanted.describe() + " expectedLockVersion="
                + before.version + " requestId=" + talk.requestIdHigh + ":" + talk.requestIdLow);
        talk.send(before, wanted);
        if (talk.answer == null) {
            return talk.unanswered(out);
        }
        out.println("answer: " + talk.answer);
        if (!talk.accepted) {
            if (talk.stale) {
                out.println("somebody else changed the lock in between: nothing was changed by this command. Look at it again");
            }
            return EXIT_CORE_REFUSED;
        }
        final State after = talk.read();
        if (after == null) {
            return talk.unanswered(out);
        }
        out.println("after: " + after.describe());
        if (!same(after, wanted) || after.version != wanted.version) {
            out.println("NOT CONFIRMED: the core took it, and the account does not look as asked");
            return EXIT_NOT_CONFIRMED;
        }
        out.println("done");
        return EXIT_OK;
    }

    private static boolean same(final State a, final State b) {
        return a.withdrawals == b.withdrawals && a.orders == b.orders && a.reason == b.reason;
    }

    private static int notSent(final String why, final PrintStream out) {
        out.println("NOT SENT: " + why);
        return EXIT_NOT_SENT;
    }

    /** The frames of one command, decoupled from Aeron so a test drives it with a real engine. */
    static final class Conversation implements EgressListener {

        private final long user;
        private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final AdminAckDecoder adminAck = new AdminAckDecoder();
        private final OrderRejectDecoder reject = new OrderRejectDecoder();
        private final UserBalancesDecoder balances = new UserBalancesDecoder();
        private final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        private final IdleStrategy idle = new BackoffIdleStrategy();
        private final long commandCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE - 1_000_000);
        private final long requestIdHigh = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
        private final long requestIdLow = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
        private AdminSession.Link link;
        private Waits waits;
        private long nextKeepAliveWallMs;
        /** Every read has its own id, so an answer to an earlier one is never taken for the state after the command. */
        private long corr = commandCorr;
        private long firstReadCorr;
        private State state;
        private String readRefusal;
        private boolean sent;
        private String answer;
        private boolean accepted;
        private boolean stale;

        Conversation(final long user) {
            this.user = user;
        }

        /** The account's lock now, or null when no answer came. */
        private State read() {
            state = null;
            firstReadCorr = corr + 1;
            ask(waits.readAgainMs, () -> new RequestUserBalancesEncoder().wrapAndApplyHeader(buf, 0, headerEnc).correlationId(++corr)
                    .userId(user).encodedLength(), () -> state != null || readRefusal != null);
            return state;
        }

        /** Sent once: whether a silent core took it is seen by reading the lock, not by sending it again. */
        private void send(final State before, final State wanted) {
            sent = true;
            ask(waits.answerMs * 2, () -> new SetAccountLockEncoder().wrapAndApplyHeader(buf, 0, headerEnc).correlationId(commandCorr)
                    .requestIdHigh(requestIdHigh).requestIdLow(requestIdLow).userId(user).expectedLockVersion(before.version)
                    .blockWithdrawals(wanted.withdrawals ? BoolFlag.TRUE : BoolFlag.FALSE)
                    .blockNewOrders(wanted.orders ? BoolFlag.TRUE : BoolFlag.FALSE).reason(wanted.reason).encodedLength(),
                    () -> answer != null);
        }

        private void ask(final long againMs, final IntSupplier frame, final BooleanSupplier arrived) {
            final long until = System.currentTimeMillis() + waits.answerMs;
            long nextSendWallMs = 0L;
            while (!arrived.getAsBoolean()) {
                final long wallMs = System.currentTimeMillis();
                if (wallMs > until) {
                    return;
                }
                if (wallMs >= nextSendWallMs) {
                    nextSendWallMs = wallMs + againMs;
                    offer(link, buf, MessageHeaderEncoder.ENCODED_LENGTH + frame.getAsInt(), until);
                }
                if (wallMs >= nextKeepAliveWallMs) {
                    nextKeepAliveWallMs = wallMs + KEEP_ALIVE_MS;
                    link.keepAlive();
                }
                idle.idle(link.poll());
            }
        }

        /** The core was lost, silent or refused a read; what that means depends on how far the command got. */
        int unanswered(final PrintStream out) {
            if (accepted) {
                out.println("NOT CONFIRMED: the core took it, and the account's state did not come afterwards");
                return EXIT_NOT_CONFIRMED;
            }
            if (sent) {
                System.err.println(TOOL + ": no answer: it is NOT KNOWN whether the core took it. Repeat the command: it reads the"
                        + " account first, and a repeat changes nothing when the first one was applied");
                return EXIT_NO_ANSWER;
            }
            System.err.println(TOOL + (readRefusal == null ? ": no answer from the core" : ": the core refused to show the account: "
                    + readRefusal) + "; nothing was sent");
            return readRefusal == null ? EXIT_NO_ANSWER : EXIT_CORE_REFUSED;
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
                        accepted = result == AdminResult.ACCEPTED.value() || result == AdminResult.DUPLICATE.value();
                        stale = result == AdminResult.STALE.value();
                        answer = "result=" + adminResult(result) + " reason=" + reason(adminAck.reason()) + " lockVersion="
                                + adminAck.configVersion();
                    }
                    break;
                case OrderRejectDecoder.TEMPLATE_ID:
                    reject.wrapAndApplyHeader(buffer, offset, header);
                    if (sent && reject.correlationId() == commandCorr) {
                        answer = "refused reason=" + reason(reject.reasonRaw());
                    } else if (isRead(reject.correlationId())) {
                        readRefusal = reason(reject.reasonRaw());
                    }
                    break;
                case UserBalancesDecoder.TEMPLATE_ID:
                    balances.wrapAndApplyHeader(buffer, offset, header);
                    if (isRead(balances.correlationId()) && balances.userId() == user) {
                        state = State.of(balances);
                    }
                    break;
                default:
                    break;
            }
        }

        private boolean isRead(final long correlationId) {
            return correlationId >= firstReadCorr && correlationId <= corr;
        }
    }
}
