// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.AccountLock;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.Market;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.RequestUserBalancesDecoder;
import com.openexchange.core.infrastructure.generated.SetAccountLockDecoder;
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
import java.util.function.IntConsumer;
import java.util.function.IntPredicate;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** {@code account-lock} and {@code account-unlock} against a real engine: what they show, send, and leave alone. */
public class CoreAccountLockTest {

    private static final long USER = 7;
    private static final CoreAccountLock.Waits SHORT = new CoreAccountLock.Waits(200, 40);

    /** One core, the frames it answers, and a hook before each frame is applied. */
    private static final class Core implements AdminSession.Link {
        final CoreEngine engine = new CoreEngine(ClusterTime.of(java.util.concurrent.TimeUnit.MICROSECONDS));
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
        final ArrayDeque<byte[]> replies = new ArrayDeque<>();
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        CoreAccountLock.Conversation talk;
        long position = 1_000L;
        long now = 1_700_000_000_000_000L;
        int frames;
        int commands;
        IntPredicate lose = n -> false;
        IntConsumer before = n -> { };

        Core() {
            engine.setEventSink(new CoreEventPublisher((buffer, offset, length, channel, routing) -> {
                if (routing == CoreEventPublisher.Routing.ORIGIN) {
                    final byte[] frame = new byte[length];
                    buffer.getBytes(offset, frame);
                    replies.add(frame);
                }
            }));
            step();
            final CoreConfigCommand c = new CoreConfigCommand();
            c.reset();
            c.genesisId = 0x5EEDL;
            c.maxWireVersion = MessageHeaderDecoder.SCHEMA_VERSION;
            c.configVersion = 4L;
            c.behaviorVersion = CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION;
            c.markets = Arrays.stream(Market.ALL).map(m -> new CoreConfigCommand.MarketDef(m.marketId(), m.symbol(),
                    m.baseAsset().id(), m.quoteAsset().id(), 500_000L, 500_000L, 1_000_000_000_000_000L, 1L))
                    .toArray(CoreConfigCommand.MarketDef[]::new);
            c.assets = Arrays.stream(Asset.values()).map(a -> new CoreConfigCommand.AssetDef(a.id(), a.name(), 8))
                    .toArray(CoreConfigCommand.AssetDef[]::new);
            engine.applyCoreConfig(c, now);
            engine.applyCoreLimitsSet(1, 1, 60_000L, 900_000L, 65_536, 1_000_000, 1_000_000, 100_000, now);
            step();
            final DepositCommand d = new DepositCommand();
            d.reset();
            d.setUserId(USER);
            d.setAssetId(0);
            d.setAmount(100);
            d.setRequestIdHigh(4);
            d.setRequestIdLow(4);
            engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, now);
            assertNotNull(engine.account(USER));
        }

        void step() {
            position += 64;
            now += 1_000;
            engine.setLogPosition(position);
        }

        /** Somebody else's change of the lock. */
        void other(final int withdrawals, final int orders, final int reason) {
            step();
            final AccountLock is = engine.account(USER).lock();
            engine.applySetAccountLock(1L, 77L, position, USER, is == null ? 0 : is.version(), withdrawals, orders, reason, now);
            replies.clear();
        }

        int run(final CoreAccountLock.Request request) {
            assertNotNull(request);
            out.reset();
            replies.clear();
            frames = 0;
            talk = new CoreAccountLock.Conversation(request.user());
            final PrintStream shown = new PrintStream(out, true, StandardCharsets.UTF_8);
            try {
                return CoreAccountLock.converse(this, request, talk, SHORT, shown);
            } catch (final IllegalStateException lost) {
                return talk.unanswered(shown); // as AdminSession.run: a frame may meet its deadline while it is sent
            }
        }

        int lock(final String... args) {
            return run(CoreAccountLock.parseLock(args));
        }

        int unlock(final String... args) {
            return run(CoreAccountLock.parseUnlock(args));
        }

        String text() {
            return out.toString(StandardCharsets.UTF_8);
        }

        /** Withdrawals, orders, reason and version as the engine has them. */
        String is() {
            final AccountLock l = engine.account(USER).lock();
            return l == null ? "never" : l.withdrawals() + " " + l.newOrders() + " " + l.reason() + " v" + l.version();
        }

        @Override
        public boolean offer(final DirectBuffer buffer, final int length) {
            final int template = new MessageHeaderDecoder().wrap(buffer, 0).templateId();
            assertTrue("only a read and the lock are sent, not " + template, template == RequestUserBalancesDecoder.TEMPLATE_ID
                    || template == SetAccountLockDecoder.TEMPLATE_ID);
            commands += template == SetAccountLockDecoder.TEMPLATE_ID ? 1 : 0;
            final int n = ++frames;
            before.accept(n);
            if (!lose.test(n)) {
                step();
                demuxer.dispatchTrusted(buffer, 0, length, now);
            }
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

    @Test
    public void locksWhatIsNamedAndShowsBeforeAndAfter() {
        final Core c = new Core();
        assertEquals(0, c.lock("7", "withdrawals", "SUSPECTED_ABUSE"));
        assertEquals("true false 2 v1", c.is());
        assertTrue(c.text(), c.text().startsWith("before: user=7 withdrawals=open newOrders=open reason=NONE lockVersion=0"));
        assertTrue(c.text(), c.text().contains("answer: result=ACCEPTED reason=NONE lockVersion=1"));
        assertTrue(c.text(), c.text().contains("after: user=7 withdrawals=BLOCKED newOrders=open reason=SUSPECTED_ABUSE lockVersion=1"));
        assertEquals("more is added", 0, c.lock("7", "withdrawals,orders", "OPERATOR"));
        assertEquals("true true 3 v2", c.is());
        final Core orders = new Core();
        assertEquals(0, orders.lock("7", "orders", "UNSETTLED_DEBT"));
        assertEquals("false true 1 v1", orders.is());
    }

    @Test
    public void aRepeatIsASuccessAndSendsNothing() {
        final Core c = new Core();
        assertEquals("nothing to unlock", 0, c.unlock("7", "7"));
        assertEquals(0, c.commands);
        c.lock("7", "withdrawals,orders", "OPERATOR");
        assertEquals(0, c.lock("7", "withdrawals,orders", "OPERATOR"));
        assertTrue(c.text(), c.text().contains("done: nothing to do, the account is like that already"));
        assertEquals(1, c.commands);
        assertEquals("another reason is a change", 0, c.lock("7", "withdrawals,orders", "UNSETTLED_DEBT"));
        assertEquals("true true 1 v2", c.is());
    }

    @Test
    public void aLockTakesNoBlockAway() {
        final Core c = new Core();
        c.lock("7", "withdrawals,orders", "OPERATOR");
        for (final String less : new String[] {"withdrawals", "orders"}) {
            assertEquals(CoreAccountLock.EXIT_NOT_SENT, c.lock("7", less, "OPERATOR"));
            assertTrue(c.text(), c.text().contains("NOT SENT: the account is blocked for more than that"));
        }
        assertEquals("true true 3 v1", c.is());
        assertEquals(1, c.commands);
    }

    @Test
    public void unlocksAllOrOneAndKeepsTheReasonOfTheRest() {
        final Core c = new Core();
        c.lock("7", "withdrawals,orders", "SUSPECTED_ABUSE");
        assertEquals(0, c.unlock("7", "7", "orders"));
        assertEquals("true false 2 v2", c.is());
        assertEquals("orders are open already", 0, c.unlock("7", "7", "orders"));
        assertEquals(2, c.commands);
        assertEquals(0, c.unlock("7", "7", "withdrawals"));
        assertEquals("false false 0 v3", c.is());
        c.lock("7", "withdrawals,orders", "OPERATOR");
        assertEquals(0, c.unlock("7", "7", "withdrawals"));
        assertEquals("the orders stay blocked", "false true 3 v5", c.is());
        c.lock("7", "withdrawals,orders", "OPERATOR");
        assertEquals(0, c.unlock("7", "7"));
        assertEquals("false false 0 v7", c.is());
    }

    @Test
    public void aChangeInBetweenIsNotOverwritten() {
        final Core c = new Core();
        c.lock("7", "withdrawals", "OPERATOR");
        c.before = n -> {
            if (n == 2) { // the command: the lock was read, and somebody blocks the orders too
                c.other(1, 1, 2);
            }
        };
        assertEquals(AdminSession.EXIT_CORE_REFUSED, c.unlock("7", "7"));
        assertTrue(c.text(), c.text().contains("result=STALE") && c.text().contains("somebody else changed the lock"));
        assertEquals("the other one's lock stands", "true true 2 v2", c.is());
        c.before = n -> {
            if (n == 3) { // the read after the command
                c.other(0, 0, 0);
            }
        };
        assertEquals("changed again after it", CoreAccountLock.EXIT_NOT_CONFIRMED, c.lock("7", "withdrawals,orders", "OPERATOR"));
        assertTrue(c.text(), c.text().contains("NOT CONFIRMED"));
    }

    @Test
    public void whatALostFrameMeans() {
        final Core c = new Core();
        c.lose = n -> n == 1;
        assertEquals("the read is asked again", 0, c.lock("7", "withdrawals", "OPERATOR"));
        c.lose = n -> n == 2;
        assertEquals("the command was lost", AdminSession.EXIT_NO_ANSWER, c.lock("7", "withdrawals,orders", "OPERATOR"));
        assertEquals("sent once", 2, c.commands);
        assertEquals("true false 3 v1", c.is());
        c.lose = n -> n > 2;
        assertEquals("taken, not read", CoreAccountLock.EXIT_NOT_CONFIRMED, c.lock("7", "withdrawals,orders", "OPERATOR"));
        assertEquals("true true 3 v2", c.is());
        c.lose = n -> true;
        assertEquals(AdminSession.EXIT_NO_ANSWER, c.unlock("7", "7"));
        assertEquals("", c.text());
    }

    @Test
    public void anAccountTheCoreDoesNotHaveIsNotLocked() {
        final Core c = new Core();
        assertEquals(CoreAccountLock.EXIT_NOT_SENT, c.lock("8", "withdrawals", "OPERATOR"));
        assertTrue(c.text(), c.text().contains("NOT SENT: user 8 has no account"));
        assertEquals(0, c.commands);
        assertNull(c.engine.account(8));
    }

    @Test
    public void whatIsNotACommandLine() {
        for (final String[] wrong : new String[][] {{}, {"7"}, {"7", "withdrawals"}, {"7", "both", "OPERATOR"}, {"7", "withdrawals", "NONE"},
            {"7", "withdrawals", "NULL_VAL"}, {"7", "withdrawals", "operator"}, {"0", "withdrawals", "OPERATOR"},
            {"-7", "withdrawals", "OPERATOR"}, {"7", "orders,withdrawals", "OPERATOR"}, {"7", "withdrawals", "OPERATOR", "x"}, {"7", "", "OPERATOR"}}) {
            assertNull(String.join(" ", wrong), CoreAccountLock.parseLock(wrong));
        }
        for (final String[] wrong : new String[][] {{}, {"7"}, {"7", "8"}, {"7", "07"}, {"7", "withdrawals"}, {"7", "7", "both"}, {"0", "0"},
            {"7", "7", "withdrawals", "x"}, {"7", "8", "withdrawals"}}) {
            assertNull(String.join(" ", wrong), CoreAccountLock.parseUnlock(wrong));
        }
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"account-lock", "7", "withdrawals"}));
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"account-unlock", "7"}));
    }
}
