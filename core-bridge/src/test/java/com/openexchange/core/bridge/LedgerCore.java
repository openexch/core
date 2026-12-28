// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.domain.Asset;
import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.Market;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.generated.LedgerPageEndDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageDecoder;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxer;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import io.aeron.cluster.client.EgressListener;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Consumer;

/**
 * The members of a core cluster without the cluster: real engines that apply one log, the leader's real egress frames,
 * and money that moves between any two frames a reader polls. It notes the whole ledger at every ledger page request, so
 * a reader's result can be compared with what the engine held at that very position.
 */
final class LedgerCore implements AdminSession.Link {

    private static final long EPOCH = 0x5EEDL;
    private static final long ONE = 100_000_000L;
    private static final int USD = Asset.USD.id();
    private static final int BTC = Asset.BTC.id();

    private static final class Member {
        final CoreEngine engine = new CoreEngine(ClusterTime.of(java.util.concurrent.TimeUnit.MICROSECONDS));
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
        final List<byte[]> frames = new ArrayList<>();

        Member() {
            engine.setEventSink(new CoreEventPublisher((buffer, offset, length, channel, routing) -> {
                if (routing == CoreEventPublisher.Routing.ORIGIN) {
                    final byte[] frame = new byte[length];
                    buffer.getBytes(offset, frame);
                    frames.add(frame);
                }
            }));
        }
    }

    private record Open(long orderId, long userId, long leg, boolean buy) { }

    private final Random random;
    private final int users;
    private final int entriesPerPoll;
    private final List<Member> members = new ArrayList<>(List.of(new Member()));
    private Member leader = members.get(0);
    private final ArrayDeque<byte[]> inFlight = new ArrayDeque<>();
    private EgressListener reader;

    private long position = 1_000L;
    private long now = 1_700_000_000_000_000L;
    private long journalSeq;
    private long egressSeq;
    private long nextId = 1L;
    private final List<Open> buys = new ArrayList<>();
    private final List<Open> sells = new ArrayList<>();

    private long digest;
    private long changedAt;
    /** The ledger at each request's position, as {@code dump} prints it but for ledgerChangedAt. */
    private final Map<Long, String> ledgerAt = new HashMap<>();
    private final Map<Long, Long> changedAtAt = new HashMap<>();
    int requests;
    int changedSinceRequests;
    int unfinishedChangedSince;
    int trades;
    int polls;
    /** Called before the n-th poll delivers: a test's leader change. */
    Consumer<Integer> beforePoll = n -> { };

    LedgerCore(final long seed, final int users, final int entriesPerPoll) {
        this.random = new Random(seed);
        this.users = users;
        this.entriesPerPoll = entriesPerPoll;
        apply(e -> e.applyCoreConfig(genesis(), now));
        apply(e -> e.applyCoreLimitsSet(1, 1, 60_000L, 900_000L, 65_536, 1_000_000, 1_000_000, 100_000, now));
        apply(e -> e.onMeEngineConfig(1L, 1L, EPOCH, 1L, 2L, 1_000_000L, 12, ConfigDecision.FRESH, now, id -> { }));
        journalSeq = 1L;
        egressSeq = 1L;
        apply(e -> e.applyOrderEntryGate(1L, 0, GateState.OPEN, GateReason.ADMIN, now));
        for (int u = 1; u <= users; u++) {
            deposit(u, USD, 1_000_000 * ONE);
            deposit(u, BTC, 1_000 * ONE);
        }
    }

    private static CoreConfigCommand genesis() {
        final CoreConfigCommand c = new CoreConfigCommand();
        c.reset();
        c.genesisId = EPOCH;
        c.maxWireVersion = MessageHeaderDecoder.SCHEMA_VERSION;
        c.configVersion = 4L;
        c.behaviorVersion = CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION;
        c.markets = java.util.Arrays.stream(Market.ALL).map(m -> new CoreConfigCommand.MarketDef(m.marketId(), m.symbol(),
                m.baseAsset().id(), m.quoteAsset().id(), 500_000L, 500_000L, 1_000_000_000_000_000L, 1L))
                .toArray(CoreConfigCommand.MarketDef[]::new);
        c.assets = java.util.Arrays.stream(Asset.values()).map(a -> new CoreConfigCommand.AssetDef(a.id(), a.name(), 8))
                .toArray(CoreConfigCommand.AssetDef[]::new);
        return c;
    }

    void listen(final EgressListener listener) {
        reader = listener;
    }

    CoreEngine engine() {
        return leader.engine;
    }

    // ---- the log ----

    /** One entry, applied by every member at one position. */
    private void apply(final Consumer<CoreEngine> entry) {
        position += 64;
        now += 1_000;
        for (final Member m : members) {
            m.engine.setLogPosition(position);
            entry.accept(m.engine);
            m.frames.clear(); // replies to the traffic's own sessions
        }
        final long after = digestOf(leader.engine);
        if (after != digest) {
            digest = after;
            changedAt = position;
        }
    }

    /** Money that no command moves: a user with many rows, given to every member. */
    void restore(final Consumer<CoreEngine> state) {
        apply(state);
    }

    /** A member that starts from a snapshot of the leader taken now, and applies the log from here on. */
    void addRestoredMember() {
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(leader.engine, image, 0);
        final Member m = new Member();
        BalanceSnapshotCodec.deserialize(image, 0, length, m.engine);
        m.engine.verifyRestoredInvariants();
        members.add(m);
    }

    /** The newest member leads; what the old leader had not delivered is gone. */
    void changeLeader() {
        leader = members.get(members.size() - 1);
        inFlight.clear();
    }

    // ---- traffic ----

    private void traffic() {
        final long user = 1 + random.nextInt(users);
        switch (random.nextInt(8)) {
            case 0 -> deposit(user, random.nextBoolean() ? USD : BTC, 1 + random.nextInt(1_000_000));
            case 1 -> withdraw(user, random.nextBoolean() ? USD : BTC, 1 + random.nextInt(1_000_000));
            case 2, 3 -> order(user, true);
            case 4, 5 -> order(user, false);
            case 6 -> trade();
            default -> cancelled(random.nextBoolean() ? buys : sells);
        }
    }

    private void deposit(final long user, final int asset, final long amount) {
        apply(e -> {
            final DepositCommand d = new DepositCommand();
            d.reset();
            d.setUserId(user);
            d.setAssetId(asset);
            d.setAmount(amount);
            e.applyCommand(CoreEngine.CMD_DEPOSIT, d, now);
        });
    }

    private void withdraw(final long user, final int asset, final long amount) {
        apply(e -> {
            final WithdrawCommand w = new WithdrawCommand();
            w.reset();
            w.setUserId(user);
            w.setAssetId(asset);
            w.setAmount(amount);
            e.applyCommand(CoreEngine.CMD_WITHDRAW, w, now);
        });
    }

    private void order(final long user, final boolean buy) {
        final long orderId = Math.max(1L, leader.engine.getNextOrderId());
        final long id = nextId++;
        apply(e -> {
            final CreateOrderCommand c = new CreateOrderCommand();
            c.reset();
            c.userId = user;
            c.marketId = 1;
            c.side = buy ? 0 : 1;
            c.price = 100 * ONE;
            c.quantity = ONE / 10;
            c.requestIdHigh = 0xABCDL;
            c.requestIdLow = id;
            e.orders().applyCreate(c, now);
        });
        if (leader.engine.orders().orders().get(orderId) == null) {
            return; // refused: a limit of the user
        }
        final long leg = 1_000_000_000L + orderId;
        journalSeq++;
        egressSeq++;
        apply(e -> e.onMeOutcome(egressSeq, journalSeq, orderId, 0L, user, orderId, 0L, 0L, 0L, 0L, 1, 0, 0, leg, 0, false, now,
                EPOCH, now));
        (buy ? buys : sells).add(new Open(orderId, user, leg, buy));
    }

    private void trade() {
        if (buys.isEmpty() || sells.isEmpty()) {
            return;
        }
        final Open b = buys.get(random.nextInt(buys.size()));
        final Open s = sells.get(random.nextInt(sells.size()));
        final CoreOrder bo = leader.engine.orders().orders().get(b.orderId);
        final CoreOrder so = leader.engine.orders().orders().get(s.orderId);
        if (b.userId == s.userId) {
            return;
        }
        final long quantity = Math.min(1 + random.nextInt((int) (ONE / 20)), Math.min(bo.remainingQty(), so.remainingQty()));
        journalSeq++;
        egressSeq++;
        final long tradeId = ++trades;
        apply(e -> e.onMeTrade(egressSeq, journalSeq, tradeId, 1, b.leg, b.userId, s.leg, s.userId, 100 * ONE, quantity, true,
                now, b.orderId, s.orderId, EPOCH, now));
        for (final Open o : List.of(b, s)) {
            final CoreOrder left = leader.engine.orders().orders().get(o.orderId);
            if (left == null || left.remainingQty() == 0) {
                (o.buy ? buys : sells).remove(o);
            }
        }
    }

    private void cancelled(final List<Open> side) {
        if (side.isEmpty()) {
            return;
        }
        final Open o = side.remove(random.nextInt(side.size()));
        journalSeq++;
        egressSeq++;
        apply(e -> e.onMeTerminal(egressSeq, journalSeq, o.leg, o.userId, 1, 3, 0, now, o.orderId, EPOCH, now));
    }

    // ---- the reader's link ----

    @Override
    public boolean offer(final DirectBuffer buffer, final int length) {
        position += 64;
        now += 1_000;
        for (final Member m : members) {
            m.engine.setLogPosition(position);
            m.demuxer.dispatchTrusted(buffer, 0, length, now);
        }
        ledgerAt.put(position, json(leader.engine));
        changedAtAt.put(position, changedAt);
        requests++;
        final MessageHeaderDecoder header = new MessageHeaderDecoder();
        final boolean changedSince = new RequestLedgerPageDecoder().wrapAndApplyHeader(buffer, 0, header).changedSince() != 0L;
        if (changedSince) {
            changedSinceRequests++;
        }
        for (final byte[] f : leader.frames) {
            final UnsafeBuffer frame = new UnsafeBuffer(f);
            if (changedSince && header.wrap(frame, 0).templateId() == LedgerPageEndDecoder.TEMPLATE_ID
                    && new LedgerPageEndDecoder().wrapAndApplyHeader(frame, 0, header).nextUserId() != 0L) {
                unfinishedChangedSince++;
            }
            inFlight.add(f);
        }
        members.forEach(m -> m.frames.clear());
        return true;
    }

    @Override
    public int poll() {
        beforePoll.accept(++polls);
        for (int i = 0; i < entriesPerPoll; i++) {
            traffic();
        }
        final byte[] frame = inFlight.poll();
        if (frame == null) {
            return 0;
        }
        reader.onMessage(0L, 0L, new UnsafeBuffer(frame), 0, frame.length, null);
        return 1;
    }

    @Override
    public void keepAlive() {
    }

    // ---- what the engine held ----

    /** The ledger at the request at {@code position}, or null when no request was there. */
    String ledgerAt(final long position) {
        return ledgerAt.get(position);
    }

    long ledgerChangedAt(final long position) {
        return changedAtAt.get(position);
    }

    private static String json(final CoreEngine engine) {
        final List<String> balances = new ArrayList<>();
        final List<String> holds = new ArrayList<>();
        engine.forEachAccountByUserId(a -> {
            a.forEachNonZeroBalance((asset, available, locked) -> balances.add("{\"userId\":" + a.userId() + ",\"assetId\":"
                    + asset + ",\"available\":" + available + ",\"locked\":" + locked + "}"));
            a.forEachHoldByOrderId((order, asset, remaining) -> holds.add("{\"orderId\":" + order + ",\"userId\":"
                    + a.userId() + ",\"assetId\":" + asset + ",\"remaining\":" + remaining + "}"));
        });
        return "{\"balances\":[" + String.join(",", balances) + "],\"holds\":[" + String.join(",", holds)
                + "],\"consumePosition\":" + engine.getConsumePosition() + ",\"lastAppliedTradeId\":"
                + engine.getLastAppliedTradeId() + ",\"journalSeq\":" + engine.getJournalSeq() + ",\"asOfLogPosition\":"
                + engine.getLogPosition();
    }

    private static long digestOf(final CoreEngine engine) {
        final long[] h = {17L};
        engine.forEachAccountByUserId(a -> {
            a.forEachNonZeroBalance((asset, available, locked) ->
                    h[0] = 31 * (31 * (31 * (31 * h[0] + a.userId()) + asset) + available) + locked);
            a.forEachHoldByOrderId((order, asset, remaining) ->
                    h[0] = 31 * (31 * (31 * h[0] + order) + asset) + remaining);
        });
        return h[0];
    }
}
