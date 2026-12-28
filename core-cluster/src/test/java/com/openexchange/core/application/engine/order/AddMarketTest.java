// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.TestClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.feed.FeedState;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.startcheck.StartCheck;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.CoreEngineEvent.AdminAck;
import com.openexchange.core.determinism.CoreEngineEvent.AdmissionState;
import com.openexchange.core.determinism.CoreEngineEvent.ConfigApplied;
import com.openexchange.core.determinism.CoreEngineEvent.OrderReject;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.ConfigKind;
import com.openexchange.core.domain.CoreBehindCause;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.HaltedBy;
import com.openexchange.core.domain.MoneyJournalSink;
import com.openexchange.core.domain.commands.AddMarketCommand;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import com.openexchange.core.domain.commands.SetMoneyJournalCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.generated.AddMarketEncoder;
import com.openexchange.core.infrastructure.generated.MeMarketAddedEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.order.OrderEngine.SIDE_BUY;
import static com.openexchange.core.application.engine.order.OrderEngine.SIDE_SELL;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.catalog;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.image;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A market added to a running core: AddMarket (78), its closed gate, and the match engine's MeMarketAdded (69). Both come
 * in as wire frames. Every test keeps its log as a list of entries, so any part of it can be applied again elsewhere.
 */
public class AddMarketTest {

    private static final long EPOCH = V3Genesis.GENESIS_ID;
    private static final long BUYER = 11, SELLER = 12, IDLE = 13;
    private static final long PX = 5 * ONE, LOT = ONE / 10;
    private static final AssetDef A3 = new AssetDef(3, "A3", 8);
    private static final MarketDef ROW = new MarketDef(4, "A3-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT);
    private static final int PENDING = 1 << GateReason.BOOK_PENDING.code() | 1 << GateReason.ADMIN.code();

    private interface Entry {
        void apply(Member m);
    }

    /** One member of the cluster: an engine, what it answers and what it writes to the money journal. */
    private static final class Member {
        final CoreEngine engine = new CoreEngine(TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        final List<String> journal = new ArrayList<>();
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);

        Member(final byte[] image) {
            engine.setEventSink(sink);
            engine.setMoneyJournalSink((MoneyJournalSink) Proxy.newProxyInstance(MoneyJournalSink.class.getClassLoader(),
                    new Class<?>[] {MoneyJournalSink.class}, (proxy, method, args) -> {
                        journal.add(method.getName() + Arrays.toString(args));
                        return null;
                    }));
            if (image != null) {
                BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, engine);
                engine.verifyRestoredInvariants();
            }
        }

        List<String> events() {
            return sink.events().stream().map(CoreEngineEvent::render).toList();
        }
    }

    private final List<Entry> log = new ArrayList<>();
    private final Member m = new Member(null);
    private int mark;
    private long now = 1_700_000_000_000L;
    private long feedSeq = 1;
    private long meVersion = V3Genesis.ME_CONFIG_VERSION;
    private long term;
    private long request;

    private AddMarketTest entry(final Entry e) {
        final long at = 1_000 + 64L * log.size();
        final long time = now += 10;
        final Entry stamped = member -> {
            member.engine.setLogPosition(at);
            member.engine.observeLogTime(time);
            e.apply(member);
        };
        log.add(stamped);
        mark = m.sink.events().size();
        stamped.apply(m);
        return this;
    }

    private List<CoreEngineEvent> answers() {
        return m.sink.events().subList(mark, m.sink.events().size());
    }

    private byte[] state() {
        return image(m.engine);
    }

    // ---------------------------------------------------------------- the entries

    private void genesis() {
        entry(x -> x.engine.applyCoreConfig(catalog(3), x.engine.getLastLogTime()));
        entry(x -> V3Genesis.boundRequests(x.engine, V3Genesis.REMEMBERED));
    }

    private void bind() {
        entry(x -> assertTrue(x.engine.onMeEngineConfig(1, 1, EPOCH, V3Genesis.ME_CONFIG_VERSION, V3Genesis.ME_BEHAVIOR,
                V3Genesis.ME_CAPACITY, V3Genesis.ME_MAX_WIRE, ConfigDecision.FRESH, x.engine.getLastLogTime(), id -> { })));
    }

    private void journal(final boolean on) {
        final SetMoneyJournalCommand c = new SetMoneyJournalCommand();
        c.reset();
        c.setEnabled(on);
        entry(x -> x.engine.applyCommand(CoreEngine.CMD_SET_MONEY_JOURNAL, c, x.engine.getLastLogTime()));
    }

    private AdminAck gate(final int market, final GateState state, final GateReason reason) {
        entry(x -> x.engine.applyOrderEntryGate(73, market, state, reason, x.engine.getLastLogTime()));
        return (AdminAck) answers().get(0);
    }

    private AdminAck open(final int market) {
        return gate(market, GateState.OPEN, GateReason.ADMIN);
    }

    private AddMarketTest running() {
        genesis();
        bind();
        journal(true);
        assertEquals(AdminResult.ACCEPTED, open(OrderEntryGate.GLOBAL).result());
        return this;
    }

    private void deposit(final long user, final int asset, final long amount) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(user);
        d.setAssetId(asset);
        d.setAmount(amount);
        d.setRequestIdLow(++request);
        entry(x -> x.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, x.engine.getLastLogTime()));
        assertTrue(answers().toString(), answers().stream().anyMatch(CoreEngineEvent.DepositAck.class::isInstance));
    }

    private void withdraw(final long user, final int asset, final long amount) {
        final WithdrawCommand w = new WithdrawCommand();
        w.reset();
        w.setUserId(user);
        w.setAssetId(asset);
        w.setAmount(amount);
        w.setRequestIdLow(++request);
        entry(x -> x.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, x.engine.getLastLogTime()));
        assertTrue(answers().toString(), answers().stream().anyMatch(CoreEngineEvent.WithdrawAck.class::isInstance));
    }

    private void createAny(final long user, final int market, final int side, final long quantity) {
        final CreateOrderCommand c = new CreateOrderCommand();
        c.reset();
        c.userId = user;
        c.marketId = market;
        c.side = side;
        c.price = PX;
        c.quantity = quantity;
        c.requestIdLow = ++request;
        entry(x -> x.engine.orders().applyCreate(c, x.engine.getLastLogTime()));
    }

    private long create(final long user, final int market, final int side, final long quantity) {
        createAny(user, market, side, quantity);
        return orderId();
    }

    /** The order the last entry acknowledged. */
    private long orderId() {
        return answers().stream().filter(CoreEngineEvent.OrderAck.class::isInstance).map(CoreEngineEvent.OrderAck.class::cast)
                .findFirst().orElseThrow(() -> new AssertionError(answers().toString())).orderId();
    }

    private void trade(final long id, final int market, final long buy, final long sell, final long quantity) {
        final long s = ++feedSeq;
        entry(x -> assertTrue(x.engine.onMeTrade(s, s, id, market, 100 + buy, BUYER, 100 + sell, SELLER, PX, quantity, true,
                x.engine.getLastLogTime(), buy, sell, EPOCH, x.engine.getLastLogTime())));
    }

    private void cancel(final long user, final int market, final long order) {
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.userId = user;
        c.orderId = order;
        c.requestIdLow = ++request;
        entry(x -> x.engine.orders().applyCancel(c, x.engine.getLastLogTime()));
        final long s = ++feedSeq;
        entry(x -> assertTrue(x.engine.onMeTerminal(s, s, 100 + order, user, market, 3, 255, x.engine.getLastLogTime(), order,
                EPOCH, x.engine.getLastLogTime())));
        assertNull(m.engine.orders().orders().get(order));
    }

    private void newTerm() {
        final long t = ++term;
        entry(x -> assertTrue(x.engine.onLeadershipTerm(t, x.engine.getLogPosition(), x.engine.getLastLogTime(),
                m.engine.coreConfig().termAppVersion())));
    }

    private void matchHead(final long head) {
        entry(x -> {
            final StartCheck check = x.engine.startCheck();
            final int last = check.openChecks() - 1;
            x.engine.startCheckEntry(0, check.checkTerm(last), check.checkTimeUs(last), head);
            x.engine.applyStartCheckReport(true, 1, x.engine.getLastLogTime());
        });
    }

    private void operatorPasses() {
        entry(x -> {
            final StartCheck check = x.engine.startCheck();
            final int last = check.openChecks() - 1;
            x.engine.applyStartCheckPass(8_401, check.checkTerm(last), check.checkTimeUs(last), StartCheck.PART_OPERATOR, 0L,
                    x.engine.getLastLogTime());
        });
    }

    private void moneyAnswers(final long seq) {
        entry(x -> {
            final StartCheck check = x.engine.startCheck();
            for (int i = 0; i < check.openChecks(); i++) {
                x.engine.startCheckEntry(i, check.checkTerm(i), check.checkTimeUs(i), seq);
            }
            x.engine.applyStartCheckReport(false, check.openChecks(), x.engine.getLastLogTime());
        });
    }

    private static RiskConfigSetCommand risk(final int market) {
        final RiskConfigSetCommand r = new RiskConfigSetCommand();
        r.configVersion = 1;
        r.marketId = market;
        r.minQuantity = LOT;
        r.maxQuantity = 50 * ONE;
        r.minNotional = ONE;
        r.maxNotional = 400 * ONE;
        r.priceCollarBps = 1_500;
        r.maxOrdersPerSec = 7;
        r.maxOrdersPerMin = 70;
        r.maxOpenOrders = 17;
        r.maxPositionPerMarket = 60 * ONE;
        r.marketBuySlippageBps = 300;
        return r;
    }

    private AddMarketCommand add() {
        return add(ROW, A3);
    }

    private AddMarketCommand add(final MarketDef row, final AssetDef... assets) {
        return new AddMarketCommand(7_800, EPOCH, m.engine.coreConfig().recorded().configVersion, row, assets,
                risk(row.marketId()), PX, 2 * ONE);
    }

    private static AddMarketCommand with(final AddMarketCommand c, final long genesis, final long version) {
        return new AddMarketCommand(c.correlationId(), genesis, version, c.market(), c.newAssets(), c.risk(), c.examplePrice(),
                c.exampleQuantity());
    }

    /** The reply to {@code c}, sent as a frame. */
    private AdminAck send(final AddMarketCommand c) {
        final byte[] frame = frame(c);
        entry(x -> x.demuxer.dispatchTrusted(new UnsafeBuffer(frame), 0, frame.length, x.engine.getLastLogTime()));
        final AdminAck ack = (AdminAck) answers().get(0);
        assertEquals(78, ack.refTemplateId());
        assertEquals(c.correlationId(), ack.correlationId());
        assertEquals("the recorded version after the decision", m.engine.coreConfig().recorded().configVersion, ack.configVersion());
        return ack;
    }

    /** {@code c} as its wire frame. */
    public static byte[] frame(final AddMarketCommand c) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[1_024 + 32 * c.newAssets().length]);
        final AddMarketEncoder e = new AddMarketEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder());
        final RiskConfigSetCommand r = c.risk();
        e.correlationId(c.correlationId()).genesisId(c.genesisId()).expectedConfigVersion(c.expectedConfigVersion())
                .marketId(c.market().marketId()).symbol(c.market().symbol()).baseAssetId(c.market().baseAssetId())
                .quoteAssetId(c.market().quoteAssetId()).tickSize(c.market().tickSize()).minPrice(c.market().minPrice())
                .maxPrice(c.market().maxPrice()).lotSize(c.market().lotSize()).minQuantity(r.minQuantity)
                .maxQuantity(r.maxQuantity).minNotional(r.minNotional).maxNotional(r.maxNotional)
                .priceCollarBps(r.priceCollarBps & 0xFFFF_FFFFL).maxOrdersPerSec(r.maxOrdersPerSec)
                .maxOrdersPerMin(r.maxOrdersPerMin).maxOpenOrders(r.maxOpenOrders)
                .maxPositionPerMarket(r.maxPositionPerMarket).marketBuySlippageBps(r.marketBuySlippageBps & 0xFFFF_FFFFL)
                .examplePrice(c.examplePrice()).exampleQuantity(c.exampleQuantity());
        final AddMarketEncoder.NewAssetsEncoder g = e.newAssetsCount(c.newAssets().length);
        for (final AssetDef a : c.newAssets()) {
            g.next().assetId(a.assetId()).code(a.code()).scale((short) a.scale());
        }
        return Arrays.copyOf(b.byteArray(), MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
    }

    private static byte[] frame(final long egress, final long seq, final long epoch, final long version, final MarketDef row) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[128]);
        final MeMarketAddedEncoder e = new MeMarketAddedEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder())
                .egressSeq(egress).journalSeq(seq).meEpoch(epoch).configVersion(version).marketId(row.marketId())
                .symbol(row.symbol()).minPrice(row.minPrice()).maxPrice(row.maxPrice()).tickSize(row.tickSize());
        return Arrays.copyOf(b.byteArray(), MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
    }

    private void feed(final byte[] frame) {
        entry(x -> x.demuxer.dispatchTrusted(new UnsafeBuffer(frame), 0, frame.length, x.engine.getLastLogTime()));
    }

    /** The match engine's next journal entry: the book of {@code row} exists. */
    private void book(final MarketDef row) {
        feed(frame(feedSeq + 1, ++feedSeq, EPOCH, ++meVersion, row));
    }

    private int bits(final int market) {
        return m.engine.gate().reasons(market);
    }

    private FeedState feed() {
        return m.engine.feed();
    }

    private void refused(final String what, final AddMarketCommand c, final CoreRejectReason reason) {
        answered(what, c, AdminResult.REJECTED, reason.code());
    }

    /** The reply is the only effect: no state, no journal record, no other event. */
    private void answered(final String what, final AddMarketCommand c, final AdminResult result, final int reason) {
        entry(x -> { }); // log time is state too: the command below comes at the time of this entry
        now -= 10;
        final byte[] before = state();
        final int records = m.journal.size();
        final AdminAck ack = send(c);
        assertEquals(what, result, ack.result());
        assertEquals(what, reason, ack.reason());
        assertEquals(what, 1, answers().size());
        assertArrayEquals(what, before, state());
        assertEquals(what, records, m.journal.size());
    }

    // ---------------------------------------------------------------- the decision table

    @Test
    public void row1NothingIsAnsweredByTheEngineBeforeAGenesis() {
        final AddMarketCommand c = new AddMarketCommand(1, EPOCH, 1, ROW, new AssetDef[] {A3}, risk(4), PX, 2 * ONE);
        final byte[] before = state();
        m.engine.applyAddMarket(c, now);
        assertEquals(1, m.engine.unconfiguredRefusedCount());
        assertEquals(List.of(), answers());
        assertArrayEquals(before, state());
        // on the wire the ingress answers, as for every command that needs a CoreConfig
        feed(frame(c));
        final OrderReject r = (OrderReject) answers().get(0);
        assertEquals(CoreRejectReason.GATE_CLOSED, r.reason());
        assertEquals(78, r.refTemplateId());
        assertFalse(m.engine.configured());
    }

    @Test
    public void row2AnotherGenesisIsInvalidBeforeAnythingElse() {
        running();
        refused("another genesis", with(add(), EPOCH + 1, 1), CoreRejectReason.INVALID);
        refused("and a stale version", with(add(), EPOCH + 1, 9), CoreRejectReason.INVALID);
        send(add());
        refused("and a recorded row", with(add(), EPOCH + 1, 1), CoreRejectReason.INVALID);
    }

    @Test
    public void row3TheSameRowIsADuplicateWhateverItsVersionAndRisk() {
        running();
        final AddMarketCommand first = add();
        assertEquals(AdminResult.ACCEPTED, send(first).result());
        answered("the same command", first, AdminResult.DUPLICATE, 0);
        answered("on the version of now", add(), AdminResult.DUPLICATE, 0);
        final RiskConfigSetCommand other = risk(4);
        other.maxOpenOrders++;
        answered("other risk", new AddMarketCommand(5, EPOCH, 1, ROW, new AssetDef[] {A3}, other, 0, 0), AdminResult.DUPLICATE, 0);
        newTerm();
        answered("during a start check", first, AdminResult.DUPLICATE, 0);
        // any other row or asset is not that market
        for (final MarketDef row : otherRows()) {
            answered(row.toString(), with(add(row, A3), EPOCH, 1), AdminResult.STALE, 0);
        }
        for (final AssetDef a : new AssetDef[] {new AssetDef(3, "B3", 8), new AssetDef(3, "A3", 7), new AssetDef(4, "A3", 8),
                new AssetDef(-1, "A3", 8), new AssetDef(Integer.MAX_VALUE, "A3", 8)}) {
            answered(a.toString(), with(add(ROW, a), EPOCH, 1), AdminResult.STALE, 0);
            answered(a.toString(), with(add(ROW, A3, a), EPOCH, 1), AdminResult.STALE, 0);
        }
    }

    /** {@link #ROW} with one field changed each. */
    private static List<MarketDef> otherRows() {
        return List.of(new MarketDef(4, "A3-A1", 3, 0, ONE / 2, ONE, 100 * ONE, LOT),
                new MarketDef(4, "A3-A0", 2, 0, ONE / 2, ONE, 100 * ONE, LOT),
                new MarketDef(4, "A3-A0", 3, 1, ONE / 2, ONE, 100 * ONE, LOT),
                new MarketDef(4, "A3-A0", 3, 0, ONE, ONE, 100 * ONE, LOT),
                new MarketDef(4, "A3-A0", 3, 0, ONE / 2, 2 * ONE, 100 * ONE, LOT),
                new MarketDef(4, "A3-A0", 3, 0, ONE / 2, ONE, 99 * ONE, LOT),
                new MarketDef(4, "A3-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT / 2));
    }

    @Test
    public void row4AnotherVersionIsStale() {
        running();
        for (final long version : new long[] {0, 2, 0xFFFF_FFFEL}) {
            answered("version " + version, with(add(), EPOCH, version), AdminResult.STALE, 0);
        }
        journal(false);
        answered("before the journal is looked at", with(add(), EPOCH, 2), AdminResult.STALE, 0);
    }

    @Test
    public void row5BeforeTheFirstOpenTheCatalogIsTheGenesis() {
        genesis();
        refused("not even bound", add(), CoreRejectReason.GATE_CLOSED);
        bind();
        journal(true);
        refused("held", add(), CoreRejectReason.GATE_CLOSED);
        newTerm();
        refused("held, during a start check", add(), CoreRejectReason.GATE_CLOSED);
    }

    @Test
    public void row6WhileTheCoreWaitsOrItsFeedStandsNothingIsAdded() {
        running();
        create(depositor(BUYER), 1, SIDE_BUY, ONE);
        newTerm();
        refused("a start check", add(), CoreRejectReason.START_CHECK);
        matchHead(0);
        refused("the match engine is older", add(), CoreRejectReason.MATCH_BEHIND);
        moneyAnswers(99);
        refused("the money database is ahead", add(), CoreRejectReason.CORE_BEHIND);
    }

    private long depositor(final long user) {
        for (int asset = 0; asset < 3; asset++) {
            deposit(user, asset, 40 * ONE);
        }
        return user;
    }

    @Test
    public void row6AStandingFeedIsNamed() {
        running();
        feedSeq++;
        book(ROW); // a gap: one entry is missing
        assertTrue(feed().latched());
        refused("a gap", add(), CoreRejectReason.FEED_HALTED);
        journal(false);
        refused("before the journal is looked at", add(), CoreRejectReason.FEED_HALTED);

        final AddMarketTest unbound = new AddMarketTest();
        unbound.genesis();
        unbound.journal(true);
        // an ADMIN cannot open an unbound core, so the state is made by hand
        unbound.entry(x -> x.engine.gate().setReasons(OrderEntryGate.GLOBAL, 1));
        unbound.refused("unbound", unbound.add(), CoreRejectReason.ME_LANE_INACTIVE);
    }

    @Test
    public void row7WithoutTheMoneyJournalNothingIsAdded() {
        running();
        journal(false);
        refused("off", add(), CoreRejectReason.INVALID);
        journal(true);
        assertEquals(AdminResult.ACCEPTED, send(add()).result());
    }

    @Test
    public void row8ARowThatDoesNotFitIsInvalid() {
        running();
        final AssetDef a4 = new AssetDef(4, "A4", 8);
        final MarketDef both = new MarketDef(4, "A4-A3", 4, 3, ONE / 2, ONE, 100 * ONE, LOT);
        refused("no asset for the base", add(ROW), CoreRejectReason.INVALID);
        refused("an unused asset", add(ROW, A3, a4), CoreRejectReason.INVALID);
        refused("not the next asset", add(both, a4), CoreRejectReason.INVALID);
        refused("not in the order of the ids", add(both, a4, A3), CoreRejectReason.INVALID);
        refused("the same asset twice", add(ROW, A3, A3), CoreRejectReason.INVALID);
        refused("three assets", add(both, A3, a4, new AssetDef(5, "A5", 8)), CoreRejectReason.INVALID);
        final AssetDef[] full = new AssetDef[65_534]; // the most the group holds: read no further than the first extra one
        Arrays.setAll(full, i -> new AssetDef(3 + i, i < 3 ? "A" + (3 + i) : "\u0007", 8));
        refused("a full group", add(both, full), CoreRejectReason.INVALID);
        refused("a recorded asset as new", add(new MarketDef(4, "A2-A0", 2, 0, ONE / 2, ONE, 100 * ONE, LOT),
                new AssetDef(2, "A2", 8)), CoreRejectReason.INVALID);
        refused("a code in use", add(new MarketDef(4, "A1-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT), new AssetDef(3, "A1", 8)),
                CoreRejectReason.INVALID);
        refused("a symbol in use", add(new MarketDef(4, "A1-A0", 1, 0, ONE / 2, ONE, 100 * ONE, LOT)), CoreRejectReason.INVALID);
        for (final MarketDef row : otherRows()) {
            if (row.tickSize() == ONE / 2 && row.minPrice() == ONE && row.maxPrice() == 100 * ONE && row.lotSize() == LOT) {
                refused(row.toString(), add(row, A3), CoreRejectReason.INVALID); // the symbol is not its assets
            }
        }
        for (final int id : new int[] {Integer.MIN_VALUE, -1, 0, 5, 64, 65, Integer.MAX_VALUE}) {
            refused("market " + id, add(new MarketDef(id, "A3-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT), A3), CoreRejectReason.INVALID);
            if (id != 0) {
                refused("base " + id, add(new MarketDef(4, "A3-A0", id, 0, ONE / 2, ONE, 100 * ONE, LOT)), CoreRejectReason.INVALID);
                refused("quote " + id, add(new MarketDef(4, "A3-A0", 0, id, ONE / 2, ONE, 100 * ONE, LOT)), CoreRejectReason.INVALID);
                refused("asset " + id, add(new MarketDef(4, "A3-A0", id, 0, ONE / 2, ONE, 100 * ONE, LOT),
                        new AssetDef(id, "A3", 8)), CoreRejectReason.INVALID);
            }
        }
        final RiskConfigSetCommand wide = risk(4);
        wide.priceCollarBps = -1; // 0xFFFFFFFF on the wire
        refused("a collar above the int range", new AddMarketCommand(1, EPOCH, 1, ROW, new AssetDef[] {A3}, wide, PX, 2 * ONE),
                CoreRejectReason.INVALID);
        refused("no example", new AddMarketCommand(1, EPOCH, 1, ROW, new AssetDef[] {A3}, risk(4), 0, 0), CoreRejectReason.INVALID);
    }

    @Test
    public void row9EverythingChangesAtOneLogPosition() {
        running();
        journal(false); // the ledger is not empty when the journal is armed: the opening balances are still to come
        deposit(BUYER, 0, 40 * ONE);
        deposit(SELLER, 1, 4 * ONE);
        journal(true);
        final List<String> views = new ArrayList<>();
        m.engine.setConfigAppliedListener((view, position, time) -> views.add(view.configVersion() + "/" + view.marketCount() + "/"
                + view.assetCount() + "/" + view.riskConfigVersion(3) + "/" + view.marketGateReasons(3) + "@" + position));
        assertEquals(0, m.engine.getJournalSeq());
        final AdminAck ack = send(add());
        assertEquals(new AdminAck(7_800, 78, AdminResult.ACCEPTED, 0, 2), ack);
        assertEquals(List.of(ack, new ConfigApplied(ConfigKind.CORE, 0, 2), new ConfigApplied(ConfigKind.RISK, 4, 1),
                new AdmissionState(4, GateState.SUSPENDED, GateReason.ADMIN, HaltedBy.NONE, false, PENDING)), answers());
        final long at = m.engine.getLogPosition();
        assertEquals(List.of("2/4/4/1/" + PENDING + "@" + at), views);
        assertEquals(List.of("onOpeningBalance[1, 11, 0, " + 40 * ONE + ", " + at + "]",
                "onOpeningBalance[2, 12, 1, " + 4 * ONE + ", " + at + "]",
                "onMarketAdded[3, " + m.engine.getLastLogTime() + ", " + at + ", 4, 3, 0, 4]"), m.journal);
        assertEquals(3, m.engine.getJournalSeq());

        final CoreConfigCommand recorded = m.engine.coreConfig().recorded();
        assertArrayEquals("no row moved", catalog(3).markets, Arrays.copyOf(recorded.markets, 3));
        assertArrayEquals("no asset moved", catalog(3).assets, Arrays.copyOf(recorded.assets, 3));
        assertEquals(ROW, recorded.markets[3]);
        assertEquals(A3, recorded.assets[3]);
        final MarketRisk r = m.engine.orders().market(4);
        assertTrue(r.sameConfig(LOT, 50 * ONE, ONE, 400 * ONE, 1_500, 7, 70, 17, 60 * ONE, 300));
        assertEquals(HaltedBy.NONE, r.haltedBy);
        assertEquals(0, r.reference.configVersion);
        assertEquals("the metrics see the closed market", PENDING, new CoreMetricsView(m.engine).marketGateReasons(4));
        assertEquals(4, new CoreMetricsView(m.engine).marketCount());

        deposit(BUYER, 3, ONE);
        assertTrue("the next record follows", m.journal.get(3).startsWith("onDeposit[4, 11, 3, "));
        createAny(BUYER, 4, SIDE_SELL, ONE);
        assertEquals(CoreRejectReason.GATE_CLOSED, ((OrderReject) answers().get(0)).reason());
        createAny(BUYER, 1, SIDE_SELL, 0);
        assertArrayEquals(state(), image(new Member(state()).engine));
    }

    @Test
    public void anEmptyLedgerOpensTheJournalWithTheMarket() {
        running();
        send(add());
        assertEquals(1, m.journal.size());
        assertTrue(m.journal.get(0).startsWith("onMarketAdded[1, "));
        deposit(BUYER, 0, ONE);
        assertTrue("no opening rows after the first record", m.journal.get(1).startsWith("onDeposit[2, "));
    }

    @Test
    public void oneCommandAddsTwoAssetsAndTheNextOneNone() {
        running();
        assertEquals(AdminResult.ACCEPTED, send(add(new MarketDef(4, "A4-A3", 4, 3, ONE / 2, ONE, 100 * ONE, LOT), A3,
                new AssetDef(4, "A4", 8))).result());
        assertEquals(5, m.engine.coreConfig().assetCount());
        assertEquals("one listing does not wait for the book of the last", AdminResult.ACCEPTED,
                send(add(new MarketDef(5, "A4-A0", 4, 0, ONE / 2, ONE, 100 * ONE, LOT))).result());
        assertEquals(5, m.engine.coreConfig().assetCount());
        assertEquals(3, m.engine.coreConfig().recorded().configVersion);
        assertEquals(List.of(PENDING, PENDING), List.of(bits(4), bits(5)));
        book(new MarketDef(5, "A4-A0", 4, 0, ONE / 2, ONE, 100 * ONE, LOT));
        assertEquals(List.of(PENDING, 1), List.of(bits(4), bits(5)));
        assertArrayEquals(state(), image(new Member(state()).engine));
    }

    // ---------------------------------------------------------------- the gate

    @Test
    public void onlyTheMatchEngineEndsTheWaitForTheBook() {
        running();
        send(add());
        AdminAck ack = open(4);
        assertEquals(AdminResult.REJECTED, ack.result());
        assertEquals(CoreRejectReason.BOOK_NOT_READY.code(), ack.reason());
        assertEquals(1, answers().size());
        assertEquals(PENDING, bits(4));
        for (final GateState s : new GateState[] {GateState.OPEN, GateState.SUSPENDED}) {
            assertEquals(AdminResult.REJECTED, gate(4, s, GateReason.BOOK_PENDING).result());
            assertEquals(PENDING, bits(4));
        }
        assertEquals("a market that has its book takes no such reason", AdminResult.REJECTED,
                gate(1, GateState.SUSPENDED, GateReason.BOOK_PENDING).result());
        assertEquals(0, bits(1));

        gate(OrderEntryGate.GLOBAL, GateState.SUSPENDED, GateReason.ADMIN);
        assertEquals(AdminResult.ACCEPTED, open(OrderEntryGate.GLOBAL).result());
        assertEquals("a global OPEN", PENDING, bits(4));

        final long lost = feedSeq + 1;
        entry(x -> x.engine.onMeRelease(lost + 1, lost + 1, EPOCH, x.engine.getLastLogTime()));
        assertTrue(m.engine.gate().has(OrderEntryGate.GLOBAL, GateReason.BRIDGE_HALT));
        entry(x -> assertTrue(x.engine.onMeRelease(lost, lost, EPOCH, x.engine.getLastLogTime())));
        assertEquals("the feed reopened the exchange", 0, bits(OrderEntryGate.GLOBAL));
        assertEquals(PENDING, bits(4));
        feedSeq = lost;

        entry(x -> x.engine.orders().applyCircuitBreaker(1, 4, false, x.engine.getLastLogTime()));
        assertEquals(PENDING, bits(4));
        book(ROW);
        assertEquals("an operator still has to open it", 1, bits(4));
        assertEquals(AdminResult.ACCEPTED, open(4).result());
        assertTrue(m.engine.orders().working(4));
    }

    private void service(final long session, final SessionClass cls) {
        entry(x -> {
            x.engine.sessions().open(session, ClusterPrincipal.anyUser(CoreSessionClasses.toKit(cls), (int) session).encode());
            assertEquals(AdminResult.ACCEPTED, x.engine.applyRegisterSession(session, 8_000, cls, 0, true, 0, session, 0L,
                    x.engine.getLastLogTime()).result());
        });
    }

    private void leaves(final long session) {
        entry(x -> x.engine.onSessionClose(session, x.engine.getLastLogTime()));
        now += CoreEngine.NO_MATCHING_AFTER_SECONDS * 1_000_000L;
        entry(x -> x.engine.sweep(x.engine.getLastLogTime()));
    }

    /** NO_MATCHING is the global gate's and ends by itself, BOOK_PENDING the market's and ends with its book. */
    @Test
    public void aMarketAddedWhileNothingMatchesWaitsForItsOwnBookOnly() {
        genesis();
        service(21, SessionClass.FORWARDER);
        service(22, SessionClass.BRIDGE);
        bind();
        journal(true);
        assertEquals(AdminResult.ACCEPTED, open(OrderEntryGate.GLOBAL).result());
        depositor(BUYER);
        leaves(21);
        final int nothingMatches = 1 << GateReason.NO_MATCHING.code();
        assertEquals(nothingMatches, bits(OrderEntryGate.GLOBAL));

        assertEquals("the feed stands still but is not broken", AdminResult.ACCEPTED, send(add()).result());
        assertEquals(PENDING, bits(4));
        assertEquals(CoreRejectReason.NO_MATCHING.code(), open(OrderEntryGate.GLOBAL).reason());
        assertEquals(CoreRejectReason.BOOK_NOT_READY.code(), open(4).reason());
        createAny(BUYER, 1, SIDE_BUY, ONE);
        assertEquals(CoreRejectReason.NO_MATCHING, ((CoreEngineEvent.OrderReject) answers().get(0)).reason());
        createAny(BUYER, 4, SIDE_BUY, ONE);
        assertEquals("sending it again would not help", CoreRejectReason.GATE_CLOSED,
                ((CoreEngineEvent.OrderReject) answers().get(0)).reason());

        final byte[] both = state();
        assertArrayEquals("both reasons in one image", both, state(new Member(both)));
        service(23, SessionClass.FORWARDER);
        assertEquals("the pair is back", 0, bits(OrderEntryGate.GLOBAL));
        assertEquals(PENDING, bits(4));

        leaves(22);
        book(ROW); // its bridge was still being read when the session closed
        assertEquals("the book ends its own reason only", nothingMatches, bits(OrderEntryGate.GLOBAL));
        assertEquals(1, bits(4));
        assertEquals(AdminResult.ACCEPTED, open(4).result());
        assertFalse(m.engine.gate().admits(4));
        service(24, SessionClass.BRIDGE);
        assertTrue(m.engine.gate().admits(4));

        final Member replay = new Member(null);
        log.forEach(e -> e.apply(replay));
        assertArrayEquals(state(), state(replay));
        assertEquals(m.events(), replay.events());
        assertEquals(m.journal, replay.journal);
    }

    private static byte[] state(final Member of) {
        return image(of.engine);
    }

    @Test
    public void aRestoredImageKeepsTheReasonOnMarketGatesOnly() {
        running();
        send(add());
        final OrderEntryGate g = m.engine.gate();
        assertNull(g.restoreBreach(4));
        final int global = 1 << GateReason.BOOK_PENDING.code();
        g.restore(OrderEntryGate.GLOBAL, GateState.SUSPENDED, GateReason.BOOK_PENDING, global);
        assertTrue(g.restoreBreach(OrderEntryGate.GLOBAL).contains("market gate"));
        assertThrows(IllegalStateException.class, () -> new Member(state()));
        g.setReasons(OrderEntryGate.GLOBAL, 0);
        g.restore(4, GateState.SUSPENDED, GateReason.ADMIN, 1 | 1 << GateReason.NO_MATCHING.code());
        assertTrue(g.restoreBreach(4).contains("global gate"));
        g.restore(4, GateState.SUSPENDED, GateReason.ADMIN, 1 | 1 << 30);
        assertTrue(g.restoreBreach(4).contains("a bit of no reason"));
        g.restore(4, GateState.OPEN, GateReason.ADMIN, PENDING);
        assertTrue(g.restoreBreach(4).contains("not derived"));
    }

    // ---------------------------------------------------------------- the feed frame

    @Test
    public void theFrameOfTheMarketClearsTheWaitAndNothingElse() {
        running();
        send(add());
        book(ROW);
        assertEquals(List.of(new AdmissionState(4, GateState.SUSPENDED, GateReason.ADMIN, HaltedBy.NONE, false, 1)), answers());
        assertEquals(feedSeq, feed().lastAppliedJournalSeq());
        assertEquals(meVersion, feed().meConfigVersion());
        assertEquals(V3Genesis.ME_BEHAVIOR, feed().meBehaviorVersion());
        assertEquals(V3Genesis.ME_CAPACITY, feed().meLedgerCapacity());
        assertEquals(V3Genesis.ME_MAX_WIRE, feed().meMaxWireVersion());
        assertEquals(0, feed().marketMismatchCount());

        final byte[] sent = frame(feedSeq, feedSeq, EPOCH, meVersion, ROW);
        feed(sent);
        assertEquals("a second copy", 1, feed().duplicateCount(69));
        assertEquals(List.of(), answers());
        assertEquals(1, bits(4));
        for (final MarketDef row : List.of(otherRows().get(0), otherRows().get(3), otherRows().get(4), otherRows().get(5),
                new MarketDef(5, "A3-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT))) {
            final Member copy = new Member(state());
            final byte[] other = frame(feedSeq, feedSeq, EPOCH, meVersion, row);
            copy.demuxer.dispatchTrusted(new UnsafeBuffer(other), 0, other.length, now);
            assertEquals("a copy with other content: " + row, FeedHaltReason.SOURCE_SCHEMA, copy.engine.feed().latchReason());
        }
        final Member copy = new Member(state());
        final byte[] other = frame(feedSeq, feedSeq, EPOCH, meVersion + 1, ROW);
        copy.demuxer.dispatchTrusted(new UnsafeBuffer(other), 0, other.length, now);
        assertEquals(FeedHaltReason.SOURCE_SCHEMA, copy.engine.feed().latchReason());
    }

    @Test
    public void theFrameIsAdmittedLikeEveryFeedFrame() {
        running();
        send(add());
        final byte[] at = state();
        final byte[][] bad = {frame(feedSeq + 2, feedSeq + 2, EPOCH, 9, ROW), frame(feedSeq + 1, feedSeq + 1, EPOCH + 1, 9, ROW),
                frame(0, feedSeq + 1, EPOCH, 9, ROW), frame(feedSeq + 1, 0, EPOCH, 9, ROW)};
        for (int i = 0; i < bad.length; i++) {
            final Member x = new Member(at);
            x.demuxer.dispatchTrusted(new UnsafeBuffer(bad[i]), 0, bad[i].length, now);
            assertTrue("frame " + i, x.engine.feed().latched());
            assertEquals(feedSeq, x.engine.feed().lastAppliedJournalSeq());
            assertEquals(PENDING, x.engine.gate().reasons(4));
        }
        final byte[] poison = frame(feedSeq + 1, feedSeq + 1, EPOCH, 9, ROW);
        poison[MessageHeaderEncoder.ENCODED_LENGTH + MeMarketAddedEncoder.symbolEncodingOffset() + 1] = 0x07;
        feed(poison);
        assertEquals(FeedHaltReason.SOURCE_SCHEMA, feed().latchReason());
        assertEquals(PENDING, bits(4));
    }

    @Test
    public void aConfigVersionThatDoesNotRiseStopsTheFeed() {
        running();
        send(add());
        for (final long version : new long[] {0, V3Genesis.ME_CONFIG_VERSION}) {
            final Member x = new Member(state());
            final byte[] f = frame(feedSeq + 1, feedSeq + 1, EPOCH, version, ROW);
            x.demuxer.dispatchTrusted(new UnsafeBuffer(f), 0, f.length, now);
            assertEquals(FeedHaltReason.SOURCE_SCHEMA, x.engine.feed().latchReason());
            assertEquals(feedSeq, x.engine.feed().lastAppliedJournalSeq());
            assertEquals(PENDING, x.engine.gate().reasons(4));
            assertEquals(V3Genesis.ME_CONFIG_VERSION, x.engine.feed().meConfigVersion());
        }
        book(ROW);
        // the version of the frame counts for the next EngineConfig as well
        final long s = feedSeq + 1;
        entry(x -> assertFalse(x.engine.onMeEngineConfig(s, s, EPOCH, meVersion, V3Genesis.ME_BEHAVIOR, V3Genesis.ME_CAPACITY,
                V3Genesis.ME_MAX_WIRE, ConfigDecision.BUMP, x.engine.getLastLogTime(), id -> { })));
        assertEquals(FeedHaltReason.SOURCE_SCHEMA, feed().latchReason());
    }

    @Test
    public void aMarketTheCoreDoesNotWaitForStaysClosedAndTheOthersTrade() {
        running();
        depositor(BUYER);
        depositor(SELLER);
        send(add());
        long mismatches = 0;
        for (final int i : new int[] {0, 3, 4, 5}) {
            book(otherRows().get(i));
            assertEquals(++mismatches, feed().marketMismatchCount());
            assertEquals(PENDING, bits(4));
        }
        for (final int id : new int[] {5, 64, 65, 0, -1, Integer.MIN_VALUE, Integer.MAX_VALUE}) {
            book(new MarketDef(id, "A3-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT));
            assertEquals("market " + id, ++mismatches, feed().marketMismatchCount());
            assertEquals(List.of(), answers());
        }
        assertFalse(feed().latched());
        assertEquals(feedSeq, feed().lastAppliedJournalSeq());
        assertEquals(CoreRejectReason.BOOK_NOT_READY.code(), open(4).reason());
        trade(1, 1, create(BUYER, 1, SIDE_BUY, ONE), create(SELLER, 1, SIDE_SELL, ONE), ONE);

        // an open market whose book is announced again: closed, whatever the row
        book(m.engine.coreConfig().market(2));
        assertEquals(PENDING, bits(2));
        assertEquals(0, bits(1) | bits(3) | bits(OrderEntryGate.GLOBAL));
        assertEquals(CoreRejectReason.BOOK_NOT_READY.code(), open(2).reason());
        assertArrayEquals(state(), image(new Member(state()).engine));
        book(ROW);
        assertEquals("the right row still counts", 1, bits(4));
    }

    /** Only a person opens a market again that the match engine reported with another row, also when it was open. */
    @Test
    public void aMarketClosedByAnotherRowIsOpenedByAnOperatorOnly() {
        running();
        depositor(BUYER);
        depositor(SELLER);
        send(add());
        book(ROW);
        open(4);
        assertEquals(0, bits(4));
        final List<byte[]> images = new ArrayList<>();
        final List<Integer> from = new ArrayList<>();
        final Runnable cut = () -> {
            images.add(state());
            from.add(log.size());
        };
        cut.run();
        book(otherRows().get(3));
        assertEquals(PENDING, bits(4));
        assertEquals("one change of the gate, one report of it", 1,
                answers().stream().filter(CoreEngineEvent.AdmissionState.class::isInstance).count());
        assertEquals(CoreRejectReason.BOOK_NOT_READY.code(), open(4).reason());
        cut.run();
        book(ROW);
        assertEquals("the right row ends the wait only", 1 << GateReason.ADMIN.code(), bits(4));
        assertFalse(m.engine.gate().admits(4));
        cut.run();
        assertEquals(AdminResult.ACCEPTED, open(4).result());
        assertEquals(0, bits(4));
        create(BUYER, 4, SIDE_BUY, ONE);
        for (int i = 0; i < images.size(); i++) {
            final Member restored = new Member(images.get(i));
            log.subList(from.get(i), log.size()).forEach(e -> e.apply(restored));
            assertArrayEquals("restored at cut " + i, state(), image(restored.engine));
        }
        final Member replayed = new Member(null);
        log.forEach(e -> e.apply(replayed));
        assertArrayEquals(state(), image(replayed.engine));
        assertEquals(m.events(), replayed.events());
    }

    @Test
    public void aSkippedReportLeavesItsMarketClosedAndTheOthersGoOn() {
        running();
        depositor(BUYER);
        depositor(SELLER);
        send(add());
        final long refused = ++feedSeq;
        feed(frame(refused, refused, EPOCH, V3Genesis.ME_CONFIG_VERSION, ROW));
        assertEquals(FeedHaltReason.SOURCE_SCHEMA, feed().latchReason());
        entry(x -> x.engine.applyFeedLatchClear(1L, FeedHaltReason.SOURCE_SCHEMA, refused, x.engine.getLastLogTime()));
        assertFalse(feed().latched());
        assertEquals(refused, feed().lastAppliedJournalSeq());
        assertEquals(PENDING, bits(4));
        assertEquals("the OPEN names the halt it ends", CoreRejectReason.HALT_HOLDER_PENDING.code(), open(OrderEntryGate.GLOBAL).reason());
        assertEquals(AdminResult.ACCEPTED, gate(OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.BRIDGE_HALT).result());
        assertEquals(CoreRejectReason.BOOK_NOT_READY.code(), open(4).reason());
        trade(1, 1, create(BUYER, 1, SIDE_BUY, ONE), create(SELLER, 1, SIDE_SELL, ONE), ONE);
        assertEquals(PENDING, bits(4));
        assertArrayEquals(state(), image(new Member(state()).engine));
    }

    @Test
    public void duringAStartCheckAnUnknownRowProvesALostTail() {
        running();
        deposit(BUYER, 0, 40 * ONE);
        final List<MarketDef> rows = new ArrayList<>(List.of(ROW, new MarketDef(1, "A3-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT),
                new MarketDef(Integer.MIN_VALUE, "A3-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT),
                new MarketDef(Integer.MAX_VALUE, "A3-A0", 3, 0, ONE / 2, ONE, 100 * ONE, LOT)));
        newTerm();
        for (final MarketDef row : rows) {
            for (final long version : new long[] {V3Genesis.ME_CONFIG_VERSION + 1, V3Genesis.ME_CONFIG_VERSION}) {
                proves(row, version); // also with a version that would stop the feed: this rule comes first
            }
        }
        moneyAnswers(m.engine.getJournalSeq());
        matchHead(feedSeq);
        operatorPasses();
        send(add());
        newTerm();
        for (final int i : new int[] {0, 3, 4, 5}) {
            proves(otherRows().get(i), V3Genesis.ME_CONFIG_VERSION + 1);
        }
        book(ROW);
        assertEquals("the row it waits for is taken during a check", 1, bits(4));
        assertFalse(m.engine.startCheck().behind());
        assertEquals(1, m.engine.startCheck().openChecks());
        // a copy of an entry this core has is no proof
        feed(frame(feedSeq, feedSeq, EPOCH, meVersion, ROW));
        assertEquals(1, feed().duplicateCount(69));
        assertFalse(m.engine.startCheck().behind());
    }

    private void proves(final MarketDef row, final long version) {
        final Member x = new Member(state());
        final long s = feedSeq + 1;
        final int before = x.engine.gate().reasons(4);
        final byte[] f = frame(s, s, EPOCH, version, row);
        x.demuxer.dispatchTrusted(new UnsafeBuffer(f), 0, f.length, now);
        final StartCheck check = x.engine.startCheck();
        assertEquals(row.toString(), CoreBehindCause.UNKNOWN_MARKET, check.behindCause());
        assertEquals(s, check.behindSeq());
        assertEquals(0, check.behindOrderId());
        assertEquals(FeedHaltReason.CORE_BEHIND, x.engine.feed().latchReason());
        assertEquals("the cursor stops before it", feedSeq, x.engine.feed().lastAppliedJournalSeq());
        assertEquals(V3Genesis.ME_CONFIG_VERSION, x.engine.feed().meConfigVersion());
        assertTrue(x.engine.gate().has(OrderEntryGate.GLOBAL, GateReason.CORE_BEHIND));
        assertEquals(before, x.engine.gate().reasons(4));
        assertEquals(0, x.engine.feed().marketMismatchCount());
        assertEquals(List.of(), x.journal);
        final byte[] image = image(x.engine);
        assertArrayEquals(image, image(new Member(image).engine));
        // the record of this cause: no order, an entry after the cursor
        assertNull(check.restoreBreach(x.engine.getNextOrderId(), now, x.engine.getJournalSeq(), feedSeq));
        assertTrue(check.restoreBreach(x.engine.getNextOrderId(), now, x.engine.getJournalSeq(), s).startsWith("CORE_BEHIND"));
        for (final CoreBehindCause cause : new CoreBehindCause[] {CoreBehindCause.UNKNOWN_MARKET, CoreBehindCause.UNKNOWN_ORDER,
                CoreBehindCause.NEWER_ATTEMPT}) {
            final StartCheck bad = new StartCheck();
            bad.proveBehind(cause, 5, cause == CoreBehindCause.UNKNOWN_MARKET ? 1 : 0, 10);
            assertTrue(bad.restoreBreach(1, 10, 0, 4).startsWith("CORE_BEHIND"));
        }
    }

    // ---------------------------------------------------------------- the life of the market

    private long total(final int asset) {
        long sum = 0;
        for (final long user : new long[] {BUYER, SELLER, IDLE}) {
            final var a = m.engine.account(user);
            sum += a.available(asset) + a.locked(asset);
        }
        return sum;
    }

    /**
     * Users from before the listing trade in the new market with the new asset. The whole log on a new member, and the
     * image after every single entry with the rest of the log, end in the bytes, answers and journal records of the member
     * that ran it.
     */
    @Test
    public void oldUsersTradeTheNewMarketAndEveryReplayEndsTheSame() {
        running();
        journal(false);
        depositor(BUYER);
        depositor(SELLER);
        depositor(IDLE);
        journal(true);
        final long resting = create(BUYER, 1, SIDE_BUY, ONE);
        send(add());
        createAny(BUYER, 4, SIDE_BUY, ONE);
        createAny(BUYER, 1, SIDE_BUY, ONE);
        book(ROW);
        open(4);
        deposit(SELLER, 3, 10 * ONE);
        final long[] totals = {total(0), total(1), total(2), total(3)};
        final long buy = create(BUYER, 4, SIDE_BUY, 2 * ONE);
        final long sell = create(SELLER, 4, SIDE_SELL, 3 * ONE);
        assertEquals(3 * ONE, m.engine.account(SELLER).locked(3));
        trade(1, 4, buy, sell, ONE);
        trade(2, 4, buy, sell, ONE);
        cancel(SELLER, 4, sell);
        cancel(BUYER, 1, resting);
        for (int asset = 0; asset < 4; asset++) {
            assertEquals("asset " + asset + " is conserved", totals[asset], total(asset));
        }
        assertEquals(2 * ONE, m.engine.account(BUYER).available(3));
        assertEquals(8 * ONE, m.engine.account(SELLER).available(3));
        assertEquals(0, m.engine.account(SELLER).locked(3));
        assertEquals(50 * ONE, m.engine.account(SELLER).available(0));
        assertEquals(2 * ONE, m.engine.orders().user(BUYER).position(4));
        withdraw(BUYER, 3, 2 * ONE);
        assertEquals(totals[3] - 2 * ONE, total(3));
        newTerm();
        moneyAnswers(m.engine.getJournalSeq());
        matchHead(feedSeq);
        operatorPasses();
        send(add(new MarketDef(5, "A5-A4", 5, 4, ONE / 2, ONE, 100 * ONE, LOT), new AssetDef(4, "A4", 8), new AssetDef(5, "A5", 8)));
        book(new MarketDef(5, "A5-A4", 5, 4, ONE / 2, ONE, 100 * ONE, LOT));
        open(5);
        deposit(IDLE, 5, ONE);
        create(IDLE, 5, SIDE_SELL, ONE);

        final byte[] live = state();
        m.engine.verifyRestoredInvariants();
        final Member replayed = new Member(null);
        final List<byte[]> images = new ArrayList<>();
        final List<int[]> written = new ArrayList<>();
        for (final Entry e : log) {
            e.apply(replayed);
            images.add(image(replayed.engine));
            written.add(new int[] {replayed.sink.events().size(), replayed.journal.size()});
        }
        assertArrayEquals(live, image(replayed.engine));
        assertEquals(m.events(), replayed.events());
        assertEquals(m.journal, replayed.journal);
        for (int i = 2; i < log.size(); i++) {
            final Member restored = new Member(images.get(i));
            for (final Entry e : log.subList(i + 1, log.size())) {
                e.apply(restored);
            }
            assertArrayEquals("image after entry " + i, live, image(restored.engine));
            assertEquals("answers after entry " + i, m.events().subList(written.get(i)[0], m.events().size()), restored.events());
            assertEquals("records after entry " + i, m.journal.subList(written.get(i)[1], m.journal.size()), restored.journal);
        }
    }

    /**
     * The whole order path of users from before the listing (create, fill, cancel, the match engine's answers, the sweep)
     * costs nothing more in the added market than in a market of the genesis.
     */
    @Test
    public void theOrderPathOfTheAddedMarketAllocatesNoMoreThanAGenesisMarket() {
        running();
        service(21, SessionClass.FORWARDER); // the cycles take hours of log time: without the pair the gate would close
        service(22, SessionClass.BRIDGE);
        for (final long user : new long[] {BUYER, SELLER}) {
            deposit(user, 0, 1L << 50);
            deposit(user, 1, 1L << 50);
        }
        create(BUYER, 1, SIDE_BUY, ONE); // both are known before the listing
        create(SELLER, 1, SIDE_BUY, ONE);
        send(add());
        book(ROW);
        open(4);
        deposit(BUYER, 3, 1L << 50);
        deposit(SELLER, 3, 1L << 50);
        for (final int market : new int[] {1, 4}) {
            final RiskConfigSetCommand r = risk(market);
            r.configVersion = 2;
            r.maxOrdersPerSec = r.maxOrdersPerMin = 1_000_000;
            r.maxPositionPerMarket = Long.MAX_VALUE;
            m.engine.orders().applyRiskConfigSet(r, now);
        }
        final CoreEngine e = m.engine;
        // no release is confirmed here, so every order that ended keeps its place
        com.openexchange.core.determinism.V3Genesis.boundUsersAndOrders(e, com.openexchange.core.determinism.V3Genesis.USERS, 1_000_000);
        e.setEventSink(new com.openexchange.core.infrastructure.publisher.CoreEventPublisher(
                (buffer, offset, bytes, channel, routing) -> { }));
        e.setMoneyJournalSink(MoneyJournalSink.NO_OP);
        final CreateOrderCommand c = new CreateOrderCommand();
        final CancelOrderCommand x = new CancelOrderCommand();
        final long before = e.getLastAppliedTradeId();
        orderCycle(e, c, x, 1, 30_000); // compiles, and fills the request table, the event ring and the pools
        orderCycle(e, c, x, 4, 30_000);
        final var threads = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
        // The compiler swaps code while this runs, and an object it can leave out in one version (the sweep's handler, 16
        // bytes) it makes in another: every market then takes more or less from the same moment on. So the two are only
        // compared over a stretch in which no such moment lies: both halves of it give the same for each market. A
        // market that really takes more takes it in every version and in every half.
        final int[] order = {1, 4, 4, 1};
        final long[][] least = new long[2][2]; // half, market; the least, as the release backlog of this test only grows
        int cycles = 60_000;
        int stretches = 0;
        do {
            assertTrue("no steady stretch: " + java.util.Arrays.deepToString(least), stretches++ < 50);
            for (final long[] half : least) {
                half[0] = half[1] = Long.MAX_VALUE;
                for (final int market : order) {
                    final int m = market == 1 ? 0 : 1;
                    final long at = threads.getCurrentThreadAllocatedBytes();
                    orderCycle(e, c, x, market, 500);
                    half[m] = Math.min(half[m], threads.getCurrentThreadAllocatedBytes() - at);
                    cycles += 500;
                }
            }
        } while (!java.util.Arrays.equals(least[0], least[1]));
        assertEquals("every cycle traded", before + cycles, e.getLastAppliedTradeId());
        assertTrue("genesis market " + least[0][0] + ", added market " + least[0][1], least[0][1] <= least[0][0]);
    }

    /** A buy and a sell: one lot trades, the rest of both is cancelled. */
    private void orderCycle(final CoreEngine e, final CreateOrderCommand c, final CancelOrderCommand x, final int market,
                            final int n) {
        for (int i = 0; i < n; i++) {
            now += 1_000_000_000; // every request id of the cycle before is over
            e.sweep(now);
            final long buyer = i % 2 == 0 ? BUYER : SELLER;
            final long seller = i % 2 == 0 ? SELLER : BUYER;
            final long buy = place(e, c, market, buyer, SIDE_BUY);
            final long sell = place(e, c, market, seller, SIDE_SELL);
            feedSeq++;
            e.onMeTrade(feedSeq, feedSeq, e.getLastAppliedTradeId() + 1, market, 100 + buy, buyer, 100 + sell, seller, PX, LOT,
                    true, now, buy, sell, EPOCH, now);
            end(e, x, market, buyer, buy);
            end(e, x, market, seller, sell);
        }
    }

    private long place(final CoreEngine e, final CreateOrderCommand c, final int market, final long user, final int side) {
        c.reset();
        c.userId = user;
        c.marketId = market;
        c.side = side;
        c.price = PX;
        c.quantity = 2 * LOT;
        c.requestIdLow = ++request;
        final long id = e.getNextOrderId();
        e.orders().applyCreate(c, now);
        return id;
    }

    private void end(final CoreEngine e, final CancelOrderCommand x, final int market, final long user, final long order) {
        x.reset();
        x.userId = user;
        x.orderId = order;
        x.requestIdLow = ++request;
        e.orders().applyCancel(x, now);
        feedSeq++;
        e.onMeTerminal(feedSeq, feedSeq, 100 + order, user, market, 3, 255, now, order, EPOCH, now);
    }

    /** A stop of the buyer that waits in the core. */
    private long stop() {
        final CreateOrderCommand c = new CreateOrderCommand();
        c.reset();
        c.userId = BUYER;
        c.marketId = 4;
        c.side = SIDE_BUY;
        c.orderType = OrderEngine.TYPE_STOP_LIMIT;
        c.stopPrice = PX;
        c.price = PX;
        c.quantity = ONE;
        c.requestIdLow = ++request;
        entry(x -> x.engine.orders().applyCreate(c, x.engine.getLastLogTime()));
        assertEquals(5 * ONE, m.engine.account(BUYER).locked(0));
        return orderId();
    }

    @Test
    public void aStopInTheNewMarketFiresAtItsFirstOpeningsTick() {
        running();
        depositor(BUYER);
        send(add());
        book(ROW);
        open(4);
        stop();
        final Consumer<Member> tick = x -> x.engine.orders().applyMarketTick(4, 1, PX - ONE, PX, 0L, 0L, EPOCH, x.engine.getLastLogTime());
        final Member restored = new Member(state());
        entry(tick::accept);
        log.get(log.size() - 1).apply(restored);
        assertTrue("the first opening is no reopening", answers().stream().anyMatch(CoreEngineEvent.MeDispatch.class::isInstance));
        assertArrayEquals(state(), image(restored.engine));
    }

    /**
     * A stop cancelled during a start check waits for its end and ends at the next sweep, in an added market as in any
     * other, also when that market was closed again because the match engine reported another row.
     */
    @Test
    public void anOrderHeldByAStartCheckEndsAtTheNextSweepOfTheAddedMarket() {
        for (final boolean closedAgain : new boolean[] {false, true}) {
            final AddMarketTest t = new AddMarketTest();
            t.running();
            t.depositor(BUYER);
            t.send(t.add());
            t.book(ROW);
            t.open(4);
            final long id = t.stop();
            if (closedAgain) {
                t.book(otherRows().get(3));
                assertEquals(PENDING, t.bits(4));
            }
            t.newTerm();
            final CancelOrderCommand c = new CancelOrderCommand();
            c.reset();
            c.userId = BUYER;
            c.orderId = id;
            c.requestIdLow = ++t.request;
            t.entry(x -> x.engine.orders().applyCancel(c, x.engine.getLastLogTime()));
            t.entry(x -> x.engine.sweep(x.engine.getLastLogTime()));
            assertEquals("held", 5 * ONE, t.m.engine.account(BUYER).locked(0));
            assertTrue(t.m.engine.orders().orders().get(id).has(CoreOrder.F_CANCEL_PENDING));
            final Member duringCheck = new Member(t.state());
            final int from = t.log.size();
            t.moneyAnswers(t.m.engine.getJournalSeq());
            t.matchHead(t.feedSeq);
            t.operatorPasses();
            assertEquals(0, t.m.engine.startCheck().openChecks());
            final Member afterCheck = new Member(t.state());
            t.entry(x -> x.engine.sweep(x.engine.getLastLogTime()));
            assertNull(t.m.engine.orders().orders().get(id));
            assertEquals(0, t.m.engine.account(BUYER).locked(0));
            assertEquals(40 * ONE, t.m.engine.account(BUYER).available(0));
            assertTrue("no order goes to the match engine, only the release of the ended one", t.answers().stream()
                    .noneMatch(a -> a instanceof CoreEngineEvent.MeDispatch d
                            && d.kind() != com.openexchange.core.domain.DispatchKind.RELEASE_ID));
            for (int i = from; i < t.log.size(); i++) {
                t.log.get(i).apply(duringCheck);
            }
            t.log.get(t.log.size() - 1).apply(afterCheck);
            assertArrayEquals(t.state(), image(duringCheck.engine));
            assertArrayEquals(t.state(), image(afterCheck.engine));
        }
    }
}
