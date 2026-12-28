// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.WireCapture;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.HaltedBy;
import com.openexchange.core.domain.ReferencePriceRefusal;
import com.openexchange.core.infrastructure.generated.AddMarketDecoder;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CircuitBreakerEncoder;
import com.openexchange.core.infrastructure.generated.ConfigAppliedDecoder;
import com.openexchange.core.infrastructure.generated.ConfigKind;
import com.openexchange.core.infrastructure.generated.CoreConfigDecoder;
import com.openexchange.core.infrastructure.generated.MeCommandReleaseDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.ReferenceMode;
import com.openexchange.core.infrastructure.generated.ReferencePriceAckDecoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceConfigSetEncoder;
import com.openexchange.core.infrastructure.generated.ReferencePricesEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionDecoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.StartCheckReportDecoder;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The reference price frames through the demuxer: their shape, who may send them, the answer, and that they decide nothing. */
public class ReferencePriceFramesTest {

    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    private static final long ONE = CoreFrameStory.ONE;
    private static final long SECOND = 1_000_000L;
    private static final int LIVE = 1;
    private static final int NONE = 2;

    /** One entry as raw wire values. */
    private record Entry(int market, int source, int state, int sources, long price, long timeUs, long ageUs) {
        static Entry live(final int market, final long price, final long timeUs) {
            return new Entry(market, 7, LIVE, 3, price, timeUs, 0);
        }
    }

    private final UnsafeBuffer buf = new UnsafeBuffer(new byte[8192]);
    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private long position = 100;

    private byte[] out(final int encodedLength) {
        final byte[] bytes = new byte[HEADER + encodedLength];
        buf.getBytes(0, bytes);
        return bytes;
    }

    private byte[] prices(final long corr, final Entry... entries) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final ReferencePricesEncoder e = new ReferencePricesEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(corr)
                .senderSeq(1);
        final ReferencePricesEncoder.PricesEncoder g = e.pricesCount(entries.length);
        for (int i = 0; i < entries.length; i++) {
            final Entry x = entries[i];
            g.next().marketId(x.market).sourceId(x.source).sources((short) x.sources).price(x.price).priceTimeUs(x.timeUs)
                    .ageUs(x.ageUs);
            // the group starts after the root block with its own 4-byte header
            buf.putByte(HEADER + ReferencePricesEncoder.BLOCK_LENGTH + 4 + i * ReferencePricesEncoder.PricesEncoder.sbeBlockLength()
                    + ReferencePricesEncoder.PricesEncoder.stateEncodingOffset(), (byte) x.state);
        }
        return out(e.encodedLength());
    }

    private byte[] config(final long corr, final long version, final int market, final int mode) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final ReferencePriceConfigSetEncoder e = new ReferencePriceConfigSetEncoder().wrapAndApplyHeader(buf, 0, header)
                .correlationId(corr).configVersion(version).marketId(market).mode(ReferenceMode.RECORD).sourceId(7)
                .maxAgeUs(10 * SECOND).stepBps(100).stepConfirm(3).maxSkewUs(2 * SECOND).collarBps(0).required(BoolFlag.FALSE)
                .haltBps(0).haltTrades(0);
        buf.putByte(HEADER + ReferencePriceConfigSetEncoder.modeEncodingOffset(), (byte) mode);
        return out(e.encodedLength());
    }

    private FrameReplica booted() {
        final FrameReplica r = new FrameReplica();
        com.openexchange.core.determinism.V3Genesis.boot(r.engine, 1_000L * SECOND);
        return r;
    }

    private void send(final FrameReplica r, final long session, final byte[] frame, final long now) {
        position += 64;
        r.apply(new CoreFrameStory.Step(CoreFrameStory.Kind.FRAME, frame, now, session, position));
    }

    private long session(final FrameReplica r, final long id, final SessionClass c, final int identity) {
        r.engine.sessions().open(id, ClusterPrincipal.anyUser(CoreSessionClasses.toKit(c), identity).encode());
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final RegisterSessionEncoder e = new RegisterSessionEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(1)
                .sessionClass(c).readerKind((short) 0).resumable(BoolFlag.TRUE).identity(0).sourceEpoch(0);
        e.channels().clear();
        send(r, id, out(e.encodedLength()), 1_000L * SECOND);
        assertTrue(c + " registered", r.engine.sessions().get(id).isRegistered());
        return id;
    }

    private static List<CoreEngineEvent> since(final FrameReplica r, final int from) {
        return List.copyOf(r.sink.events().subList(from, r.eventCount()));
    }

    // ---------------------------------------------------------------- the frame

    @Test
    public void aMalformedFrameIsRefusedWholeAndCounted() {
        final FrameReplica r = booted();
        final long now = 1_000L * SECOND;
        final long price = session(r, 5, SessionClass.PRICE, 31);
        for (int m = 1; m <= 5; m++) {
            send(r, CoreFrameStory.TRUSTED, config(m, 1, m, 1), now);
        }
        final Entry good = Entry.live(1, 100 * ONE, now);
        final List<Entry[]> malformed = List.of(
                new Entry[0],
                new Entry[] {good, new Entry(2, 7, 0, 3, 100 * ONE, now, 0)},
                new Entry[] {good, new Entry(2, 7, 3, 3, 100 * ONE, now, 0)},
                new Entry[] {good, new Entry(2, 7, 255, 3, 100 * ONE, now, 0)},
                new Entry[] {good, new Entry(2, 7, NONE, 0, 100 * ONE, now, 0)},
                new Entry[] {good, new Entry(2, 7, LIVE, 3, 0, now, 0)},
                new Entry[] {good, new Entry(2, 7, LIVE, 0, 100 * ONE, now, 0)},
                new Entry[] {good, Entry.live(1, 100 * ONE, now)},
                new Entry[] {good, Entry.live(3, 100 * ONE, now), Entry.live(2, 100 * ONE, now)},
                new Entry[] {new Entry(1, 7, 3, 3, 100 * ONE, now, 0), Entry.live(2, 100 * ONE, now)});
        long poison = r.demuxer.decodeRejectCount();
        final byte[] before = r.image();
        for (int i = 0; i < malformed.size(); i++) {
            final int from = r.eventCount();
            send(r, price, prices(9, malformed.get(i)), now);
            assertEquals("frame " + i + " is counted", ++poison, r.demuxer.decodeRejectCount());
            assertEquals("frame " + i + " has no answer", List.of(), since(r, from));
            assertArrayEquals("frame " + i + ": not one entry applied", before, r.image());
        }
        assertEquals(0L, r.demuxer.applyErrorCount());
        final int from = r.eventCount();
        send(r, price, prices(10, good, new Entry(2, 7, NONE, 0, 0, now, 0)), now);
        assertEquals("the good entry of all of them", List.of(new CoreEngineEvent.ReferencePriceAck(10, 2, 0, 0,
                ReferencePriceRefusal.NONE)), since(r, from));
        assertEquals("the sender is the session's authenticated id", 31L, r.engine.orders().market(1).reference.followed);
    }

    @Test
    public void aFrameHoldsOneToSixtyFourEntriesAndItsExactLength() {
        final FrameReplica r = booted();
        final long price = session(r, 5, SessionClass.PRICE, 31);
        final IntFunction<byte[]> of = n -> {
            final Entry[] entries = new Entry[n];
            for (int i = 0; i < n; i++) {
                entries[i] = Entry.live(i + 1, 100 * ONE, 1);
            }
            return prices(3, entries);
        };
        final long shape = r.demuxer.frameShapeRejectCount();
        int from = r.eventCount();
        send(r, price, of.apply(64), 1_000L * SECOND);
        assertEquals("five markets are off, the rest unknown", List.of(new CoreEngineEvent.ReferencePriceAck(3, 0, 64, 1,
                ReferencePriceRefusal.OFF)), since(r, from));
        assertEquals(shape, r.demuxer.frameShapeRejectCount());
        final byte[] two = of.apply(2);
        from = r.eventCount();
        send(r, price, of.apply(65), 1_000L * SECOND);
        send(r, price, java.util.Arrays.copyOf(two, two.length - 1), 1_000L * SECOND);
        send(r, price, java.util.Arrays.copyOf(two, two.length + 1), 1_000L * SECOND);
        assertEquals(shape + 3, r.demuxer.frameShapeRejectCount());
        assertEquals(List.of(), since(r, from));
    }

    /** What goes out: the answer to the sender alone, the settings to everybody. */
    @Test
    public void theAnswerGoesToTheSenderAndTheSettingsToEverybody() {
        final FrameReplica r = booted();
        final List<String> sent = new ArrayList<>();
        r.engine.setEventSink(new CoreEventPublisher((buffer, offset, length, channel, routing) -> {
            final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(buffer, offset);
            final StringBuilder s = new StringBuilder().append(h.templateId()).append(' ').append(routing);
            switch (h.templateId()) {
                case ReferencePriceAckDecoder.TEMPLATE_ID -> {
                    final var d = new ReferencePriceAckDecoder().wrapAndApplyHeader(buffer, offset, h);
                    s.append(" corr=" + d.correlationId() + " accepted=" + d.accepted() + " refused=" + d.refused() + " first="
                            + d.firstRefusedMarketId() + " " + d.firstReason());
                }
                case ConfigAppliedDecoder.TEMPLATE_ID -> {
                    final var d = new ConfigAppliedDecoder().wrapAndApplyHeader(buffer, offset, h);
                    assertEquals(ConfigKind.REFERENCE, d.kind());
                    s.append(" market=" + d.marketId() + " version=" + d.configVersion());
                }
                case AdminAckDecoder.TEMPLATE_ID -> {
                    final var d = new AdminAckDecoder().wrapAndApplyHeader(buffer, offset, h);
                    s.append(" ref=" + d.refTemplateId() + " " + d.result());
                }
                default -> { }
            }
            sent.add(s.toString());
        }));
        final long now = 1_000L * SECOND;
        send(r, CoreFrameStory.TRUSTED, config(4, 6, 2, 1), now);
        for (final ReferencePriceRefusal reason : ReferencePriceRefusal.values()) { // the two enums are one
            assertEquals(reason.name(), com.openexchange.core.infrastructure.generated.ReferencePriceRefusal
                    .get((short) reason.code()).name());
        }
        send(r, CoreFrameStory.TRUSTED, prices(5, Entry.live(2, 100 * ONE, now), Entry.live(3, 100 * ONE, now)), now);
        assertEquals(List.of("106 ORIGIN ref=82 ACCEPTED", "109 BROADCAST market=2 version=6",
                "119 ORIGIN corr=5 accepted=1 refused=1 first=3 OFF").toString().replaceAll("10[69]", "#"),
                sent.toString().replaceAll("\\b(" + AdminAckDecoder.TEMPLATE_ID + "|" + ConfigAppliedDecoder.TEMPLATE_ID + ")\\b", "#"));
    }

    // ---------------------------------------------------------------- who may send

    @Test
    public void onlyPriceSendsPricesAndOnlyAdminTheSettings() {
        for (final SessionClass c : SessionClass.values()) {
            if (c == SessionClass.NULL_VAL || c == SessionClass.UNSET || c == SessionClass.REPLICA) {
                continue; // a REPLICA key has no ingress at all
            }
            final FrameReplica r = booted();
            final long now = 1_000L * SECOND;
            final long s = session(r, 5, c, 31);
            for (final int template : new int[] {81, 82}) {
                final boolean allowed = c == (template == 81 ? SessionClass.PRICE : SessionClass.ADMIN);
                final byte[] before = r.image();
                final int from = r.eventCount();
                send(r, s, template == 81 ? prices(5, Entry.live(1, 100 * ONE, now)) : config(5, 1, 1, 1), now);
                final CoreEngineEvent answer = since(r, from).get(0);
                if (allowed) {
                    assertTrue(c + " " + answer, template == 81 ? answer instanceof CoreEngineEvent.ReferencePriceAck
                            : answer instanceof CoreEngineEvent.AdminAck ack && ack.result() == AdminResult.ACCEPTED);
                    continue;
                }
                final CoreEngineEvent.OrderReject reject = (CoreEngineEvent.OrderReject) answer;
                assertEquals(CoreRejectReason.UNAUTHORIZED_CLASS, reject.reason());
                assertEquals(template, reject.refTemplateId());
                assertArrayEquals(c + " changed nothing", before, r.image());
            }
        }
    }

    @Test
    public void aPriceKeySendsNothingButPrices() {
        final FrameReplica r = booted();
        final long s = session(r, 5, SessionClass.PRICE, 31);
        final byte[] before = r.image();
        int probed = 0;
        for (int t = 0; t < 256; t++) {
            final int block = CoreSbeDemuxer.blockLength(t);
            if (block < 0 || t == RegisterSessionDecoder.TEMPLATE_ID || t == 81) {
                continue;
            }
            buf.setMemory(0, buf.capacity(), (byte) 0);
            header.wrap(buf, 0).blockLength(block).templateId(t).schemaId(MessageHeaderEncoder.SCHEMA_ID)
                    .version(MessageHeaderEncoder.SCHEMA_VERSION);
            int length = block;
            for (final int entry : groups(t)) { // empty groups
                buf.putShort(HEADER + length, (short) entry, java.nio.ByteOrder.LITTLE_ENDIAN);
                length += 4;
            }
            final int from = r.eventCount();
            send(r, s, out(length), 1_000L * SECOND);
            final CoreEngineEvent.OrderReject reject = (CoreEngineEvent.OrderReject) since(r, from).get(0);
            assertEquals("template " + t, CoreRejectReason.UNAUTHORIZED_CLASS, reject.reason());
            assertEquals(t, reject.refTemplateId());
            probed++;
        }
        assertTrue("every other command: " + probed, probed > 30);
        assertArrayEquals(before, r.image());
    }

    private static int[] groups(final int template) {
        return switch (template) {
            case MeJournalTradeBatchDecoder.TEMPLATE_ID -> new int[] {MeJournalTradeBatchDecoder.TradesDecoder.sbeBlockLength()};
            case MeCommandReleaseDecoder.TEMPLATE_ID -> new int[] {MeCommandReleaseDecoder.ReleasesDecoder.sbeBlockLength()};
            case CoreConfigDecoder.TEMPLATE_ID -> new int[] {CoreConfigDecoder.MarketsDecoder.sbeBlockLength(),
                    CoreConfigDecoder.AssetsDecoder.sbeBlockLength()};
            case AddMarketDecoder.TEMPLATE_ID -> new int[] {AddMarketDecoder.NewAssetsDecoder.sbeBlockLength()};
            case StartCheckReportDecoder.TEMPLATE_ID -> new int[] {StartCheckReportDecoder.ChecksDecoder.sbeBlockLength()};
            default -> new int[0];
        };
    }

    @Test
    public void aBreakerFrameWithAReasonIsRefused() {
        final FrameReplica r = booted();
        final byte[] trip = new CoreFrameEncoders().breaker(8, 1, true);
        for (final int reason : new int[] {1, 2, 255, 0}) {
            trip[HEADER + CircuitBreakerEncoder.reasonEncodingOffset()] = (byte) reason;
            final int from = r.eventCount();
            send(r, CoreFrameStory.TRUSTED, trip, 1_000L * SECOND);
            final CoreEngineEvent.AdminAck ack = (CoreEngineEvent.AdminAck) since(r, from).get(0);
            assertEquals("reason " + reason, reason == 0 ? AdminResult.ACCEPTED : AdminResult.REJECTED, ack.result());
            assertEquals(reason == 0 ? 0 : CoreRejectReason.INVALID.code(), ack.reason());
            assertEquals(reason == 0 ? HaltedBy.OPERATOR : HaltedBy.NONE, r.engine.orders().market(1).haltedBy);
        }
    }

    // ---------------------------------------------------------------- it decides nothing

    /** What one run of the order traffic says, without the answers of the reference price commands themselves. */
    private record Run(List<String> events, List<byte[]> egress, List<byte[]> moneyJournal, List<byte[]> orderJournal, byte[] state,
                       long taken, long takenInACheck, FrameReplica replica) {
    }

    /** {@code mode} -1: no reference price frame at all; else the settings' mode with a price frame before every entry. */
    private Run run(final List<CoreFrameStory.Step> story, final int mode) {
        final FrameReplica r = new FrameReplica();
        final WireCapture wire = new WireCapture();
        wire.attach(r.engine, r.sink);
        final java.util.Random rnd = new java.util.Random(7);
        long taken = 0;
        long takenInACheck = 0;
        long corr = 1_000_000;
        int index = 0;
        boolean ready = false;
        for (final CoreFrameStory.Step s : story) {
            // Any entry of the log moves the core's last log time, which a refused read request reports. So the prices
            // carry the last log time as it is; the story's entries lie 64 bytes or more apart, so they also
            // fit between two positions.
            if (ready && mode >= 0) {
                final long before = r.engine.getLastLogTime();
                final Entry[] entries = new Entry[5];
                for (int m = 1; m <= 5; m++) {
                    final int what = rnd.nextInt(20);
                    // from a tenth to ten times the market's price: anything that read it would act on it
                    final long price = 100L * m * ONE / 10 + (long) (rnd.nextDouble() * 1_000L * m * ONE);
                    entries[m - 1] = what == 0 ? new Entry(m, 7, NONE, 0, 0, before, 0)
                            : new Entry(m, 7, LIVE, 3, price, before, what == 1 ? SECOND * 10 : 0);
                }
                final int from = r.eventCount();
                r.apply(new CoreFrameStory.Step(CoreFrameStory.Kind.FRAME, prices(++corr, entries), before,
                        CoreFrameStory.TRUSTED, s.logPosition() - 32));
                final int accepted = ((CoreEngineEvent.ReferencePriceAck) r.sink.events().get(from)).accepted();
                taken += accepted;
                takenInACheck += r.engine.startCheck().openChecks() == 0 ? 0 : accepted;
            }
            r.apply(s);
            if (++index == 1) { // the genesis is recorded: the journal is on for every run, the settings for two
                r.apply(new CoreFrameStory.Step(CoreFrameStory.Kind.FRAME, journalOn(), s.timestamp(), CoreFrameStory.TRUSTED,
                        s.logPosition() + 1));
                for (int m = 1; mode >= 0 && m <= 5; m++) {
                    buf.setMemory(0, buf.capacity(), (byte) 0);
                    final byte[] c = config(m, 1, m, mode);
                    new UnsafeBuffer(c).putInt(HEADER + ReferencePriceConfigSetEncoder.stepBpsEncodingOffset(), 10_000,
                            java.nio.ByteOrder.LITTLE_ENDIAN);
                    new UnsafeBuffer(c).putInt(HEADER + ReferencePriceConfigSetEncoder.stepConfirmEncodingOffset(), 1,
                            java.nio.ByteOrder.LITTLE_ENDIAN);
                    r.apply(new CoreFrameStory.Step(CoreFrameStory.Kind.FRAME, c, s.timestamp(), CoreFrameStory.TRUSTED,
                            s.logPosition() + 1));
                    assertEquals(mode, r.engine.orders().market(m).reference.mode);
                }
                ready = true;
            }
        }
        final List<String> events = r.sink.events().stream()
                .filter(e -> !(e instanceof CoreEngineEvent.ReferencePriceAck)
                        && !(e instanceof CoreEngineEvent.AdminAck a && a.refTemplateId() == 82)
                        && !(e instanceof CoreEngineEvent.ConfigApplied c
                                && c.kind() == com.openexchange.core.domain.ConfigKind.REFERENCE))
                .map(CoreEngineEvent::render).toList();
        final List<byte[]> egress = wire.egress.stream().filter(b -> !ofReferencePrice(b)).toList();
        final byte[] state = r.image();
        final int own = com.openexchange.core.application.engine.order.ReferencePrice.SNAPSHOT_BYTES;
        for (int m = 0; m <= 5; m++) { // the stored prices themselves differ, nothing else may
            final int end = marketRecords(state)
                    + (m + 1) * com.openexchange.core.application.engine.order.MarketRisk.SNAPSHOT_BYTES;
            java.util.Arrays.fill(state, end - own, end, (byte) 0);
        }
        // the checksum of the envelope covers the stored prices: compare the payload without it
        return new Run(events, egress, wire.moneyJournal, wire.orderJournal,
                java.util.Arrays.copyOfRange(state, com.openexchange.cluster.SnapshotEnvelope.payloadOffset(),
                        state.length - com.openexchange.cluster.SnapshotEnvelope.TRAILER_LENGTH), taken, takenInACheck, r);
    }

    private byte[] journalOn() {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder().wrapAndApplyHeader(buf, 0, header)
                .correlationId(1).enabled(BoolFlag.TRUE).encodedLength());
    }

    private static int marketRecords(final byte[] image) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        int p = com.openexchange.cluster.SnapshotEnvelope.payloadOffset() + 8 + 7 * 8 + 1 + 1 + 4;
        while (b.getShort(p) != BalanceSnapshotCodec.SECTION_MARKET_STATE) {
            p += 6 + b.getInt(p + 2);
        }
        return p + 6 + 4;
    }

    private static boolean ofReferencePrice(final byte[] frame) {
        final UnsafeBuffer b = new UnsafeBuffer(frame);
        final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(b, 0);
        return switch (h.templateId()) {
            case ReferencePriceAckDecoder.TEMPLATE_ID -> true;
            case AdminAckDecoder.TEMPLATE_ID -> new AdminAckDecoder().wrapAndApplyHeader(b, 0, h).refTemplateId() == 82;
            case ConfigAppliedDecoder.TEMPLATE_ID -> new ConfigAppliedDecoder().wrapAndApplyHeader(b, 0, h).kind()
                    == ConfigKind.REFERENCE;
            default -> false;
        };
    }

    /** Orders, balances, holds and every counter: section by section, so a difference has a name. */
    private static void assertSameState(final byte[] a, final byte[] b) {
        final UnsafeBuffer x = new UnsafeBuffer(a);
        final int head = 8 + 7 * 8 + 1 + 1 + 4;
        assertArrayEquals("header", java.util.Arrays.copyOf(a, head), java.util.Arrays.copyOf(b, head));
        for (int p = head; p < a.length;) {
            final int end = p + 6 + x.getInt(p + 2);
            assertArrayEquals("section " + x.getShort(p) + " at " + p, java.util.Arrays.copyOfRange(a, p, end),
                    java.util.Arrays.copyOfRange(b, p, end));
            p = end;
        }
        assertEquals(a.length, b.length);
    }

    private static void assertSame(final String what, final List<byte[]> a, final List<byte[]> b) {
        assertEquals(what + ": how many", a.size(), b.size());
        for (int i = 0; i < a.size(); i++) {
            assertArrayEquals(what + " " + i + " (template " + (a.get(i)[2] & 0xFF) + ")", a.get(i), b.get(i));
        }
    }

    @Test
    public void theSameOrdersMakeTheSameEventsBalancesAndJournalsWithAndWithoutPrices() {
        for (final long seed : new long[] {3, 11, 29}) {
            assertPricesDecideNothing(CoreFrameStory.build(seed, 3_000));
        }
    }

    /** The same with new leaders in the log: prices go on while the start checks are open. */
    @Test
    public void pricesDecideNothingAroundAStartCheckEither() {
        for (final long seed : new long[] {3, 11, 29}) {
            final Run run = assertPricesDecideNothing(CoreFrameStory.buildWithLeaderChanges(seed, 3_000));
            assertTrue("prices taken while a check was open: " + run.takenInACheck, run.takenInACheck > 500);
            final com.openexchange.core.domain.StartCheckView check = run.replica.engine.startCheck();
            assertEquals(com.openexchange.core.domain.CoreBehindCause.NONE, check.behindCause());
            assertTrue("ids moved up", run.replica.engine.startCheck().rangeCount() > 5);
            assertTrue("orders waited for it", run.events.stream().filter(e -> e.contains("START_CHECK")).count() > 20);
        }
    }

    /** @return the run with prices taken */
    private Run assertPricesDecideNothing(final List<CoreFrameStory.Step> story) {
        final Run without = run(story, -1);
        final Run off = run(story, 0);
        final Run record = run(story, 1);
        assertTrue("prices were taken: " + record.taken, record.taken > 5_000);
        assertEquals("none while off", 0L, off.taken);
        assertTrue("orders " + without.orderJournal.size(), without.orderJournal.size() > 500);
        assertTrue("money " + without.moneyJournal.size(), without.moneyJournal.size() > 100);
        for (final Run other : new Run[] {off, record}) {
            assertEquals(0L, other.replica.demuxer.applyErrorCount());
            assertEquals(without.events, other.events);
            assertSame("egress", without.egress, other.egress);
            assertSame("money journal", without.moneyJournal, other.moneyJournal);
            assertSame("order journal", without.orderJournal, other.orderJournal);
            assertEquals("start checks", without.replica.sink.startChecks(), other.replica.sink.startChecks());
            assertSameState(without.state, other.state);
        }
        return record;
    }

    // ---------------------------------------------------------------- beside a start check

    /** The body of one section of a sealed image. */
    private static byte[] section(final byte[] image, final short id) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        final int body = SnapshotSections.body(b, com.openexchange.cluster.SnapshotEnvelope.payloadOffset(), id);
        return java.util.Arrays.copyOfRange(image, body, body + b.getInt(body - 4));
    }

    /** A price and new settings are taken, move no byte of the check, the gates or the feed, and survive a restart with them. */
    private FrameReplica assertTakenBeside(final String what, final FrameReplica r, final long price, final long version,
                                           final long now) {
        final byte[] before = r.image();
        final int from = r.eventCount();
        final int told = r.sink.startChecks().size();
        send(r, price, prices(20, Entry.live(1, 100 * ONE + version, now), new Entry(2, 7, NONE, 0, 0, now, 0)), now);
        send(r, CoreFrameStory.TRUSTED, config(21, version, 3, 1), now);
        final List<CoreEngineEvent> answers = since(r, from);
        assertEquals(what, new CoreEngineEvent.ReferencePriceAck(20, 2, 0, 0, ReferencePriceRefusal.NONE), answers.get(0));
        assertEquals(what, AdminResult.ACCEPTED, ((CoreEngineEvent.AdminAck) answers.get(1)).result());
        assertEquals(what + ": the answers and the new settings, no gate and no check", 3, answers.size());
        assertEquals(what, told, r.sink.startChecks().size());
        assertEquals(what, 100 * ONE + version, r.engine.orders().market(1).reference.price);
        final byte[] after = r.image();
        for (final short id : new short[] {BalanceSnapshotCodec.SECTION_START_CHECK, BalanceSnapshotCodec.SECTION_GATES,
                BalanceSnapshotCodec.SECTION_FEED_STATE, BalanceSnapshotCodec.SECTION_FEED_HALTS}) {
            assertArrayEquals(what + ": section " + id, section(before, id), section(after, id));
        }
        final FrameReplica restored = FrameReplica.restore(after);
        assertArrayEquals(what + ": both restore together", after, restored.image());
        assertEquals(what, r.engine.startCheck().openChecks(), restored.engine.startCheck().openChecks());
        assertEquals(what, 100 * ONE + version, restored.engine.orders().market(1).reference.price);
        return restored;
    }

    @Test
    public void pricesAreTakenBesideAStartCheckAndWhenTheCoreIsBehind() {
        final FrameReplica r = booted();
        long now = 1_000L * SECOND;
        final long price = session(r, 5, SessionClass.PRICE, 31);
        send(r, CoreFrameStory.TRUSTED, journalOn(), now);
        for (int m = 1; m <= 5; m++) {
            send(r, CoreFrameStory.TRUSTED, config(m, 1, m, 1), now);
        }
        now += SECOND;
        r.apply(new CoreFrameStory.Step(CoreFrameStory.Kind.TERM, new byte[0], now, 1, position += 64));
        assertEquals(1, r.engine.startCheck().openChecks());
        final FrameReplica restored = assertTakenBeside("open", r, price, 2, now + 5);
        // the restored member and the one that ran on say the same: the money database is ahead of this core
        final long[] check = {1, r.engine.startCheck().checkTimeUs(0)};
        final byte[] ahead = new CoreFrameEncoders().startCheckReport(
                com.openexchange.core.infrastructure.generated.StartCheckPart.MONEY, r.engine.getJournalSeq() + 1, check);
        now += SECOND;
        for (final FrameReplica member : new FrameReplica[] {r, restored}) {
            send(member, CoreFrameStory.TRUSTED, ahead, now);
            assertEquals(com.openexchange.core.domain.CoreBehindCause.MONEY_AHEAD, member.engine.startCheck().behindCause());
        }
        final long same = position;
        final FrameReplica one = assertTakenBeside("behind", r, price, 3, now + 5);
        position = same;
        final FrameReplica other = assertTakenBeside("behind, after a restart", restored, price, 3, now + 5);
        assertTrue(one.engine.startCheck().behind());
        assertEquals("the same log time", one.engine.getLastLogTime(),
                other.engine.getLastLogTime());
        assertArrayEquals(section(one.image(), BalanceSnapshotCodec.SECTION_MARKET_STATE),
                section(other.image(), BalanceSnapshotCodec.SECTION_MARKET_STATE));
        assertArrayEquals(section(one.image(), BalanceSnapshotCodec.SECTION_START_CHECK),
                section(other.image(), BalanceSnapshotCodec.SECTION_START_CHECK));
    }
}
