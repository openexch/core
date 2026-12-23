// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceConfigSetEncoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceState;
import com.openexchange.core.infrastructure.generated.ReferencePricesEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.StartCheckPart;
import com.openexchange.core.infrastructure.generated.StartCheckPassEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckReportEncoder;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The four templates this build defines and does not serve (reference prices, their config, the start check report and
 * its pass): who may send them, their shape, and that a permitted one is refused by name while the member runs on.
 */
public class UnservedTemplatesDemuxerTest {

    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    private static final long TS = 1_000L;

    private final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
    private final RecordingCoreSink sink = new RecordingCoreSink();
    private final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
    private final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);
    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private long nextSession = 10;

    public UnservedTemplatesDemuxerTest() {
        engine.setEventSink(sink);
        V3Genesis.boot(engine, TS);
    }

    private long session(final SessionClass c) {
        final long id = nextSession++;
        engine.sessions().open(id, ClusterPrincipal.anyUser(CoreSessionClasses.toKit(c), 1).encode());
        final RegisterSessionEncoder e = new RegisterSessionEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(1)
                .sessionClass(c).readerKind((short) 0).resumable(BoolFlag.TRUE).identity(0).sourceEpoch(0);
        e.channels().clear();
        demuxer.dispatch(id, buf, 0, HEADER + e.encodedLength(), TS);
        assertTrue("precondition: " + c + " registered", engine.sessions().get(id).isRegistered());
        return id;
    }

    private int prices(final int entries) {
        final ReferencePricesEncoder e = new ReferencePricesEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(5)
                .senderSeq(1);
        final var g = e.pricesCount(entries);
        for (int i = 0; i < entries; i++) {
            g.next().marketId(i + 1).sourceId(1).state(ReferencePriceState.LIVE).sources((short) 3).price(100).priceTimeUs(7)
                    .ageUs(1);
        }
        return HEADER + e.encodedLength();
    }

    private int report(final StartCheckPart part, final int entries) {
        final StartCheckReportEncoder e = new StartCheckReportEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(5)
                .part(part);
        final var g = e.checksCount(entries);
        for (int i = 0; i < entries; i++) {
            g.next().term(i).checkTimeUs(7).value(1);
        }
        return HEADER + e.encodedLength();
    }

    private int frame(final int template, final StartCheckPart part) {
        return switch (template) {
            case 81 -> prices(2);
            case 82 -> HEADER + new ReferencePriceConfigSetEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(5)
                    .encodedLength();
            case 83 -> report(part, 1);
            default -> HEADER + new StartCheckPassEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(5).part(part)
                    .encodedLength();
        };
    }

    private List<CoreEngineEvent> dispatch(final long session, final int length) {
        final int from = sink.events().size();
        demuxer.dispatch(session, buf, 0, length, TS);
        return List.copyOf(sink.events().subList(from, sink.events().size()));
    }

    private byte[] image() {
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final byte[] out = new byte[BalanceSnapshotCodec.serialize(engine, b, 0)];
        b.getBytes(0, out);
        return out;
    }

    @Test
    public void onlyTheNamedClassMaySendEachTemplateAndAnUnservedOneIsRefusedByName() {
        for (final SessionClass c : SessionClass.values()) {
            if (c == SessionClass.NULL_VAL || c == SessionClass.UNSET || c == SessionClass.REPLICA) {
                continue; // a REPLICA key has no ingress at all
            }
            final long s = session(c);
            for (final int template : new int[] {81, 82, 83, 84}) {
                for (final StartCheckPart part : new StartCheckPart[] {StartCheckPart.MATCH, StartCheckPart.MONEY}) {
                    final boolean allowed = switch (template) {
                        case 81 -> c == SessionClass.PRICE;
                        case 83 -> c == SessionClass.FORWARDER && part == StartCheckPart.MATCH
                                || c == SessionClass.PROJECTOR && part == StartCheckPart.MONEY;
                        default -> c == SessionClass.ADMIN;
                    };
                    final String what = c + " sends " + template + " " + part;
                    final long unhandled = demuxer.unhandledTemplateCount();
                    final byte[] before = image();
                    final List<CoreEngineEvent> events = dispatch(s, frame(template, part));
                    final boolean served = template >= 83;
                    assertEquals(what, allowed && !served ? unhandled + 1 : unhandled, demuxer.unhandledTemplateCount());
                    assertArrayEquals(what + ": nothing applied", before, image());
                    if (allowed && c != SessionClass.ADMIN) {
                        assertEquals(what + ": counted, a machine session gets no answer", List.of(), events);
                        continue;
                    }
                    assertEquals(what, 1, events.size());
                    if (allowed && served) { // no check is open, so there is nothing to pass
                        assertEquals(what, new CoreEngineEvent.AdminAck(5L, 84, com.openexchange.core.domain.AdminResult.REJECTED,
                                CoreRejectReason.INVALID.code(), 0L), events.get(0));
                        continue;
                    }
                    final CoreEngineEvent.OrderReject r = (CoreEngineEvent.OrderReject) events.get(0);
                    assertEquals(what, allowed ? CoreRejectReason.INVALID : CoreRejectReason.UNAUTHORIZED_CLASS, r.reason());
                    assertEquals(what, template, r.refTemplateId());
                    assertEquals(what, 5L, r.correlationId());
                }
            }
        }
        assertEquals("the member runs on", 0L, demuxer.applyErrorCount());
    }

    @Test
    public void theNewClassesMaySendNothingElse() {
        for (final SessionClass c : new SessionClass[] {SessionClass.PRICE, SessionClass.PROJECTOR}) {
            final long s = session(c);
            final DepositEncoder d = new DepositEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(7).userId(1).assetId(0)
                    .amount(5).requestIdHigh(1).requestIdLow(1);
            assertEquals(CoreRejectReason.UNAUTHORIZED_CLASS,
                    ((CoreEngineEvent.OrderReject) dispatch(s, HEADER + d.encodedLength()).get(0)).reason());
            final QueryFeedPositionEncoder q = new QueryFeedPositionEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(7);
            assertEquals(CoreRejectReason.UNAUTHORIZED_CLASS,
                    ((CoreEngineEvent.OrderReject) dispatch(s, HEADER + q.encodedLength()).get(0)).reason());
            assertEquals(0, engine.accountCount());
        }
    }

    @Test
    public void groupCapsAndLengthsAreChecked() {
        final long price = session(SessionClass.PRICE);
        final long projector = session(SessionClass.PROJECTOR);
        final long shape = demuxer.frameShapeRejectCount();
        dispatch(price, prices(64));
        dispatch(projector, report(StartCheckPart.MONEY, 8));
        assertEquals("at the caps", shape, demuxer.frameShapeRejectCount());
        assertEquals("83 is served", 1L, demuxer.unhandledTemplateCount());
        dispatch(price, prices(65));
        dispatch(projector, report(StartCheckPart.MONEY, 9));
        dispatch(price, prices(2) - 1);
        dispatch(price, prices(2) + 1);
        assertEquals("over the caps, short and long", shape + 4, demuxer.frameShapeRejectCount());
        assertEquals(1L, demuxer.unhandledTemplateCount());
        assertEquals(0L, demuxer.applyErrorCount());
    }
}
