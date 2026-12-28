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
 * The start check report (83) and its pass (84): who may send them and their shape. No check is open here, so a permitted
 * one changes nothing. The price frames have {@link ReferencePriceFramesTest}.
 */
public class StartCheckTemplatesDemuxerTest {

    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    private static final long TS = 1_000L;

    private final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
    private final RecordingCoreSink sink = new RecordingCoreSink();
    private final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
    private final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);
    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private long nextSession = 10;

    public StartCheckTemplatesDemuxerTest() {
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
    public void onlyTheNamedClassMaySendEachTemplate() {
        for (final SessionClass c : SessionClass.values()) {
            if (c == SessionClass.NULL_VAL || c == SessionClass.UNSET || c == SessionClass.REPLICA) {
                continue; // a REPLICA key has no ingress at all
            }
            final long s = session(c);
            for (final int template : new int[] {83, 84}) {
                for (final StartCheckPart part : new StartCheckPart[] {StartCheckPart.MATCH, StartCheckPart.MONEY}) {
                    final boolean allowed = switch (template) {
                        case 83 -> c == SessionClass.FORWARDER && part == StartCheckPart.MATCH
                                || c == SessionClass.PROJECTOR && part == StartCheckPart.MONEY;
                        default -> c == SessionClass.ADMIN;
                    };
                    final String what = c + " sends " + template + " " + part;
                    final long unhandled = demuxer.unhandledTemplateCount();
                    final byte[] before = image();
                    final List<CoreEngineEvent> events = dispatch(s, frame(template, part));
                    assertEquals(what, unhandled, demuxer.unhandledTemplateCount());
                    assertArrayEquals(what + ": nothing applied", before, image());
                    if (allowed && c != SessionClass.ADMIN) {
                        assertEquals(what + ": counted, a machine session gets no answer", List.of(), events);
                        continue;
                    }
                    assertEquals(what, 1, events.size());
                    if (allowed) { // no check is open, so there is nothing to pass
                        assertEquals(what, new CoreEngineEvent.AdminAck(5L, 84, com.openexchange.core.domain.AdminResult.REJECTED,
                                CoreRejectReason.INVALID.code(), 0L), events.get(0));
                        continue;
                    }
                    final CoreEngineEvent.OrderReject r = (CoreEngineEvent.OrderReject) events.get(0);
                    assertEquals(what, CoreRejectReason.UNAUTHORIZED_CLASS, r.reason());
                    assertEquals(what, template, r.refTemplateId());
                    assertEquals(what, 5L, r.correlationId());
                }
            }
        }
        assertEquals("the member runs on", 0L, demuxer.applyErrorCount());
    }

    /** RequestHaltState (85): an ADMIN session is answered with the state and nothing changes; every other class is refused. */
    @Test
    public void onlyAnAdminReadsTheHaltState() {
        for (final SessionClass c : SessionClass.values()) {
            if (c == SessionClass.NULL_VAL || c == SessionClass.UNSET || c == SessionClass.REPLICA) {
                continue;
            }
            final long s = session(c);
            final byte[] before = image();
            final List<CoreEngineEvent> events = dispatch(s, HEADER + new com.openexchange.core.infrastructure.generated
                    .RequestHaltStateEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(5).encodedLength());
            assertArrayEquals(c + ": nothing applied", before, image());
            assertEquals(c.toString(), 1, events.size());
            if (c == SessionClass.ADMIN) {
                final CoreEngineEvent.HaltStateReply r = (CoreEngineEvent.HaltStateReply) events.get(0);
                assertEquals(5L, r.correlationId());
                assertEquals(engine.feed().lastAppliedJournalSeq(), r.state().feedCursor());
                assertEquals("no answer from the match engine", -1L, r.state().matchHead());
                assertEquals(List.of(), r.state().checks());
            } else {
                final CoreEngineEvent.OrderReject r = (CoreEngineEvent.OrderReject) events.get(0);
                assertEquals(c.toString(), CoreRejectReason.UNAUTHORIZED_CLASS, r.reason());
                assertEquals(c.toString(), 85, r.refTemplateId());
            }
        }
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
        final long projector = session(SessionClass.PROJECTOR);
        final long shape = demuxer.frameShapeRejectCount();
        dispatch(projector, report(StartCheckPart.MONEY, 8));
        assertEquals("at the cap", shape, demuxer.frameShapeRejectCount());
        assertEquals("served", 0L, demuxer.unhandledTemplateCount());
        dispatch(projector, report(StartCheckPart.MONEY, 9));
        dispatch(projector, report(StartCheckPart.MONEY, 2) - 1);
        dispatch(projector, report(StartCheckPart.MONEY, 2) + 1);
        assertEquals("over the cap, short and long", shape + 3, demuxer.frameShapeRejectCount());
        assertEquals("served", 0L, demuxer.unhandledTemplateCount());
        assertEquals(0L, demuxer.applyErrorCount());
    }
}
