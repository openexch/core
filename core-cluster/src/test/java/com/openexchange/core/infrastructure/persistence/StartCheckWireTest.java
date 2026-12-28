// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.startcheck.StartCheck;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CoreBehindCause;
import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.StartCheckPart;
import com.openexchange.core.infrastructure.generated.StartCheckPassEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckReportEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckStateDecoder;
import com.openexchange.core.infrastructure.persistence.ServiceEgressRig.RecSession;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The start check's three messages on the wire: who may send and who hears, in bytes, through the service. */
public class StartCheckWireTest {

    private static final int PASS = StartCheckPassEncoder.TEMPLATE_ID;

    private final ServiceEgressRig rig = new ServiceEgressRig().v3();
    private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[1024]);

    private void term(final long term) {
        rig.now += 1_000;
        rig.position += 64;
        rig.service.onNewLeadershipTermEvent(term, rig.position, rig.now, 0, 1, 7, TimeUnit.MICROSECONDS, 0);
    }

    private byte[] report(final int part, final long[]... checks) {
        final StartCheckReportEncoder e = new StartCheckReportEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder())
                .correlationId(0).part(StartCheckPart.MATCH);
        buffer.putByte(e.offset() + StartCheckReportEncoder.partEncodingOffset(), (byte) part);
        final StartCheckReportEncoder.ChecksEncoder g = e.checksCount(checks.length);
        for (final long[] c : checks) {
            g.next().term(c[0]).checkTimeUs(c[1]).value(c[2]);
        }
        return frame(e.encodedLength());
    }

    private byte[] pass(final int part, final long term, final long timeUs) {
        return pass(part, term, timeUs, 0L);
    }

    private byte[] pass(final int part, final long term, final long timeUs, final long neverReadHead) {
        final StartCheckPassEncoder e = new StartCheckPassEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder())
                .correlationId(5).term(term).checkTimeUs(timeUs).part(StartCheckPart.MATCH)
                .neverReadHead(neverReadHead);
        buffer.putByte(e.offset() + StartCheckPassEncoder.partEncodingOffset(), (byte) part);
        return frame(e.encodedLength());
    }

    private byte[] frame(final int body) {
        final byte[] out = new byte[MessageHeaderEncoder.ENCODED_LENGTH + body];
        buffer.getBytes(0, out);
        return out;
    }

    /** Every 120 the session got, then forgotten. */
    private static List<String> states(final RecSession s) {
        final List<String> out = new ArrayList<>();
        for (final byte[] f : s.delivered) {
            final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(new UnsafeBuffer(f), 0);
            if (h.templateId() == StartCheckStateDecoder.TEMPLATE_ID) {
                final StartCheckStateDecoder d = new StartCheckStateDecoder().wrapAndApplyHeader(new UnsafeBuffer(f), 0, h);
                final StringBuilder sb = new StringBuilder();
                sb.append(d.openParts().match() ? "match " : "").append(d.openParts().money() ? "money " : "");
                sb.append(d.openParts().operatorPass() ? "operator " : "").append(d.olderParts().match() ? "older " : "");
                assertFalse("it is never behind", d.olderParts().operatorPass());
                assertEquals(BoolFlag.FALSE, d.checksDropped());
                assertEquals(CoreBehindCause.NONE, d.behindCause());
                assertEquals(0L, d.behindSeq() | d.behindOrderId() | d.behindSinceUs());
                for (final StartCheckStateDecoder.ChecksDecoder c : d.checks()) {
                    sb.append(c.term()).append('@').append(c.checkTimeUs()).append(' ');
                }
                assertEquals("the frame is exactly its length", f.length, MessageHeaderDecoder.ENCODED_LENGTH + d.encodedLength());
                out.add(sb.toString().strip());
            }
        }
        s.delivered.clear();
        return out;
    }

    private static String lastAnswer(final RecSession s) {
        final byte[] f = s.delivered.get(s.delivered.size() - 1);
        final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(new UnsafeBuffer(f), 0);
        if (h.templateId() == AdminAckDecoder.TEMPLATE_ID) {
            final AdminAckDecoder d = new AdminAckDecoder().wrapAndApplyHeader(new UnsafeBuffer(f), 0, h);
            return d.refTemplateId() + " " + d.result() + " " + CoreRejectReason.get(d.reason());
        }
        assertEquals(OrderRejectDecoder.TEMPLATE_ID, h.templateId());
        final OrderRejectDecoder d = new OrderRejectDecoder().wrapAndApplyHeader(new UnsafeBuffer(f), 0, h);
        return d.refTemplateId() + " refused " + d.reason();
    }

    @Test
    public void everyChangeIsToldToTheControlChannelAndEveryRegistrationToItsSession() {
        final RecSession forwarder = rig.registered(1, SessionClass.FORWARDER);
        final RecSession admin = rig.registered(2, SessionClass.ADMIN);
        assertEquals("nothing is open", List.of(""), states(forwarder));
        states(admin);
        term(5);
        final String five = "5@" + rig.now;
        assertEquals(List.of("match operator " + five), states(forwarder));
        assertEquals(List.of("match operator " + five), states(admin));
        final RecSession projector = rig.registered(3, SessionClass.PROJECTOR);
        assertEquals(List.of("match operator " + five), states(projector));
        assertEquals("a registration is answered to its own session", List.of(), states(forwarder));
        term(6);
        final String six = "6@" + rig.now;
        assertEquals(List.of("match operator " + five + " " + six), states(projector));
        states(forwarder);

        rig.send(forwarder, report(0, new long[] {6, rig.now, 0}));
        assertEquals("MATCH_BEHIND", List.of("match operator older " + five + " " + six), states(forwarder));
        rig.send(forwarder, report(0, new long[] {6, rig.now, 1}));
        assertEquals("the last part", List.of("operator " + five + " " + six), states(forwarder));
        rig.send(admin, pass(2, 6, rig.now));
        assertEquals("over", List.of(""), states(forwarder));
        assertEquals(0, rig.engine().openStartChecks());
    }

    @Test
    public void aPassIsRefusedAndHealthNamesTheEntriesWhileTheyAreUnread() {
        term(5);
        final RecSession forwarder = rig.registered(1, SessionClass.FORWARDER);
        final RecSession admin = rig.registered(2, SessionClass.ADMIN);
        final long at = rig.now;
        final boolean ready = rig.service.probe().ready();
        assertFalse(rig.service.probe().detail().contains("match-feed:"));
        rig.send(admin, pass(0, 5, at));
        assertEquals("nobody had answered: passed", StartCheck.PART_OPERATOR, rig.engine().startCheck().openParts());
        rig.send(admin, pass(2, 5, at));
        assertEquals(0, rig.engine().openStartChecks());
        term(6);
        rig.send(forwarder, report(0, new long[] {6, rig.now, 4}));
        final String detail = rig.service.probe().detail();
        assertTrue(detail, detail.contains(" match-feed: match journal entries 2 to 4 are not read yet"));
        assertTrue(detail, detail.contains("restore the core from a newer backup, or start again with a new genesis."));
        assertEquals("the member serves", ready, rig.service.probe().ready());
        rig.send(admin, pass(0, 6, rig.now));
        assertEquals("84 REJECTED START_CHECK", lastAnswer(admin));
        assertEquals(1, rig.engine().openStartChecks());

        term(7);
        assertTrue("another leader forgets nothing", rig.service.probe().detail().contains(
                " match-feed: match journal entries 2 to 4 are not read yet"));
        rig.send(admin, pass(0, 7, rig.now));
        assertEquals("84 REJECTED START_CHECK", lastAnswer(admin));
        rig.send(admin, pass(0, 7, rig.now, 3));
        assertEquals("not the last of them", "84 REJECTED START_CHECK", lastAnswer(admin));
        rig.send(admin, pass(1, 7, rig.now, 4));
        assertEquals("the money part has no head", "84 REJECTED INVALID", lastAnswer(admin));
        assertTrue(detail, detail.contains("names entry 4 as one that will never be read (start-check-pass); the trades in those"
                + " entries are then missing in the books."));
        rig.send(admin, pass(0, 7, rig.now, 4));
        assertEquals("only the operator is left", StartCheck.PART_OPERATOR, rig.engine().startCheck().openParts());
        rig.send(admin, pass(2, 7, rig.now));
        assertEquals("both checks closed", 0, rig.engine().openStartChecks());
        assertEquals(4L, rig.engine().startCheck().gaveUpHead());
        assertFalse(rig.service.probe().detail().contains("match-feed:"));
    }

    @Test
    public void aReportCountsOnlyFromTheClassOfItsPart() {
        term(5);
        final RecSession forwarder = rig.registered(1, SessionClass.FORWARDER);
        final RecSession projector = rig.registered(3, SessionClass.PROJECTOR);
        final StartCheck check = rig.engine().startCheck();
        final long[] answer = {5, rig.now, 1};
        final long drops = rig.engine().getUnauthorisedCount();
        rig.send(projector, report(0, answer));
        rig.send(forwarder, report(1, answer));
        rig.send(forwarder, report(2, answer));
        rig.send(forwarder, report(255, answer));
        for (final SessionClass other : new SessionClass[] {SessionClass.ADMIN, SessionClass.BRIDGE, SessionClass.GATEWAY,
                SessionClass.TOOL, SessionClass.TREASURY, SessionClass.PRICE}) {
            rig.send(rig.registered(10 + other.value(), other), report(0, answer));
        }
        assertEquals("nobody's answer was taken", 1, rig.engine().openStartChecks());
        for (final StartCheck.Report r : StartCheck.Report.values()) {
            assertEquals(r.name(), 0, check.reports(r));
        }
        assertEquals("each one is counted", drops + 10, rig.engine().getUnauthorisedCount());
        rig.send(forwarder, report(0, answer));
        assertEquals("the match part has passed", StartCheck.PART_OPERATOR, check.openParts());
    }

    @Test
    public void aReportWithNoEntryOrNineIsNoAnswer() {
        term(5);
        final RecSession projector = rig.registered(3, SessionClass.PROJECTOR);
        final RecSession forwarder = rig.registered(1, SessionClass.FORWARDER);
        rig.send(forwarder, report(0));
        final long[][] nine = new long[9][];
        for (int i = 0; i < 9; i++) {
            nine[i] = new long[] {5, rig.now, 1};
        }
        rig.send(projector, report(1, nine));
        final byte[] whole = report(0, new long[] {5, rig.now, 1});
        rig.send(forwarder, java.util.Arrays.copyOf(whole, whole.length - 1));
        rig.send(forwarder, java.util.Arrays.copyOf(whole, whole.length + 1));
        assertEquals(StartCheck.PART_MATCH | StartCheck.PART_OPERATOR, rig.engine().startCheck().openParts());
        rig.send(forwarder, whole);
        assertEquals(StartCheck.PART_OPERATOR, rig.engine().startCheck().openParts());
    }

    @Test
    public void onlyAnAdminPassesAPartAndIsAnswered() {
        term(5);
        final long at = rig.now;
        final RecSession admin = rig.registered(2, SessionClass.ADMIN);
        final RecSession gateway = rig.registered(4, SessionClass.GATEWAY);
        rig.send(gateway, pass(0, 5, at));
        assertTrue(lastAnswer(gateway), lastAnswer(gateway).startsWith(PASS + " refused "));
        rig.send(admin, pass(2, 5, at));
        assertEquals("his own comes last", PASS + " REJECTED START_CHECK", lastAnswer(admin));
        rig.send(admin, pass(3, 5, at));
        rig.send(admin, pass(255, 5, at));
        assertEquals("no such part", StartCheck.PART_MATCH | StartCheck.PART_OPERATOR, rig.engine().startCheck().openParts());
        rig.send(admin, pass(0, 5, at - 1));
        assertEquals(PASS + " REJECTED INVALID", lastAnswer(admin));
        admin.delivered.clear();
        rig.send(admin, pass(0, 5, at));
        assertEquals("and told", List.of("operator 5@" + at), states(admin));
        rig.send(gateway, pass(2, 5, at));
        assertEquals("not a gateway's", 1, rig.engine().openStartChecks());
        rig.send(admin, pass(2, 5, at));
        assertEquals(0, rig.engine().openStartChecks());
        assertTrue("answered: " + admin.templates(), admin.templates().contains(AdminAckDecoder.TEMPLATE_ID));
        assertEquals("and told", List.of(""), states(admin));
    }
}
