// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.publisher.SessionEgressQueue;
import io.aeron.cluster.service.Cluster;
import org.agrona.collections.LongArrayList;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The leader closes a refused session after the egress drain of the same apply, so the client has the refusal before
 * the close. The close is a request to the consensus module: every member drops the session when it applies the
 * SessionClose from the log. The request never outlives the apply that refused the session.
 */
public class RefusedSessionCloseTest {

    private static byte[] register(final long corr, final SessionClass cls, final boolean resumable, final long sourceEpoch) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[128]);
        final RegisterSessionEncoder e = new RegisterSessionEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder())
                .correlationId(corr).sessionClass(cls).readerKind((short) 0)
                .resumable(resumable ? BoolFlag.TRUE : BoolFlag.FALSE).identity(0).sourceEpoch(sourceEpoch);
        e.channels().clear().acks(true).control(true);
        final byte[] out = new byte[MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength()];
        b.getBytes(0, out);
        return out;
    }

    private static byte[] refused(final long corr) {
        return register(corr, SessionClass.BRIDGE, false, 0);
    }

    private static int pendingCloses(final ServiceEgressRig r) {
        return ((LongArrayList) ApplierParityRig.read(r.service, CoreClusteredService.class, "refusedSessions")).size();
    }

    private static SessionEgressQueue queue(final ServiceEgressRig r, final long sessionId) {
        return (SessionEgressQueue) ((Map<?, ?>) ApplierParityRig.read(r.service, CoreClusteredService.class,
                "egressBySessionId")).get(sessionId);
    }

    @Test
    public void theRefusalIsOfferedBeforeTheClose() {
        final ServiceEgressRig r = new ServiceEgressRig().v3();
        final ServiceEgressRig.RecSession s = r.open(61, SessionClass.BRIDGE);
        r.send(s, refused(7));
        assertTrue("the refused session is closed in the same apply", s.closed);
        assertEquals("frames the client has at the close", List.of(AdminAckDecoder.TEMPLATE_ID),
                s.templates().subList(0, s.deliveredAtClose));
        final UnsafeBuffer b = new UnsafeBuffer(s.delivered.get(0));
        assertEquals(AdminResult.REJECTED, new AdminAckDecoder().wrapAndApplyHeader(b, 0, new MessageHeaderDecoder()).result());
        assertEquals(0, pendingCloses(r));
    }

    /** The bind of the matching engine's epoch revokes every registration that named another one. */
    @Test
    public void aSessionRevokedByTheEngineConfigIsClosedAfterTheDrain() {
        final ServiceEgressRig r = new ServiceEgressRig();
        r.quiet(() -> V3Genesis.adopt(r.engine(), r.now));
        final ServiceEgressRig.RecSession bridge = r.open(70, SessionClass.BRIDGE);
        r.send(bridge, register(1, SessionClass.BRIDGE, true, 0));
        final ServiceEgressRig.RecSession first = r.open(71, SessionClass.FORWARDER);
        final ServiceEgressRig.RecSession second = r.open(72, SessionClass.FORWARDER);
        first.accepts = 0; // its registration answer stays queued until the bind
        r.send(first, register(2, SessionClass.FORWARDER, true, 0xBAD));
        r.send(second, register(3, SessionClass.FORWARDER, true, 0xBAD));
        assertTrue("still queued", first.delivered.isEmpty());
        first.accepts = Integer.MAX_VALUE;
        r.send(bridge, r.enc.meEngineConfig(1, 1, V3Genesis.GENESIS_ID, 1, 0));
        assertEquals("bound", V3Genesis.GENESIS_ID, r.engine().feed().boundMeEpoch());
        assertTrue("both revoked sessions are closed", first.closed && second.closed);
        assertFalse("the bridge stays", bridge.closed);
        assertTrue("the queued answer left before the close", first.deliveredAtClose > 0);
        assertEquals(0, pendingCloses(r));
    }

    @Test
    public void aBackPressuredRefusalDoesNotHoldTheClose() {
        final ServiceEgressRig r = new ServiceEgressRig().v3();
        final ServiceEgressRig.RecSession s = r.open(61, SessionClass.BRIDGE);
        s.accepts = 0;
        r.send(s, refused(7));
        assertTrue(s.closed);
        assertEquals(0, s.deliveredAtClose);
        assertEquals(0, pendingCloses(r));
    }

    /** The leader asks, the others only apply the log: the same frames give the same bytes at every step. */
    @Test
    public void everyMemberHoldsTheSameSessionsAtEveryPosition() {
        final ServiceEgressRig leader = new ServiceEgressRig().v3();
        final ServiceEgressRig follower = new ServiceEgressRig().v3();
        ApplierParityRig.inject(follower.service, "isLeader", false);
        final ServiceEgressRig.RecSession l = leader.open(61, SessionClass.BRIDGE);
        final ServiceEgressRig.RecSession f = follower.open(61, SessionClass.BRIDGE);
        leader.send(l, refused(7));
        follower.send(f, refused(7));
        assertTrue(l.closed);
        assertFalse("a follower or a replay asks for nothing", f.closed);
        assertNotNull("the row stays until the SessionClose is applied", leader.engine().sessions().get(61));
        assertArrayEquals("after the refusal", ServiceProbe.image(follower.service), ServiceProbe.image(leader.service));
        leader.containerClose(l);
        follower.containerClose(f);
        assertEquals(null, leader.engine().sessions().get(61));
        assertArrayEquals("after the SessionClose", ServiceProbe.image(follower.service), ServiceProbe.image(leader.service));
    }

    @Test
    public void aRefusalAppliedAsFollowerIsNotClosedByALaterLeadership() {
        final ServiceEgressRig r = new ServiceEgressRig().v3();
        final ServiceEgressRig.RecSession s = r.open(61, SessionClass.BRIDGE);
        ApplierParityRig.inject(r.service, "isLeader", false);
        r.send(s, refused(7));
        assertEquals(0, pendingCloses(r));
        r.service.onRoleChange(Cluster.Role.LEADER);
        final ServiceEgressRig.RecSession other = r.registered(62, SessionClass.GATEWAY);
        assertFalse(s.closed);
        assertFalse(other.closed);
        r.send(s, refused(8)); // asked again, this leader answers and closes
        assertTrue(s.closed);
        assertEquals(1, s.deliveredAtClose);
    }

    @Test
    public void anApplyThatThrowsLeavesNoClose() {
        final ServiceEgressRig r = new ServiceEgressRig().v3();
        final int[] halts = {0};
        r.service.failFast = () -> halts[0]++;
        final ServiceEgressRig.RecSession s = r.open(61, SessionClass.BRIDGE);
        s.throwOnOffer = new IllegalStateException("offer failed");
        assertThrows(IllegalStateException.class, () -> r.send(s, refused(7)));
        assertEquals("the member stops", 1, halts[0]);
        assertFalse("no close was asked for", s.closed);
        assertEquals("none is left over", 0, pendingCloses(r));
    }

    /** The queue of a session that is already closing takes nothing more: a second refusal asks for no second close. */
    @Test
    public void aSessionAlreadyClosingIsNotClosedTwice() {
        final ServiceEgressRig r = new ServiceEgressRig().v3();
        final ServiceEgressRig.RecSession s = r.open(61, SessionClass.BRIDGE);
        r.send(s, refused(7));
        r.send(s, refused(8));
        assertEquals(1, s.closes);
        assertNotNull("the queue lives until the SessionClose", queue(r, 61));
    }

    /** A request that is not taken leaves the session open; it is counted and not repeated. */
    @Test
    public void aCloseThatIsNotTakenIsCounted() {
        final ServiceEgressRig r = new ServiceEgressRig().v3();
        r.send(r.open(60, SessionClass.BRIDGE), refused(6));
        assertEquals("a close that is taken", 0L, r.series("core_refused_session_close_failures_total"));
        final ServiceEgressRig.RecSession s = r.open(61, SessionClass.BRIDGE);
        s.refuseClose = true;
        r.send(s, refused(7));
        assertFalse(s.closed);
        assertEquals("asked once", 1, s.closes);
        assertEquals(1L, r.series("core_refused_session_close_failures_total"));
        final ServiceEgressRig.RecSession t = r.open(62, SessionClass.BRIDGE);
        t.throwOnClose = new IllegalStateException("close failed");
        r.send(t, refused(8));
        assertEquals("a request that throws", 2L, r.series("core_refused_session_close_failures_total"));
        assertEquals("nothing is kept for a retry", 0, pendingCloses(r));
        assertEquals(1, s.closes);
    }
}
