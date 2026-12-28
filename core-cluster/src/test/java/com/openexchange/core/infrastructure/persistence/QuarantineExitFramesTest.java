// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.OrderEngine.ExitResult;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The exit from a quarantine as frames of cluster sessions: who may send it, and that a second member and a member restored
 * at every cut of the log end with the same bytes, the same events and the same reply to the forwarder's resync.
 */
public class QuarantineExitFramesTest {

    private static final long ONE = 100_000_000L;
    private static final long PX = 100 * ONE;
    private static final long ADMIN = 71;
    private static final long GATEWAY = 72;
    private static final long LEG = 501;
    private static final int KIND_CREATE = 0;
    private static final int KIND_CANCEL = 1;
    private static final int KIND_AMEND = 2;
    private static final int APPLIED = 0;
    private static final int CONFLICT = 2;

    private final CoreFrameEncoders enc = new CoreFrameEncoders();
    private final FrameReplica member = new FrameReplica();
    private final List<CoreFrameStory.Step> log = new ArrayList<>();
    private long now = CoreFrameStory.T0;
    private long position;
    private long journalSeq = 1;
    private long tradeId;
    private long request = 1;
    private int mark;

    public QuarantineExitFramesTest() {
        enc.meEpoch = CoreFrameStory.GENESIS;
        enc.genesisId = CoreFrameStory.GENESIS;
        frame(enc.coreConfig(1, 1, 5, ONE, ONE, 1_000L * ONE, 1));
        frame(enc.meEngineConfig(1, 1, CoreFrameStory.GENESIS, 1, 0));
        frame(enc.limits(5, 1, 60_000L, 900_000L, 65_536, com.openexchange.core.determinism.V3Genesis.REMEMBERED));
        frame(enc.gate(2, 0, true));
        open(ADMIN, SessionClass.ADMIN, false);
        open(GATEWAY, SessionClass.GATEWAY, true);
        frame(enc.deposit(3, 1, 0, 1_000 * ONE, 0xD0L, 1));
        frame(enc.deposit(4, 2, 1, 10 * ONE, 0xD0L, 2));
    }

    // ---------------------------------------------------------------- the log

    private void step(final CoreFrameStory.Kind kind, final byte[] bytes, final long session) {
        position += 64 + ((bytes.length + 31) & ~31);
        final CoreFrameStory.Step s = new CoreFrameStory.Step(kind, bytes, ++now, session, position);
        mark = member.eventCount();
        member.apply(s);
        log.add(s);
    }

    private void frame(final byte[] bytes) {
        frame(bytes, CoreFrameStory.TRUSTED);
    }

    private void frame(final byte[] bytes, final long session) {
        final long drops = member.dropTotal();
        step(CoreFrameStory.Kind.FRAME, bytes, session);
        assertEquals("the frame was decoded", drops, member.dropTotal());
    }

    private void open(final long session, final SessionClass cls, final boolean register, final long... users) {
        final var kit = CoreSessionClasses.toKit(cls);
        step(CoreFrameStory.Kind.OPEN_SESSION, (users.length == 0 ? ClusterPrincipal.anyUser(kit, (int) session)
                : ClusterPrincipal.forUsers(kit, (int) session, users)).encode(), session);
        if (register) {
            frame(enc.register(session, cls), session);
        }
    }

    private void exit(final long session, final long user, final long order, final long id) {
        frame(enc.cancel(0xE0 + id, user, order, 0xE1L, id), session);
    }

    /** User 1 (buy) or 2 (sell) places one order at 100; returns its id. */
    private long place(final long user, final int type, final long qty, final long stop, final long display) {
        frame(enc.create(10, user, 0, 0xC0L, request++, 1, user == 1 ? 0 : 1, type, 0, PX, qty, 0, stop, 0, display, 0), GATEWAY);
        return member.engine.getNextOrderId() - 1;
    }

    private void outcome(final long order, final int kind, final int result, final long leg) {
        final CoreOrder o = member.engine.orders().orders().get(order);
        frame(enc.outcome(journalSeq + 1, order, ((long) o.attempt << 2) | kind, o.userId, order, kind == KIND_CREATE ? 0 : o.currentLegId,
                0, 0, 0, 1, kind, 0, o.side, now, leg, 0, result, ++journalSeq));
    }

    private void terminal(final long order, final long leg, final int status) {
        final CoreOrder o = member.engine.orders().orders().get(order);
        frame(enc.terminal(journalSeq + 1, leg, o.userId, 1, status, now, order, ++journalSeq));
    }

    private void quarantine(final long order) {
        frame(enc.quarantine(0x74, order), ADMIN);
        assertTrue(order(order).has(CoreOrder.F_QUARANTINED));
    }

    // ---------------------------------------------------------------- reads

    private CoreOrder order(final long id) {
        final CoreOrder o = member.engine.orders().orders().get(id);
        assertNotNull("order " + id + " is live; last events " + member.rendered(mark), o);
        return o;
    }

    private long locked(final long user, final int asset) {
        return member.engine.account(user).locked(asset);
    }

    private long exits(final ExitResult result) {
        return member.engine.orders().quarantineExits(result);
    }

    private <T extends CoreEngineEvent> List<T> last(final Class<T> type) {
        final List<T> out = new ArrayList<>();
        for (final CoreEngineEvent e : member.sink.events().subList(mark, member.eventCount())) {
            if (type.isInstance(e)) {
                out.add(type.cast(e));
            }
        }
        return out;
    }

    /** The cancel the last frame sent, asserted to be the only trading command. */
    private void sentCancel(final long leg) {
        final List<CoreEngineEvent.MeDispatch> d = last(CoreEngineEvent.MeDispatch.class);
        d.removeIf(x -> x.kind() == DispatchKind.RELEASE_ID);
        assertEquals("" + member.rendered(mark), 1, d.size());
        assertEquals(DispatchKind.CANCEL, d.get(0).kind());
        assertEquals(leg, d.get(0).oldOrderId());
    }

    private void refusedWith(final CoreRejectReason reason) {
        final List<CoreEngineEvent.OrderReject> r = last(CoreEngineEvent.OrderReject.class);
        assertEquals("" + member.rendered(mark), 1, r.size());
        assertEquals(reason, r.get(0).reason());
        assertEquals(51, r.get(0).refTemplateId());
    }

    /**
     * Replays the log on a second member and on one restored at every cut, each entry followed by the forwarder's resync
     * request, and requires the same bytes and events everywhere.
     */
    private void sameOnEveryMemberAndAtEveryCut() {
        final List<CoreFrameStory.Step> steps = new ArrayList<>();
        for (final CoreFrameStory.Step s : log) {
            steps.add(s);
            steps.add(new CoreFrameStory.Step(CoreFrameStory.Kind.FRAME, enc.pendingDispatch(9, 0L, 64), s.timestamp(),
                    CoreFrameStory.TRUSTED, s.logPosition()));
        }
        final FrameReplica reference = new FrameReplica();
        final FrameReplica second = new FrameReplica();
        final byte[][] images = new byte[steps.size() + 1][];
        final int[] eventsAt = new int[steps.size() + 1];
        for (int i = 0; i < steps.size(); i++) {
            images[i] = reference.image();
            eventsAt[i] = reference.eventCount();
            reference.apply(steps.get(i));
            second.apply(steps.get(i));
            assertArrayEquals("two members after entry " + i, reference.image(), second.image());
        }
        images[steps.size()] = reference.image();
        assertEquals(reference.rendered(0), second.rendered(0));
        for (int cut = 0; cut < steps.size(); cut++) {
            final FrameReplica restored = FrameReplica.restore(images[cut]);
            assertArrayEquals("the restored image, cut " + cut, images[cut], restored.image());
            assertEquals("the derived gauge, cut " + cut, quarantinedIn(restored), restored.engine.orders().quarantinedLive());
            for (int i = cut; i < steps.size(); i++) {
                restored.apply(steps.get(i));
            }
            assertEquals("events after cut " + cut, reference.rendered(eventsAt[cut]), restored.rendered(0));
            assertArrayEquals("final bytes after cut " + cut, images[steps.size()], restored.image());
        }
    }

    private static long quarantinedIn(final FrameReplica r) {
        final long[] n = {0};
        r.engine.orders().orders().forEachByOrderId(o -> n[0] += o.has(CoreOrder.F_QUARANTINED) ? 1 : 0);
        return n[0];
    }

    // ---------------------------------------------------------------- the four ways, at every cut

    @Test
    public void aRestingOrderIsCancelledAndItsHoldReleased() {
        final long id = place(1, 0, 2 * ONE, 0, 0);
        outcome(id, KIND_CREATE, APPLIED, LEG);
        quarantine(id);
        exit(ADMIN, 1, id, 1);
        assertEquals("" + member.rendered(mark), 1, exits(ExitResult.SENT));
        sentCancel(LEG);
        assertEquals(200 * ONE, locked(1, 0));
        exit(ADMIN, 1, id, 1);
        assertEquals(1, exits(ExitResult.DUPLICATE));
        terminal(id, LEG, 3);
        assertNull(member.engine.orders().orders().get(id));
        assertEquals(0L, locked(1, 0));
        exit(ADMIN, 1, id, 1);                                             // the stored answer survives a restore too
        assertEquals(2, exits(ExitResult.DUPLICATE));
        sameOnEveryMemberAndAtEveryCut();
    }

    @Test
    public void aCreateInFlightIsCancelledAtItsAck() {
        final long id = place(1, 0, 2 * ONE, 0, 0);
        quarantine(id);
        exit(ADMIN, 1, id, 1);
        assertEquals(1, exits(ExitResult.WAITING));
        assertTrue(order(id).has(CoreOrder.F_EXIT_WAITING));
        outcome(id, KIND_CREATE, APPLIED, LEG);
        sentCancel(LEG);
        outcome(id, KIND_CANCEL, APPLIED, LEG);
        assertEquals(0L, locked(1, 0));
        sameOnEveryMemberAndAtEveryCut();
    }

    @Test
    public void anAmendInFlightIsCancelledOnItsNewLeg() {
        final long id = place(1, 0, 2 * ONE, 0, 0);
        outcome(id, KIND_CREATE, APPLIED, LEG);
        frame(enc.amend(20, 1, id, 0xA0L, 1, 110 * ONE, 0), GATEWAY);
        quarantine(id);
        exit(ADMIN, 1, id, 1);
        assertEquals(1, exits(ExitResult.WAITING));
        assertEquals(220 * ONE, locked(1, 0));
        outcome(id, KIND_AMEND, APPLIED, LEG + 1);
        sentCancel(LEG + 1);
        terminal(id, LEG + 1, 3);
        assertEquals(0L, locked(1, 0));
        sameOnEveryMemberAndAtEveryCut();
    }

    @Test
    public void aWindowLeftOpenByAConflictIsCancelledOnItsOldLeg() {
        final long id = place(1, 0, 2 * ONE, 0, 0);
        outcome(id, KIND_CREATE, APPLIED, LEG);
        frame(enc.amend(20, 1, id, 0xA0L, 1, 110 * ONE, 0), GATEWAY);
        outcome(id, KIND_AMEND, CONFLICT, 0);
        assertTrue("the core quarantined it itself", order(id).has(CoreOrder.F_QUARANTINED));
        exit(ADMIN, 1, id, 1);
        sentCancel(LEG);
        terminal(id, LEG, 3);
        assertEquals("inside the window the old leg's terminal is bookkeeping", 220 * ONE, locked(1, 0));
        outcome(id, KIND_CANCEL, APPLIED, LEG);
        assertEquals(0L, locked(1, 0));
        sameOnEveryMemberAndAtEveryCut();
    }

    @Test
    public void ordersThatCannotTradeEndInTheExit() {
        frame(enc.tick(1, 1, 90 * ONE, 91 * ONE, 0, 0));
        final long stop = place(1, 4, ONE, 110 * ONE, 0);
        assertEquals("armed", 7, order(stop).status);
        quarantine(stop);
        exit(ADMIN, 1, stop, 1);
        assertEquals(1, exits(ExitResult.ENDED));
        assertEquals(0L, locked(1, 0));
        final long iceberg = place(1, 6, 3 * ONE, 0, ONE);
        outcome(iceberg, KIND_CREATE, APPLIED, LEG);
        quarantine(iceberg);
        final long sell = place(2, 0, ONE, 0, 0);
        outcome(sell, KIND_CREATE, APPLIED, LEG + 1);
        frame(enc.trade(new CoreFrameEncoders.Trade(journalSeq + 1, ++tradeId, 1, LEG + 1, 2, LEG, 1, PX, ONE, false, now, sell, iceberg,
                ++journalSeq)));
        assertEquals("the slice is used up", 0L, order(iceberg).sliceRemainingQty);
        exit(ADMIN, 1, iceberg, 2);
        assertEquals(2, exits(ExitResult.ENDED));
        assertEquals(0L, locked(1, 0));
        assertEquals(900 * ONE, member.engine.account(1).available(0));
        sameOnEveryMemberAndAtEveryCut();
    }

    @Test
    public void aRestoreRefusesAWaitingExitWithoutItsTwoFlags() {
        final long id = place(1, 0, 2 * ONE, 0, 0);
        quarantine(id);
        exit(ADMIN, 1, id, 1);
        FrameReplica.restore(member.image());                              // control: the honest image restores
        for (final int missing : new int[] {CoreOrder.F_QUARANTINED, CoreOrder.F_CANCEL_PENDING}) {
            order(id).unset(missing);
            final byte[] image = member.image();
            order(id).set(missing);
            try {
                FrameReplica.restore(image);
                fail("restored without flag " + missing);
            } catch (final IllegalStateException refused) {
                assertTrue(refused.getMessage(), refused.getMessage().contains("waiting quarantine exit"));
            }
        }
    }

    // ---------------------------------------------------------------- who may send it

    @Test
    public void onlyAnAdminSessionExits() {
        final long id = place(1, 0, 2 * ONE, 0, 0);
        outcome(id, KIND_CREATE, APPLIED, LEG);
        quarantine(id);
        long session = 80;
        for (final SessionClass cls : new SessionClass[] {SessionClass.TOOL, SessionClass.TREASURY, SessionClass.FORWARDER,
                SessionClass.BRIDGE}) {
            open(++session, cls, cls == SessionClass.FORWARDER || cls == SessionClass.BRIDGE);
            final byte[] before = member.image();
            exit(session, 1, id, session);
            refusedWith(CoreRejectReason.UNAUTHORIZED_CLASS);
            assertStateButTime(before, id);
        }
        // the owner's gateway and the in-process dispatch send the user's cancel, which a quarantine refuses
        for (final long user : new long[] {GATEWAY, CoreFrameStory.TRUSTED}) {
            exit(user, 1, id, 1);
            refusedWith(CoreRejectReason.NOT_OPEN);
        }
        assertEquals("none of them was an exit", 0, exits(ExitResult.REFUSED));
        assertFalse(order(id).has(CoreOrder.F_CANCEL_PENDING));
        exit(ADMIN, 1, id, 1);
        assertEquals(1, exits(ExitResult.SENT));
    }

    private void assertStateButTime(final byte[] before, final long id) {
        assertEquals("the image has the same size", before.length, member.image().length);
        assertFalse(order(id).has(CoreOrder.F_CANCEL_PENDING));
        assertEquals(200 * ONE, locked(1, 0));
    }

    @Test
    public void aLimitedAdminKeyExitsOnlyItsOwnUsers() {
        final long id = place(1, 0, 2 * ONE, 0, 0);
        outcome(id, KIND_CREATE, APPLIED, LEG);
        quarantine(id);
        open(90, SessionClass.ADMIN, false, 2L);
        exit(90, 1, id, 1);
        refusedWith(CoreRejectReason.NOT_OWNER);                           // the key may not act for user 1
        exit(90, 2, id, 1);
        refusedWith(CoreRejectReason.NOT_OWNER);                           // and the order is not user 2's
        open(91, SessionClass.ADMIN, false, 1L);
        exit(91, 1, id, 1);
        assertEquals(1, exits(ExitResult.SENT));
    }

    @Test
    public void anAdminCannotCancelAnOrderThatIsNotQuarantined() {
        final long id = place(1, 0, 2 * ONE, 0, 0);
        outcome(id, KIND_CREATE, APPLIED, LEG);
        exit(ADMIN, 1, id, 1);
        refusedWith(CoreRejectReason.NOT_OPEN);
        assertFalse(order(id).has(CoreOrder.F_CANCEL_PENDING));
        frame(enc.cancel(30, 1, id, 0xE1L, 1), GATEWAY);                   // the id is free for the owner, whose cancel works
        sentCancel(LEG);
    }
}
