// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.FeedHaltReason;
import org.junit.Test;

import static com.openexchange.core.application.engine.feed.V3Rig.EPOCH;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The matching engine switches its behaviour on the feed: one step up, to one this build knows, with every rule of a BUMP. */
public class MeConfigSwitchTest {

    private static V3Rig knowing(final int newest) {
        final V3Rig r = V3Rig.open();
        r.engine.useNewestMeBehaviour(newest);
        return r;
    }

    private static boolean send(final V3Rig r, final long version, final long behaviour, final long capacity, final int wire,
                                final ConfigDecision decision) {
        return r.configAt(++r.jseq, EPOCH, ++r.egress, version, behaviour, capacity, wire, decision);
    }

    @Test
    public void oneStepUpToAKnownBehaviourIsTakenAndCommitted() {
        final V3Rig r = knowing(3);
        assertTrue(send(r, 2, 3, 4096, 12, ConfigDecision.SWITCH));
        assertEquals(3L, r.feed().meBehaviorVersion());
        assertEquals(2L, r.feed().meConfigVersion());
        assertEquals(r.jseq, r.cursor());
        r.assertNotLatched("the switch");
        assertTrue("a BUMP keeps the new one", send(r, 3, 3, 4096, 13, ConfigDecision.BUMP));
    }

    @Test
    public void everythingElseIsRefusedAsSourceSchema() {
        final Object[][] rows = {
                {"unknown to this build", 2, 2L, 3L, 4096L, 12, ConfigDecision.SWITCH},
                {"two steps", 9, 2L, 4L, 4096L, 12, ConfigDecision.SWITCH},
                {"no step", 9, 2L, 2L, 4096L, 12, ConfigDecision.SWITCH},
                {"a step down", 9, 2L, 1L, 4096L, 12, ConfigDecision.SWITCH},
                {"a BUMP that moves the behaviour", 9, 2L, 3L, 4096L, 12, ConfigDecision.BUMP},
                {"configVersion not raised", 9, 1L, 3L, 4096L, 12, ConfigDecision.SWITCH},
                {"another capacity", 9, 2L, 3L, 8192L, 12, ConfigDecision.SWITCH},
                {"a lower ceiling", 9, 2L, 3L, 4096L, 11, ConfigDecision.SWITCH},
        };
        for (final Object[] row : rows) {
            final V3Rig r = knowing((Integer) row[1]);
            final long cursor = r.cursor();
            final String what = (String) row[0];
            assertFalse(what, send(r, (Long) row[2], (Long) row[3], (Long) row[4], (Integer) row[5], (ConfigDecision) row[6]));
            assertEquals(what, cursor, r.cursor());
            assertEquals(what, 2L, r.feed().meBehaviorVersion());
            r.assertLatch(what, FeedHaltReason.SOURCE_SCHEMA, r.jseq, r.jseq, r.jseq, 0);
        }
    }

    @Test
    public void anotherEpochIsNotASwitch() {
        final V3Rig r = knowing(3);
        assertFalse(r.configAt(r.jseq + 1, EPOCH + 1, r.egress + 1, 2, 3, 4096, 12, ConfigDecision.SWITCH));
        assertEquals(2L, r.feed().meBehaviorVersion());
    }

    /** The record comes before the first outcome of the new behaviour; an outcome of any other one closes the exchange. */
    @Test
    public void anOutcomeCarriesTheBehaviourRecordedAtItsPoint() {
        for (final long carried : new long[] {2, 3}) {
            for (final boolean switched : new boolean[] {false, true}) {
                final V3Rig r = knowing(3);
                r.deposit(1, V3Rig.USD, 1_000 * ONE);
                final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
                if (switched) {
                    assertTrue(send(r, 2, 3, 4096, 12, ConfigDecision.SWITCH));
                }
                final var v = r.outcomeView(h, 0, V3Rig.KIND_CREATE, 0, 101, 0);
                v.behaviorVersion = carried;
                final String what = "carried " + carried + ", switched " + switched;
                assertTrue(what + ": the outcome happened at the ME, so it is applied", r.apply(v));
                assertEquals(what, 101L, r.engine.orders().orders().get(h).currentLegId);
                assertEquals(what, carried != (switched ? 3 : 2), r.globalHas(com.openexchange.core.domain.GateReason.ME_BEHAVIOR));
            }
        }
    }
}
