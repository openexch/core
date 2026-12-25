// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static com.openexchange.core.application.engine.config.TestBuilds.row;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A switch or a wire ceiling is judged by the build that leads the term, which the log names: every member that can take
 * the step takes it, or every member refuses it, or the one that cannot know stops before anything changes.
 */
public class TermRuleTest {

    private static final int CEILING_IN_CATALOG = 3 * 8;
    private static final long NOW = 1_700_000_000_000_000L;

    /** One member of a build. */
    private static final class Member {
        final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        int stops;

        Member(final BehaviourTable build) {
            engine.setEventSink(sink);
            engine.setConfigFailFast(() -> stops++);
            TestBuilds.install(engine, build);
        }

        CoreConfigStateMachine sm() {
            return engine.coreConfig();
        }

        AdminResult apply(final CoreConfigCommand c) {
            final int from = sink.events().size();
            engine.applyCoreConfig(c, NOW);
            for (final CoreEngineEvent e : sink.events().subList(from, sink.events().size())) {
                if (e instanceof CoreEngineEvent.AdminAck a) {
                    return a.result();
                }
            }
            return null;
        }

        byte[] image() {
            final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
            final int length = BalanceSnapshotCodec.serialize(engine, b, 0);
            return Arrays.copyOf(b.byteArray(), length);
        }
    }

    private static CoreConfigCommand config(final long version, final long behaviour, final long ceiling) {
        final CoreConfigCommand c = V3Genesis.config(version, behaviour);
        c.maxWireVersion = ceiling;
        return c;
    }

    private static Member recorded(final BehaviourTable build) {
        final Member m = new Member(build);
        TestBuilds.term(m.sm(), 0);
        assertEquals(AdminResult.ADOPTED, m.apply(config(1, 5, 14)));
        return m;
    }

    private static final List<CoreConfigCommand> STEPS = List.of(config(2, 6, 14), config(2, 5, 15), config(2, 6, 15));

    @Test
    public void underTheOldLeaderBothBuildsRefuseTheStepAndNobodyStops() {
        for (final CoreConfigCommand step : STEPS) {
            final Member old = recorded(BehaviourTable.CURRENT);
            final Member next = recorded(TestBuilds.NEXT_WIRE);
            assertEquals(AdminResult.REJECTED, old.apply(step));
            assertEquals(AdminResult.REJECTED, next.apply(step));
            assertEquals("no member stops on a wrong command", 0, old.stops + next.stops);
            assertArrayEquals("one state", old.image(), next.image());
            assertEquals(1L, next.sm().recorded().configVersion);
        }
    }

    @Test
    public void underTheNewLeaderTheNewBuildTakesItAndTheOldOneStopsBeforeAnythingChanges() {
        for (final CoreConfigCommand step : STEPS) {
            final Member old = recorded(BehaviourTable.CURRENT);
            // 6 stays at wire 14 in one next release; in the other it needs the ceiling raised with it or before
            final Member next = recorded(step.maxWireVersion == 14 ? TestBuilds.NEXT : TestBuilds.NEXT_WIRE);
            TestBuilds.term(old.sm(), 1);
            TestBuilds.term(next.sm(), 1);
            final byte[] before = old.image();
            final int events = old.sink.events().size();
            assertNull("no answer", old.apply(step));
            assertEquals(1, old.stops);
            assertEquals("nothing written", events, old.sink.events().size());
            assertArrayEquals("nothing changed, the log time included", before, old.image());
            assertEquals(0L, old.sm().rejectCount());
            assertEquals(AdminResult.ACCEPTED, next.apply(step));
            assertEquals(0, next.stops);
            assertEquals(step.behaviorVersion, next.sm().behaviorVersion());
            assertEquals(step.maxWireVersion, next.sm().recordedMaxWireVersion());
        }
    }

    @Test
    public void stepsDownJumpsAndOlderConfigsAreRefusedByEveryBuildUnderEveryLeader() {
        for (final BehaviourTable build : List.of(BehaviourTable.CURRENT, TestBuilds.NEXT_WIRE)) {
            for (final int level : new int[] {0, 1}) {
                final Member m = recorded(build);
                TestBuilds.term(m.sm(), level);
                for (final CoreConfigCommand bad : List.of(config(2, 4, 14), config(2, 7, 14), config(2, 5, 13), config(2, 5, 16))) {
                    assertEquals(AdminResult.REJECTED, m.apply(bad));
                }
                assertEquals(AdminResult.STALE, m.apply(config(1, 6, 14)));
                assertEquals(0, m.stops);
            }
        }
    }

    @Test
    public void aKnownStepNeedsTheLevelThatBroughtItNotTheNewest() {
        // a build two releases on: 6 came with level 1, 7 with level 2
        final BehaviourTable later = new BehaviourTable(2, row(5, 0, 14), row(6, 1, 14), row(7, 2, 15));
        final Member m = recorded(later);
        TestBuilds.term(m.sm(), 1);
        assertEquals("6 needs level 1", AdminResult.ACCEPTED, m.apply(config(2, 6, 14)));
        assertEquals("7 needs level 2", AdminResult.REJECTED, m.apply(config(3, 7, 15)));
        assertEquals("wire 15 needs level 2", AdminResult.REJECTED, m.apply(config(3, 6, 15)));
        TestBuilds.term(m.sm(), 2);
        assertEquals(AdminResult.ACCEPTED, m.apply(config(3, 7, 15)));
    }

    private static void assertRefusedUnchanged(final Member m, final CoreConfigCommand c) {
        assertEquals("sets the log time", AdminResult.REJECTED, m.apply(config(0, 5, 14)));
        final byte[] before = m.image();
        final long behaviour = m.sm().behaviorVersion();
        final long ceiling = m.sm().recordedMaxWireVersion();
        assertEquals("behaviour 6 writes money wire 15, above its maxWireVersion 14", m.sm().termReason(c));
        assertEquals(AdminResult.REJECTED, m.apply(c));
        assertEquals(behaviour, m.sm().behaviorVersion());
        assertEquals(ceiling, m.sm().recordedMaxWireVersion());
        assertEquals(0, m.stops);
        assertArrayEquals("nothing changed", before, m.image());
    }

    /** The build that knows behaviour 6 knows that it writes wire 15, and would refuse frames of that version itself. */
    @Test
    public void aBehaviourIsRecordedOnlyUnderACeilingThatCoversWhatItWrites() {
        final Member together = recorded(TestBuilds.NEXT_WIRE);
        TestBuilds.term(together.sm(), 1);
        assertRefusedUnchanged(together, config(2, 6, 14));
        assertEquals("with the raise in the same command", AdminResult.ACCEPTED, together.apply(config(2, 6, 15)));
        assertEquals(6L, together.sm().behaviorVersion());

        final Member after = recorded(TestBuilds.NEXT_WIRE);
        TestBuilds.term(after.sm(), 1);
        assertEquals("the raise alone", AdminResult.ACCEPTED, after.apply(config(2, 5, 15)));
        assertEquals("then the switch", AdminResult.ACCEPTED, after.apply(config(3, 6, 15)));
        assertEquals(6L, after.sm().behaviorVersion());

        final Member fresh = new Member(TestBuilds.NEXT_WIRE);
        TestBuilds.term(fresh.sm(), 1);
        assertRefusedUnchanged(fresh, config(1, 6, 14));
        assertFalse("no genesis", fresh.engine.configured());
        assertEquals(AdminResult.ADOPTED, fresh.apply(config(1, 6, 15)));
        assertEquals("a behaviour of wire 14 needs no raise", AdminResult.ADOPTED, recordedAnswer());
    }

    @Test
    public void beforeAConfigFramesAndJournalsHaveTheVersionsOfTheOldestRow() {
        final BehaviourTable table = new BehaviourTable(1, new BehaviourTable.Row(5, 0, 14, 2, 2),
                new BehaviourTable.Row(6, 1, 15, 3, 3));
        final Member m = new Member(table);
        assertEquals(table.oldest(), m.sm().versions());
        assertEquals("what it decodes stays the newest", 15, m.sm().supportedMaxWireVersion());
    }

    private static AdminResult recordedAnswer() {
        final Member m = new Member(TestBuilds.NEXT_WIRE);
        TestBuilds.term(m.sm(), 1);
        return m.apply(config(1, 5, 14));
    }

    @Test
    public void anImageWhoseBehaviourWritesAboveItsCeilingStopsTheNode() {
        final Member m = recorded(TestBuilds.NEXT_WIRE);
        TestBuilds.term(m.sm(), 1);
        assertEquals(AdminResult.ACCEPTED, m.apply(config(2, 6, 15)));
        final byte[] image = m.image();
        final Member good = new Member(TestBuilds.NEXT_WIRE);
        BalanceSnapshotCodec.deserialize(new org.agrona.concurrent.UnsafeBuffer(image), 0, image.length, good.engine);
        assertEquals(0, good.stops);
        // the catalog section starts with configVersion, behaviour, genesis id and the ceiling
        final org.agrona.concurrent.UnsafeBuffer b = new org.agrona.concurrent.UnsafeBuffer(image);
        final int at = com.openexchange.core.infrastructure.persistence.SnapshotSections.body(b, 0,
                BalanceSnapshotCodec.SECTION_CATALOG) + CEILING_IN_CATALOG;
        assertEquals("fixture", 15L, b.getLong(at));
        b.putLong(at, 14L);
        final Member bad = new Member(TestBuilds.NEXT_WIRE);
        BalanceSnapshotCodec.deserialize(b, 0, image.length, bad.engine);
        assertEquals(1, bad.stops);
        assertEquals("recorded behaviour 6 writes money wire 15, above its maxWireVersion 14", bad.sm().crossCheck());
    }

    @Test
    public void aGenesisIsJudgedTheSameWayAndAUsedLedgerRefusesItFirst() {
        final Member old = new Member(BehaviourTable.CURRENT);
        assertEquals("before any term event the level counts as 0", AdminResult.REJECTED, old.apply(config(1, 6, 14)));
        TestBuilds.term(old.sm(), 1);
        assertNull(old.apply(config(1, 6, 14)));
        assertEquals(1, old.stops);
        old.engine.getOrCreateAccount(9).deposit(0, 1L);
        assertEquals("every build refuses a genesis on a used ledger", AdminResult.REJECTED, old.apply(config(1, 6, 14)));
        assertEquals(1, old.stops);
    }

    @Test
    public void theTermIsKeptInTheImageAndARepeatedEventChangesNothing() {
        final Member next = recorded(TestBuilds.NEXT);
        assertTrue(next.engine.onLeadershipTerm(1, 4_096, 1, TestBuilds.appVersion(1)));
        final byte[] image = next.image();

        final Member restored = new Member(TestBuilds.NEXT);
        BalanceSnapshotCodec.deserialize(new org.agrona.concurrent.UnsafeBuffer(image), 0, image.length, restored.engine);
        assertEquals(4_096L, restored.sm().termLogPosition());
        assertEquals(TestBuilds.appVersion(1), restored.sm().termAppVersion());
        for (final Member m : List.of(next, restored)) {
            assertFalse("the same event again", m.engine.onLeadershipTerm(1, 4_096, 1, TestBuilds.appVersion(0)));
            assertFalse("an earlier one", m.engine.onLeadershipTerm(0, 64, 1, TestBuilds.appVersion(0)));
            assertArrayEquals(image, m.image());
        }
        // restored in mid-term, it judges as the member that saw the event
        assertEquals(AdminResult.ACCEPTED, restored.apply(config(2, 6, 14)));
        assertEquals(AdminResult.ACCEPTED, next.apply(config(2, 6, 14)));
        assertArrayEquals(next.image(), restored.image());
    }

    @Test
    public void aTermSectionNoLogProducesIsRefused() {
        final CoreConfigStateMachine sm = new CoreConfigStateMachine();
        assertThrows(IllegalStateException.class, () -> sm.restoreLeadershipTerm(-2, 0));
        assertThrows(IllegalStateException.class, () -> sm.restoreLeadershipTerm(CoreConfigStateMachine.NO_TERM_EVENT, 1));
        assertEquals(Decision.INVALID, sm.decide(config(1, 6, 14)));
    }
}
