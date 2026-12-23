// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision;
import com.openexchange.core.determinism.CoreScenarioRunner;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * The wire ceiling rows of the CoreConfig decision table: the ceiling is valid in [14, 65534], recorded as sent at
 * ADOPT, part of the DUPLICATE equality, never lowered, and installed by ACCEPT and SWITCH. Who may take a raise
 * is {@link TermRuleTest}.
 */
public final class CoreConfigCeilingTableTest {

    private CoreEngine engine;
    private CoreConfigStateMachine sm;
    private final List<String> stops = new ArrayList<>();
    private long corr = 9_000L;

    @Before
    public void setUp() {
        engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        engine.setEventSink(new RecordingCoreSink());
        sm = engine.coreConfig();
        engine.setConfigFailFast(() -> stops.add("stop"));
    }

    private CoreConfigCommand config(final long version, final long behavior, final long ceiling) {
        // the test's behaviour 1 is 5, its 2 the next one (6, in a build that runs it)
        final CoreConfigCommand c = CoreScenarioRunner.coreConfigFor(version, behavior + 4, 500_000L, 500_000L, 1_000_000_000_000_000L, 1L,
                corr++);
        c.maxWireVersion = ceiling;
        return c;
    }

    private Decision decideAndApply(final CoreConfigCommand c) {
        final Decision d = sm.decide(c);
        engine.applyCoreConfig(c, 1L);
        return d;
    }

    // ------------------------------------------------------------------ row 1: the range

    @Test
    public void row1_aCeilingOutsideTheRangeIsInvalid() {
        for (final long bad : new long[] {0L, 12L, 13L, 65_535L, -1L, 1L << 20}) {
            final CoreConfigCommand c = config(1, 1, bad);
            assertEquals("maxWireVersion=" + bad + " must be in [14, 65534]", CoreConfigStateMachine.invalidReason(c));
            assertEquals("ceiling " + bad, Decision.INVALID, decideAndApply(c));
            assertNull("nothing recorded", sm.recorded());
        }
        assertEquals(0L, sm.recordedMaxWireVersion());
    }

    @Test
    public void row1_theEdgesOfTheRangeAreValid() {
        assertNull(CoreConfigStateMachine.invalidReason(config(1, 1, 14)));
        assertNull(CoreConfigStateMachine.invalidReason(config(1, 1, 65_534)));
    }

    // ------------------------------------------------------------------ row 2: ADOPT records it as sent

    @Test
    public void row2_adoptRecordsTheCeilingAsSent() {
        TestBuilds.standIn(engine, TestBuilds.NEXT_WIRE);
        assertEquals(Decision.ADOPT, decideAndApply(config(1, 1, 15)));
        assertEquals(15L, sm.recordedMaxWireVersion());
        assertEquals(List.of(), stops);
    }

    // ------------------------------------------------------------------ row 4: DUPLICATE includes the ceiling

    @Test
    public void row4_anEqualResendIsDuplicateAndAnotherCeilingAtTheSameVersionIsNot() {
        TestBuilds.standIn(engine, TestBuilds.NEXT_WIRE);
        assertEquals(Decision.ADOPT, decideAndApply(config(1, 1, 14)));
        assertEquals(Decision.DUPLICATE, decideAndApply(config(1, 1, 14)));
        assertEquals("same configVersion, another ceiling: STALE, not DUPLICATE", Decision.STALE,
                decideAndApply(config(1, 1, 15)));
        assertEquals(14L, sm.recordedMaxWireVersion());
    }

    // ------------------------------------------------------------------ row 7: the ceiling only rises

    @Test
    public void row7_aLoweredCeilingIsInvalidAndNothingChanges() {
        TestBuilds.standIn(engine, TestBuilds.NEXT_WIRE);
        assertEquals(Decision.ADOPT, decideAndApply(config(1, 1, 15)));
        final CoreConfigCommand lower = config(2, 1, 14);
        assertEquals("maxWireVersion 14 below the recorded 15 (the ceiling only rises)", sm.ceilingLoweredReason(lower));
        assertEquals("the ceiling only rises", Decision.INVALID, decideAndApply(lower));
        assertEquals(15L, sm.recordedMaxWireVersion());
        assertEquals("configVersion unchanged", 1L, sm.recorded().configVersion);
        assertEquals(1L, sm.rejectCount());
        // the text names the ceiling only when the ceiling is what refused the command
        final CoreConfigCommand otherGenesis = config(3, 1, 14);
        otherGenesis.genesisId = 0x5EEEL;
        assertNull(sm.ceilingLoweredReason(otherGenesis));
        assertNull(sm.ceilingLoweredReason(config(1, 1, 14)));
    }

    // ------------------------------------------------------------------ row 8: ACCEPT and SWITCH install it

    @Test
    public void row8_anEqualCeilingIsAcceptedAndARaiseIsInstalled() {
        TestBuilds.standIn(engine, TestBuilds.NEXT_WIRE);
        assertEquals(Decision.ADOPT, decideAndApply(config(1, 1, 14)));
        assertEquals("equal ceiling, next version", Decision.ACCEPT, decideAndApply(config(2, 1, 14)));
        assertEquals(14L, sm.recordedMaxWireVersion());
        assertEquals("the raise", Decision.ACCEPT, decideAndApply(config(3, 1, 15)));
        assertEquals(15L, sm.recordedMaxWireVersion());
        assertEquals(3L, sm.recorded().configVersion);
        assertEquals(List.of(), stops);
    }

    @Test
    public void row8_aRaiseRidesTheBehaviourSwitch() {
        TestBuilds.standIn(engine, TestBuilds.NEXT_WIRE);
        assertEquals(Decision.ADOPT, decideAndApply(config(1, 1, 14)));
        assertEquals(Decision.SWITCH, decideAndApply(config(2, 2, 15)));
        assertEquals(6L, sm.behaviorVersion());
        assertEquals(15L, sm.recordedMaxWireVersion());
        // and a lowered ceiling refuses a switch as well
        assertEquals(Decision.INVALID, decideAndApply(config(3, 3, 14)));
        assertEquals(6L, sm.behaviorVersion());
    }

    @Test
    public void row8_aRaiseOfMoreThanOneIsInvalidInEveryBuild() {
        TestBuilds.standIn(engine, new BehaviourTable(1, TestBuilds.row(5, 0, 14), TestBuilds.row(6, 1, 16)));
        assertEquals(Decision.ADOPT, decideAndApply(config(1, 1, 14)));
        final CoreConfigCommand jump = config(2, 1, 16);
        assertEquals("maxWireVersion 16 is more than one above the recorded 14 (the ceiling rises by one)",
                sm.ceilingLoweredReason(jump));
        assertEquals(Decision.INVALID, decideAndApply(jump));
        assertEquals(Decision.ACCEPT, decideAndApply(config(2, 1, 15)));
        assertEquals(Decision.ACCEPT, decideAndApply(config(3, 1, 16)));
        assertEquals(List.of(), stops);
    }
}
