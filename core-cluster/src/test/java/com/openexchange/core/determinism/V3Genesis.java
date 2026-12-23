// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.commands.CoreConfigCommand;

/**
 * The one way every feed-bound test boots. It records the genesis CoreConfig (ADOPT at behaviour 5, the only
 * behaviour the core runs, with one {@code genesisId}) while GLOBAL is SUSPENDED (genesis state), then the ME's FRESH
 * EngineConfig 68 at journalSeq 1 with that genesisId as the epoch, which binds the feed.
 *
 * <p>The genesis CoreConfig carries {@code configVersion} {@link #GENESIS_CONFIG_VERSION} (4): the version the old
 * 1 -> 2 -> 3 -> 4 ladder ended at, so every later CoreConfig a test sends and every report it reads keep their
 * versions.</p>
 */
public final class V3Genesis {

    public static final long GENESIS_ID = 0x5EEDL;
    /** The configVersion of the genesis CoreConfig. */
    public static final long GENESIS_CONFIG_VERSION = 4L;
    /** The ME EngineConfig the FRESH record carries (S-c ranges). */
    public static final long ME_CONFIG_VERSION = 1L;
    public static final long ME_BEHAVIOR = 2L;
    public static final long ME_CAPACITY = 4096L;
    public static final int ME_MAX_WIRE = 12;

    /** The finest tick whose price levels up to 10^15 the matching engine still holds: 0.005. */
    public static final long TICK = 500_000L;

    /** The highest price of {@link #fineTick()}. */
    public static final long FINE_MAX = Integer.MAX_VALUE;

    private V3Genesis() {
    }

    /** The compiled tables at {@code version} / {@code behavior}, carrying {@link #GENESIS_ID}. */
    public static CoreConfigCommand config(final long version, final long behavior) {
        final CoreConfigCommand c = CoreScenarioRunner.coreConfigFor(version, behavior, TICK, TICK, 1_000_000_000_000_000L, 1L,
                7_000L + version);
        c.genesisId = GENESIS_ID;
        return c;
    }

    /**
     * The genesis CoreConfig with a tick of one raw unit, for tests about raw-unit rounding. The matching engine's price
     * level limit then ends the band at {@link #FINE_MAX}, 21.47483647.
     */
    public static CoreConfigCommand fineTick() {
        final CoreConfigCommand c = CoreScenarioRunner.coreConfigFor(GENESIS_CONFIG_VERSION,
                CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION, 1L, 1L, FINE_MAX, 1L, 7_000L + GENESIS_CONFIG_VERSION);
        c.genesisId = GENESIS_ID;
        return c;
    }

    /** The genesis CoreConfig: ADOPT at behaviour 5; the feed stays unbound. */
    public static void adopt(final CoreEngine engine, final long now) {
        adopt(engine, config(GENESIS_CONFIG_VERSION, CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION), now);
    }

    /** {@link #adopt(CoreEngine, long)} with {@code genesis}. */
    public static void adopt(final CoreEngine engine, final CoreConfigCommand genesis, final long now) {
        engine.applyCoreConfig(genesis, now);
        if (engine.coreConfig().behaviorVersion() != CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION) {
            throw new IllegalStateException("V3Genesis: the genesis CoreConfig was not recorded (behaviour "
                    + engine.coreConfig().behaviorVersion() + ")");
        }
    }

    /** The ME FRESH EngineConfig at journalSeq 1, egressSeq {@code egressSeq}. */
    public static boolean bind(final CoreEngine engine, final long egressSeq, final long now) {
        return engine.onMeEngineConfig(egressSeq, 1L, GENESIS_ID, ME_CONFIG_VERSION, ME_BEHAVIOR, ME_CAPACITY, ME_MAX_WIRE,
                ConfigDecision.FRESH, now, id -> { });
    }

    /** {@link #adopt} then {@link #bind} at egressSeq 1. */
    public static void boot(final CoreEngine engine, final long now) {
        adopt(engine, now);
        bind(engine, 1L, now);
    }
}
