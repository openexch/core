// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.infrastructure.generated.SessionClass;

/**
 * The one way every feed-bound test boots. A forwarder and a bridge are registered; then it records the genesis CoreConfig (ADOPT at behaviour 5, the only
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

    /** The forwarder and the bridge of {@link #services}. */
    public static final long FORWARDER_SESSION = 9_000_001L;
    public static final long BRIDGE_SESSION = 9_000_002L;
    /** The bound on remembered requests every test engine starts with. */
    public static final int REMEMBERED = 1_000_000;
    /** The bounds on users and on open orders every test engine starts with; the second is the highest {@link #ME_CAPACITY} allows. */
    public static final int USERS = 1_000_000;
    public static final int OPEN_ORDERS = 3_276;

    private V3Genesis() {
    }

    /**
     * A registered forwarder and a registered bridge, which a core needs to keep its global gate open. Before the genesis
     * and straight in the session table, so a test's events begin with the genesis.
     */
    public static void services(final CoreEngine engine) {
        service(engine, FORWARDER_SESSION, SessionClass.FORWARDER);
        service(engine, BRIDGE_SESSION, SessionClass.BRIDGE);
    }

    private static void service(final CoreEngine engine, final long session, final SessionClass cls) {
        engine.sessions().open(session, ClusterPrincipal.anyUser(CoreSessionClasses.toKit(cls), (int) session).encode());
        engine.sessions().register(session, cls, 0, true, 0, session, 0L);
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
        services(engine);
        engine.applyCoreConfig(genesis, now);
        if (engine.coreConfig().behaviorVersion() != CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION) {
            throw new IllegalStateException("V3Genesis: the genesis CoreConfig was not recorded (behaviour "
                    + engine.coreConfig().behaviorVersion() + ")");
        }
        boundRequests(engine, REMEMBERED);
    }

    /** Put a bound into the genesis limits record, which has none, below the bounds of the command too; no event, version 0. */
    public static void boundRequests(final CoreEngine engine, final int remembered) {
        final var l = engine.limits();
        engine.restoreLimits(l.version(), l.orderRequestTtlMs(), l.moneyRequestTtlMs(), l.orderEventRingCapacity(), remembered,
                remembered == 0 ? 0 : USERS, remembered == 0 ? 0 : OPEN_ORDERS);
    }

    /** The highest bound on open orders beside a table of {@code meCapacity} (at most the highest there is, 1 for a table below 2). */
    public static int openOrders(final long meCapacity) {
        return (int) Math.max(1L, Math.min(com.openexchange.core.application.engine.config.CoreLimits.MAX_OPEN_ORDERS,
                (4 * meCapacity - 1) / 5));
    }

    /** The same for the bounds on users and open orders. */
    public static void boundUsersAndOrders(final CoreEngine engine, final int users, final int openOrders) {
        final var l = engine.limits();
        engine.restoreLimits(l.version(), l.orderRequestTtlMs(), l.moneyRequestTtlMs(), l.orderEventRingCapacity(),
                l.maxRememberedRequests(), users, openOrders);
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
