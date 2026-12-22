// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.config;

import com.openexchange.cluster.EngineLifecycle;

import java.util.function.Consumer;

/**
 * The kit's {@link EngineLifecycle} for every core entry point: {@link #installMember} for a cluster member,
 * {@link #install} for a process that is not one (the replica, the projector). The kit parses its own settings there
 * and refuses one that is unset, malformed or inconsistent ({@link EngineLifecycle.Refused}, an
 * {@link IllegalArgumentException}) before anything is registered: none has a default. {@code install} reads the
 * shutdown bound, the fatal exit grace and the external driver wait; {@code installMember} also the quorum, rejoin, peer
 * window, leader elect and catch-up bounds, the rejoin probe's term length and stream id, {@code CLUSTER_PORT_STRIDE}
 * and the retention floor's settings. A refusal is a refused setting: this process prints one line naming it and exits
 * 78 ({@link EngineLifecycle#EXIT_CONFIG}), which the units never restart, instead of the JVM's exit 1 for an uncaught
 * exception.
 */
public final class LifecycleSettings {

    private LifecycleSettings() {
    }

    /**
     * A process that is not a member: the lifecycle, or exit 78 with {@code [<name>] REFUSED <reason>} when one of its
     * settings is refused.
     */
    public static EngineLifecycle install(final String name, final Consumer<String> log, final Consumer<String> info) {
        try {
            return EngineLifecycle.install(name, log, info);
        } catch (final IllegalArgumentException refused) {
            throw refuse(name, refused);
        }
    }

    /** A cluster member: as {@link #install} with every member setting the kit requires. */
    public static EngineLifecycle installMember(final String name, final Consumer<String> log,
                                                final Consumer<String> info) {
        try {
            return EngineLifecycle.installMember(name, log, info);
        } catch (final IllegalArgumentException refused) {
            throw refuse(name, refused);
        }
    }

    private static IllegalArgumentException refuse(final String name, final IllegalArgumentException refused) {
        System.err.println("[" + name + "] REFUSED (exit " + EngineLifecycle.EXIT_CONFIG + "): "
                + refused.getMessage());
        System.err.flush();
        System.exit(EngineLifecycle.EXIT_CONFIG);
        return refused; // not reached
    }
}
