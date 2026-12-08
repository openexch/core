// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.config;

import com.openexchange.cluster.EngineLifecycle;

import java.util.function.Consumer;

/**
 * {@link EngineLifecycle#install(String, Consumer, Consumer)} for every core entry point (member, replica, projector).
 * The kit parses its own settings there (shutdown, driver wait, quorum, rejoin and leader-elect bounds) and refuses a
 * malformed or inconsistent one with an {@link IllegalArgumentException} before anything starts. That is a refused
 * setting: this process prints one line naming it and exits 78 ({@link EngineLifecycle#EXIT_CONFIG}), which the units
 * never restart, instead of the JVM's exit 1 for an uncaught exception.
 */
public final class LifecycleSettings {

    private LifecycleSettings() {
    }

    /** The lifecycle, or exit 78 with {@code [<name>] REFUSED <reason>} when one of its settings is refused. */
    public static EngineLifecycle install(final String name, final Consumer<String> log, final Consumer<String> info) {
        try {
            return EngineLifecycle.install(name, log, info);
        } catch (final IllegalArgumentException refused) {
            System.err.println("[" + name + "] REFUSED (exit " + EngineLifecycle.EXIT_CONFIG + "): "
                    + refused.getMessage());
            System.err.flush();
            System.exit(EngineLifecycle.EXIT_CONFIG);
            throw refused; // not reached
        }
    }
}
