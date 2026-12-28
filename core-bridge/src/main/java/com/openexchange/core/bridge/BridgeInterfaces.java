// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.config.PackageDescription;

import java.util.List;
import java.util.Map;

/**
 * The interfaces {@code core-bridge.jar} provides to the other repositories.
 * {@code java -cp core-bridge.jar com.openexchange.core.bridge.BridgeInterfaces} prints them as one JSON line
 * ({@link PackageDescription#json}); the package manifest is written from that line. The client tools have no strict
 * settings reader, so they list no settings.
 */
public final class BridgeInterfaces {

    /**
     * The command line of the client tools: the subcommands {@code dump}, {@code order-dump},
     * {@code set-money-journal}, {@code quarantine-order}, {@code quarantine-exit}, {@code account-lock},
     * {@code account-unlock}, {@code market-halt},
     * {@code market-reopen}, {@code feed-latch-clear} and {@code start-check-pass}, their arguments, exit codes and the JSON lines they print (the money check reads the exact
     * key set). Bump it when a reader of that output or a caller of those subcommands would break.
     */
    public static final int BRIDGE_CLI = 3;

    private BridgeInterfaces() {
    }

    /** Interface name to the version this jar provides. */
    public static Map<String, Integer> provides() {
        return Map.of("bridge-cli", BRIDGE_CLI);
    }

    public static void main(final String[] args) {
        System.out.println(PackageDescription.json(provides(), List.of()));
    }
}
