// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.config.PackageDescription;

import java.util.List;
import java.util.Map;

/**
 * The interfaces {@code core-projector.jar} provides to the other repositories.
 * {@code java -cp core-projector.jar com.openexchange.core.projector.ProjectorInterfaces} prints them as one JSON line
 * ({@link PackageDescription#json}); the package manifest is written from that line. The projector has no strict
 * settings reader, so it lists no settings.
 */
public final class ProjectorInterfaces {

    /**
     * The read contract of the money projection for its readers (the gateway's balance movements, the money check):
     * the {@code gateway_balance_movements_v<N>} view and the reader roles the packaged migrations create. It is the
     * N of that view; a migration that replaces the view with another shape names it {@code v<N+1>} and bumps this.
     */
    public static final int MONEY_READ_DB = 2;

    private ProjectorInterfaces() {
    }

    /** Interface name to the version this jar provides. */
    public static Map<String, Integer> provides() {
        return Map.of("money-read-db", MONEY_READ_DB);
    }

    public static void main(final String[] args) {
        System.out.println(PackageDescription.json(provides(), List.of()));
    }
}
