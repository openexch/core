// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The member's main, with one difference: while the file named by {@code test.start.check.hold} exists, a leader does
 * not send its own start check entry. A process killed in that window looks the same to the others as one killed in
 * the few milliseconds between its term's first entry and its own.
 */
public final class HeldStartCheckMember {

    private HeldStartCheckMember() {
    }

    public static void main(final String[] args) {
        final Path hold = Path.of(System.getProperty("test.start.check.hold"));
        CoreClusteredService.diesBeforeOwnPass = () -> {
            final boolean held = Files.exists(hold);
            if (held) {
                System.out.println("[TEST] own start check entry held back");
            }
            return held;
        };
        com.openexchange.core.Main.main(args);
    }
}
