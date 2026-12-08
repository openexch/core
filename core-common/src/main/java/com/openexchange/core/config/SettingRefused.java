// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.config;

import java.util.function.Supplier;

/**
 * A setting refused in a process's settings phase (malformed, out of range, missing, or two sources that disagree):
 * the process prints {@code <prefix> setting refused: <reason>} and exits {@link #exitCode()}, 78, which the units
 * never restart. The state of the host (a file that cannot be read, a directory that cannot be written, what the
 * kernel grants) is not a setting: it stays a startup failure, exit 1.
 */
public final class SettingRefused extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public SettingRefused(final String reason, final Throwable cause) {
        super("setting refused: " + reason, cause);
    }

    /** 78 (sysexits EX_CONFIG, cluster-kit's {@code EngineLifecycle.EXIT_CONFIG}). */
    public int exitCode() {
        return RetiredSettings.EXIT_CONFIG;
    }

    /**
     * {@code read} in the settings phase: an {@link IllegalArgumentException} it throws (a {@link NumberFormatException}
     * included) is a refused setting.
     */
    public static <T> T read(final Supplier<T> read) {
        try {
            return read.get();
        } catch (final IllegalArgumentException invalid) {
            throw new SettingRefused(invalid.getMessage(), invalid);
        }
    }

    /** {@link #read} for a check that returns nothing. */
    public static void check(final Runnable check) {
        read(() -> {
            check.run();
            return null;
        });
    }
}
