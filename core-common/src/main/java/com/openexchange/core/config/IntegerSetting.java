// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.config;

/**
 * The one parser of an integer setting. A value that does not parse is refused with
 * {@code <NAME>=<value>: not an integer}, an {@link IllegalArgumentException} the settings phase of every process turns
 * into exit 78 ({@link SettingRefused}). Only for plain numbers (ports, stream ids, bounds): the refusal repeats the
 * value, so a setting that can hold a secret never goes through here.
 */
public final class IntegerSetting {

    private IntegerSetting() {
    }

    /**
     * {@code raw} (trimmed) as an int.
     *
     * @throws IllegalArgumentException {@code <name>=<value>: not an integer} when it is null, blank or not an int
     */
    public static int parseInt(final String name, final String raw) {
        final String v = raw == null ? "" : raw.trim();
        try {
            return Integer.parseInt(v);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(name + "=" + v + ": not an integer");
        }
    }

    /**
     * {@code raw} (trimmed) as a long.
     *
     * @throws IllegalArgumentException {@code <name>=<value>: not an integer} when it is null, blank or not a long
     */
    public static long parseLong(final String name, final String raw) {
        final String v = raw == null ? "" : raw.trim();
        try {
            return Long.parseLong(v);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(name + "=" + v + ": not an integer");
        }
    }
}
