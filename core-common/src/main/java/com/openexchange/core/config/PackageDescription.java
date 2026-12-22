// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.config;

import java.util.Collection;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * What one jar of the core package tells the package manifest about itself: the cross-repository interfaces it
 * provides, each with the version the code speaks, and the environment settings its strict settings reader accepts.
 * Each jar has a small entry point that prints {@link #json} on one line; the packaging script runs it on the staged
 * jar and writes the manifest from that output, so a version in the manifest is always the one compiled into the jar.
 */
public final class PackageDescription {

    private static final Pattern INTERFACE = Pattern.compile("[a-z][a-z0-9]*(-[a-z0-9]+)*");
    private static final Pattern ENV_NAME = Pattern.compile("[A-Z][A-Z0-9_]*");

    private PackageDescription() {
    }

    /**
     * {@code {"provides":{"<interface>":<version>,...},"settings":["<ENV_NAME>",...]}}: interfaces and settings sorted,
     * no whitespace. An interface name that is not lowercase and hyphenated, a version below 1 or a setting that is not
     * an environment variable name is refused.
     */
    public static String json(final Map<String, Integer> provides, final Collection<String> settings) {
        final StringBuilder b = new StringBuilder("{\"provides\":{");
        String sep = "";
        for (final Map.Entry<String, Integer> e : new TreeMap<>(provides).entrySet()) {
            if (!INTERFACE.matcher(e.getKey()).matches()) {
                throw new IllegalArgumentException("interface name " + e.getKey() + " is not lowercase and hyphenated");
            }
            if (e.getValue() == null || e.getValue() < 1) {
                throw new IllegalArgumentException("interface " + e.getKey() + " has version " + e.getValue());
            }
            b.append(sep).append('"').append(e.getKey()).append("\":").append(e.getValue().intValue());
            sep = ",";
        }
        b.append("},\"settings\":[");
        sep = "";
        for (final String name : new TreeSet<>(settings)) {
            if (!ENV_NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("setting " + name + " is not an environment variable name");
            }
            b.append(sep).append('"').append(name).append('"');
            sep = ",";
        }
        return b.append("]}").toString();
    }
}
