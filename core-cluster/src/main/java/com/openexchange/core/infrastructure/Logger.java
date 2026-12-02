// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

/**
 * Minimal printf-style logger for the cluster bootstrap. Deliberately dependency-free (no slf4j) so
 * a core node has no logging framework to configure: it writes to stdout/stderr, which the
 * process manager captures into the node log.
 */
public final class Logger {

    private final String name;

    private Logger(String name) {
        this.name = name;
    }

    public static Logger getLogger(Class<?> cls) {
        return new Logger(cls.getSimpleName());
    }

    public void info(String format, Object... args) {
        System.out.println("[INFO ] " + name + " - " + fmt(format, args));
    }

    public void warn(String format, Object... args) {
        System.out.println("[WARN ] " + name + " - " + fmt(format, args));
    }

    public void error(String format, Object... args) {
        System.err.println("[ERROR] " + name + " - " + fmt(format, args));
    }

    /** The sampling interval of a per-event fault line: the first, then one in every thousand. */
    public static final long SAMPLE_INTERVAL = 1000L;

    /**
     * The one limiter for a fault line that can fire per frame or per trade: log occurrence {@code tally} (1-based) when
     * it is the first or a multiple of {@link #SAMPLE_INTERVAL}. The counter stays exact; only the line is sampled.
     */
    public static boolean sampled(final long tally) {
        return tally == 1 || tally % SAMPLE_INTERVAL == 0;
    }

    private static String fmt(String format, Object... args) {
        return args.length == 0 ? format : String.format(format, args);
    }
}
