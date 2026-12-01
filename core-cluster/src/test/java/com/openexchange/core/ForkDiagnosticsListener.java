// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import org.junit.runner.Description;
import org.junit.runner.notification.Failure;
import org.junit.runner.notification.RunListener;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.Set;

/**
 * The ci-diagnostics profile's surefire listener: appends {@code <pid> TAB <test class>} once per class to the file
 * {@code core.diagnostics.pids} names, so a CI step can upload the GC and safepoint log ({@code jvm-<pid>.log}) of
 * only the classes that failed. Without the property it does nothing.
 *
 * <p>With {@code core.diagnostics.forkTimeoutSeconds} (the surefire fork timeout, {@code > 0}) it also arms a watchdog
 * when the first class starts: shortly before surefire kills the fork, it prints which class is still running and a
 * thread dump of every thread, to stdout (the job log) and to {@code fork-timeout-<pid>.txt} next to the pid file. A
 * killed fork writes no surefire report, so without this a class that outlives the fork timeout shows up only as
 * {@code There was a timeout in the fork}.</p>
 */
public final class ForkDiagnosticsListener extends RunListener {

    private final Set<String> seen = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private boolean armed;

    private void record(final Description d) {
        final String file = System.getProperty("core.diagnostics.pids");
        final String cls = d == null ? null : d.getClassName();
        if (file == null || file.isBlank() || cls == null || cls.isBlank() || "null".equals(cls)
                || !seen.add(cls)) {
            return;
        }
        try {
            Files.writeString(Path.of(file), ProcessHandle.current().pid() + "\t" + cls + "\n",
                    StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (final IOException e) {
            System.err.println("[ci-diagnostics] cannot record the fork pid in " + file + ": " + e);
        }
        if (!armed) {
            armed = true;
            armWatchdog(Path.of(file).toAbsolutePath().getParent());
        }
    }

    private void armWatchdog(final Path dir) {
        final String timeout = System.getProperty("core.diagnostics.forkTimeoutSeconds");
        final long timeoutSeconds;
        try {
            timeoutSeconds = timeout == null || timeout.isBlank() ? 0 : Long.parseLong(timeout.trim());
        } catch (final NumberFormatException e) {
            System.err.println("[ci-diagnostics] core.diagnostics.forkTimeoutSeconds=" + timeout
                    + " is not a number of seconds; no fork timeout watchdog");
            return;
        }
        if (timeoutSeconds <= 0) {
            return;
        }
        final long uptimeMs = ManagementFactory.getRuntimeMXBean().getUptime();
        final long delayMs = watchdogDelayMs(timeoutSeconds, uptimeMs);
        final Thread t = new Thread(() -> {
            try {
                Thread.sleep(delayMs);
            } catch (final InterruptedException e) {
                return;
            }
            final long pid = ProcessHandle.current().pid();
            final String report = timeoutReport(String.join(", ", seen), pid,
                    ManagementFactory.getRuntimeMXBean().getUptime() / 1000, timeoutSeconds,
                    Thread.getAllStackTraces());
            System.out.println(report);
            System.out.flush();
            if (dir != null) {
                try {
                    Files.writeString(dir.resolve("fork-timeout-" + pid + ".txt"), report, StandardCharsets.UTF_8);
                } catch (final IOException e) {
                    System.err.println("[ci-diagnostics] cannot write the fork timeout report in " + dir + ": " + e);
                }
            }
        }, "ci-diagnostics-fork-timeout-watchdog");
        t.setDaemon(true);
        t.start();
    }

    /**
     * How long the watchdog sleeps from now: until {@code timeoutSeconds} of fork uptime less a margin (a tenth of the
     * timeout, at most 60 s), so the dump is printed before surefire's kill; never negative.
     */
    static long watchdogDelayMs(final long timeoutSeconds, final long uptimeMs) {
        final long marginMs = Math.min(60_000, timeoutSeconds * 100);
        return Math.max(0, timeoutSeconds * 1000 - marginMs - uptimeMs);
    }

    /** The fork timeout report: the running class(es), the fork's uptime against the timeout, every thread's stack. */
    static String timeoutReport(final String classes, final long pid, final long uptimeSeconds,
                                final long timeoutSeconds, final Map<Thread, StackTraceElement[]> stacks) {
        final StringBuilder b = new StringBuilder();
        b.append("[ci-diagnostics] FORK TIMEOUT: ").append(classes).append(" still running in fork ").append(pid)
                .append(" after ").append(uptimeSeconds).append(" s of the ").append(timeoutSeconds)
                .append(" s surefire allows one test class; thread dump of ").append(stacks.size())
                .append(" thread(s):\n");
        for (final Map.Entry<Thread, StackTraceElement[]> e : stacks.entrySet()) {
            final Thread th = e.getKey();
            b.append('"').append(th.getName()).append("\" ").append(th.isDaemon() ? "daemon " : "")
                    .append(th.getState()).append('\n');
            for (final StackTraceElement f : e.getValue()) {
                b.append("\tat ").append(f).append('\n');
            }
        }
        b.append("[ci-diagnostics] end of the fork timeout report of ").append(classes).append('\n');
        return b.toString();
    }

    @Override
    public void testSuiteStarted(final Description description) {
        record(description);
    }

    @Override
    public void testStarted(final Description description) {
        record(description);
    }

    @Override
    public void testFailure(final Failure failure) {
        record(failure.getDescription());
    }
}
