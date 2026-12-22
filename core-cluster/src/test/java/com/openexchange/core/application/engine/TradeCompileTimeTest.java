// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.order.OrderEngine;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The trade apply and the create apply compile in bounded time. A child JVM applies orders, outcomes, trades and
 * terminals until the JIT compiles both paths, and no compile may run longer than {@link #BOUND_SECONDS}. A compile
 * that does not end keeps one core busy, blocks its
 * compiler thread and leaves the method in slower code, while every result stays correct: only a clock can see it.
 * Takes about 30 seconds; runs with {@code -Dcore.compile.time=true}.
 */
public class TradeCompileTimeTest {

    static final int BOUND_SECONDS = 10;
    private static final int RUN_SECONDS = 25;
    private static final int TRADES_PER_ENGINE = 50;
    private static final int CREATES_PER_ENGINE = 100;

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void noCompileOfTheTradeApplyRunsLongerThanTheBound() throws Exception {
        Assume.assumeTrue("set -Dcore.compile.time=true", Boolean.getBoolean("core.compile.time"));
        final Path out = tmp.newFile("child.log").toPath();
        final Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx1g", "-XX:+PrintCompilation",
                "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
                "-cp", System.getProperty("java.class.path"), Child.class.getName())
                .redirectErrorStream(true).redirectOutput(out.toFile()).start();
        try {
            assertTrue("the child JVM did not end", p.waitFor(RUN_SECONDS + 60, TimeUnit.SECONDS));
        } finally {
            p.destroyForcibly();
        }
        final List<String> lines = Files.readAllLines(out);
        final String report = String.join("\n", lines.stream().filter(l -> l.startsWith("TRADES ") || l.startsWith("STUCK ")
                || l.startsWith("Exception ") || l.startsWith("java.")).limit(20).toList());
        assertEquals("a compile ran longer than " + BOUND_SECONDS + " s, or the child failed:\n" + report, 0, p.exitValue());
        // the run proves something only when the optimising compiler really took the trade apply and the create apply
        assertCompiled(lines, CoreEngine.class, "onMeTrade");
        assertCompiled(lines, OrderEngine.class, "createBody");
    }

    private static void assertCompiled(final List<String> lines, final Class<?> type, final String method) {
        final Pattern tier4 = Pattern.compile(
                "\\s*\\d+\\s+\\d+\\s.{5}\\s+4\\s+" + Pattern.quote(type.getName() + "::" + method) + " \\(.*");
        assertTrue(method + " was never compiled at tier 4", lines.stream().anyMatch(l -> tier4.matcher(l).matches()));
    }

    /** The workload and the clock on the compiler threads. */
    public static final class Child {

        private static final Pattern CURRENT = Pattern.compile("^(C[12] CompilerThread\\d+)\\s+(\\d+)\\s.*?(\\S+::\\S+.*)$");

        public static void main(final String[] args) throws Exception {
            final Thread clock = new Thread(Child::watch, "compile-clock");
            clock.setDaemon(true);
            clock.start();
            final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(RUN_SECONDS);
            long applied = 0;
            while (System.nanoTime() < end) {
                final V3Rig r = V3Rig.open();
                r.twoParty();
                for (int t = 1; t <= TRADES_PER_ENGINE; t++) {
                    if (!r.sellHits(t, V3Rig.ONE / 1_000)) {
                        throw new AssertionError("trade " + t + " refused");
                    }
                    applied++;
                }
                if (!r.terminal(1, 101, 1, V3Rig.ME_CANCELLED, 0) || !r.terminal(2, 202, 2, V3Rig.ME_CANCELLED, 0)) {
                    throw new AssertionError("terminal refused");
                }
                for (int c = 0; c < CREATES_PER_ENGINE; c++) {
                    r.create(r.limit(1 + (c & 1), c & 1, 100 * V3Rig.ONE, V3Rig.ONE / 10)); // throws when not admitted
                }
            }
            System.out.println("TRADES " + applied);
            System.out.flush();
            Runtime.getRuntime().halt(0);
        }

        private static void watch() {
            try {
                final ObjectName diagnostics = new ObjectName("com.sun.management:type=DiagnosticCommand");
                final Map<String, Long> since = new HashMap<>();
                while (true) {
                    final String queue = (String) ManagementFactory.getPlatformMBeanServer()
                            .invoke(diagnostics, "compilerQueue", null, null);
                    final long now = System.nanoTime();
                    final Map<String, Long> running = new HashMap<>();
                    for (final String line : queue.split("\n")) {
                        final Matcher m = CURRENT.matcher(line.strip());
                        if (m.matches()) {
                            final String compile = m.group(1) + " " + m.group(2) + " " + m.group(3);
                            final long start = since.getOrDefault(compile, now);
                            running.put(compile, start);
                            if (now - start > TimeUnit.SECONDS.toNanos(BOUND_SECONDS)) {
                                System.out.println("STUCK " + compile);
                                System.out.flush();
                                Runtime.getRuntime().halt(3);
                            }
                        }
                    }
                    since.clear();
                    since.putAll(running);
                    Thread.sleep(200);
                }
            } catch (final Throwable e) {
                e.printStackTrace();
                Runtime.getRuntime().halt(4);
            }
        }
    }
}
