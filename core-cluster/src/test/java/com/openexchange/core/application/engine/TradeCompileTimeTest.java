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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The feed applies (trade, terminal, outcome) and the create apply compile in bounded time. A child JVM applies all four
 * until the JIT compiles them, then waits for the compiles still running, and no compile may run longer than
 * {@link #BOUND_SECONDS}. A compile that does not end keeps one core busy, blocks its compiler thread and leaves the
 * method in slower code, while every result stays correct: only a clock can see it. The four are never inlined into their
 * callers in the child: a caller that is compiled first would take the method in, and it would get no compile of its own.
 *
 * <p>What it does not prove: the former nested form of {@code CreateOrderCommand.fingerprint()} does not hang in the
 * real create apply, so this test passes with it. It hangs only where nothing is written between the market lookup and
 * the fingerprint; the loop form there is a precaution, and CreateOrderFingerprintTest covers its values only.</p>
 *
 * <p>Takes about 30 seconds; runs with {@code -Dcore.compile.time=true}.</p>
 */
public class TradeCompileTimeTest {

    static final int BOUND_SECONDS = 10;
    private static final int RUN_SECONDS = 25;
    private static final int TRADES_PER_ENGINE = 50;
    private static final int ORDERS_PER_ENGINE = 100;
    /** After the load: how long the compiler may take to have nothing running and nothing queued. */
    private static final int SETTLE_SECONDS = 60;

    /** The applies that must get a compile of their own, as the compiler names them. */
    private static final List<String> APPLIES = List.of(
            CoreEngine.class.getName() + "::onMeTrade",
            CoreEngine.class.getName() + "::onMeTerminal",
            CoreEngine.class.getName() + "::onMeOutcome",
            OrderEngine.class.getName() + "::createBody");

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void noCompileOfTheTradeApplyRunsLongerThanTheBound() throws Exception {
        Assume.assumeTrue("set -Dcore.compile.time=true", Boolean.getBoolean("core.compile.time"));
        final Path out = tmp.newFile("child.log").toPath();
        final List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx1g", "-XX:+PrintCompilation", "-XX:CompileCommand=quiet"));
        for (final String apply : APPLIES) {
            command.add("-XX:CompileCommand=dontinline," + apply);
        }
        command.addAll(List.of(
                "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
                "-cp", System.getProperty("java.class.path"), Child.class.getName()));
        final Process p = new ProcessBuilder(command)
                .redirectErrorStream(true).redirectOutput(out.toFile()).start();
        try {
            assertTrue("the child JVM did not end", p.waitFor(RUN_SECONDS + SETTLE_SECONDS + 30, TimeUnit.SECONDS));
        } finally {
            p.destroyForcibly();
        }
        final List<String> lines = Files.readAllLines(out);
        final String report = String.join("\n", lines.stream().filter(l -> l.startsWith("TRADES ") || l.startsWith("STUCK ")
                || l.startsWith("NOT SETTLED") || l.startsWith("Exception ") || l.startsWith("java.")).limit(20).toList());
        assertEquals("a compile ran longer than " + BOUND_SECONDS + " s, or the child failed:\n" + report, 0, p.exitValue());
        // the run proves something only when the optimising compiler really took every apply
        for (final String apply : APPLIES) {
            assertCompiled(lines, apply);
        }
    }

    private static void assertCompiled(final List<String> lines, final String apply) {
        final Pattern tier4 = Pattern.compile("\\s*\\d+\\s+\\d+\\s.{5}\\s+4\\s+" + Pattern.quote(apply) + " \\(.*");
        if (lines.stream().noneMatch(l -> tier4.matcher(l).matches())) {
            fail(apply + " was never compiled at tier 4; the log lines that name it:\n"
                    + String.join("\n", lines.stream().filter(l -> l.contains(apply)).toList()));
        }
    }

    /** The workload and the clock on the compiler threads. */
    public static final class Child {

        private static final Pattern CURRENT = Pattern.compile("^(C[12] CompilerThread\\d+)\\s+(\\d+)\\s.*?(\\S+::\\S+.*)$");

        private static final long QUIET_NANOS = TimeUnit.MILLISECONDS.toNanos(600);
        /** When the clock last looked, and when it last saw a compile running or queued (written in the other order). */
        private static volatile long lastPoll = System.nanoTime();
        private static volatile long lastBusy = lastPoll;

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
                for (int c = 0; c < ORDERS_PER_ENGINE; c++) {
                    final long user = 1 + (c & 1);
                    final long leg = 1_000 + c;
                    final long order = r.create(r.limit(user, c & 1, 100 * V3Rig.ONE, V3Rig.ONE / 10)); // throws when not admitted
                    if (!r.apply(r.outcomeView(order, 0, V3Rig.KIND_CREATE, 0, leg, 0))
                            || !r.terminal(order, leg, user, V3Rig.ME_CANCELLED, 0)) {
                        throw new AssertionError("order " + order + " refused");
                    }
                }
            }
            System.out.println("TRADES " + applied);
            // A compile that started late must end too, or the clock reports it at the bound.
            final long loadEnd = System.nanoTime();
            while (true) {
                final long poll = lastPoll;
                if (poll - loadEnd >= QUIET_NANOS && poll - lastBusy >= QUIET_NANOS) {
                    break;
                }
                if (System.nanoTime() - loadEnd > TimeUnit.SECONDS.toNanos(SETTLE_SECONDS)) {
                    System.out.println("NOT SETTLED: the compiler was still busy " + SETTLE_SECONDS + " s after the load");
                    System.out.flush();
                    Runtime.getRuntime().halt(5);
                }
                Thread.sleep(100);
            }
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
                    final long emptyQueues = queue.lines().filter(l -> l.strip().equals("Empty")).count();
                    if (!running.isEmpty() || emptyQueues != 2) {
                        lastBusy = now;
                    }
                    lastPoll = now;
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
