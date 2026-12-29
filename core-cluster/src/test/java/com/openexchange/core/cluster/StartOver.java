// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import org.junit.rules.TestRule;
import org.junit.runner.Description;
import org.junit.runner.JUnitCore;
import org.junit.runner.Request;
import org.junit.runner.Result;
import org.junit.runners.model.Statement;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Runs a test on {@link HoldMembers} again, from an empty disk, when its members changed their leader without being asked.
 * On a machine that stands still for a second the others elect another leader, and what a client had sent or was to be told
 * can be lost then. A real client asks again; the clients of these tests do so only in part.
 *
 * <p>Only a wait that ended without an answer starts the test over, and only after such a change. A wrong value, a member that
 * ended, and every failure under the leaders the test itself asked for stay a failure at once.</p>
 */
final class StartOver implements TestRule {
    private static final int RUNS = 3;
    private static volatile boolean again;

    @Override
    public Statement apply(final Statement base, final Description test) {
        if (again) {
            return base;
        }
        return new Statement() {
            @Override
            public void evaluate() throws Throwable {
                for (int run = 1; ; run++) {
                    HoldMembers.unasked = 0;
                    try {
                        if (run == 1) {
                            base.evaluate();
                        } else {
                            fresh(test);
                        }
                        return;
                    } catch (final HoldMembers.NoAnswer lost) {
                        if (HoldMembers.unasked == 0 || run == RUNS) {
                            throw lost;
                        }
                        say(test, run, lost);
                    }
                }
            }
        };
    }

    /** Loud, so that somebody sees how often it happens: in the log, and as a warning and in the summary of a CI run. */
    private static void say(final Description test, final int run, final HoldMembers.NoAnswer lost) throws IOException {
        final String what = test.getTestClass().getSimpleName() + ": run " + run + " of " + RUNS
                + " STARTS OVER, the leader changed unasked: " + lost.getMessage().lines().findFirst().orElse("");
        System.out.println("[TEST] " + what + "\n" + lost.getMessage());
        if (test.getTestClass().getEnclosingClass() != null) {
            return; // a sample of StartOverTest
        }
        if ("true".equals(System.getenv("GITHUB_ACTIONS"))) {
            System.out.println("\n::warning title=Test started over::" + what);
        }
        final String summary = System.getenv("GITHUB_STEP_SUMMARY");
        if (summary != null) {
            Files.writeString(Path.of(summary), "- **Test started over:** " + what + "\n", StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        }
    }

    /** A new instance of the class, with its own directory and time limit. */
    private static void fresh(final Description test) throws Throwable {
        again = true;
        try {
            final Result result = new JUnitCore().run(Request.method(test.getTestClass(), test.getMethodName()));
            if (!result.wasSuccessful()) {
                throw result.getFailures().get(0).getException();
            }
            if (result.getRunCount() != 1) {
                throw new AssertionError(test + " ran " + result.getRunCount() + " times");
            }
        } finally {
            again = false;
        }
    }
}
