// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

import org.junit.Test;

import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** An account that once had many holds does not keep the memory of them, and a few holds more or less allocate nothing. */
public class AccountHoldMemoryTest {

    private static final int USERS = 400;
    private static final int PEAK = 500;

    /**
     * Measured in a JVM of its own, whose collector counts to the byte: in one that ran other tests the heap moves by more
     * than all these accounts keep.
     */
    @Test
    public void whatManyHoldsTookIsGivenBackWhenTheyEnd() throws Exception {
        final Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-ea", "-Xmx256m",
                "-XX:+UseSerialGC", "-cp", System.getProperty("java.class.path"), OwnJvm.class.getName()).redirectErrorStream(true).start();
        try {
            final String said = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertTrue("the child JVM did not end", p.waitFor(60, TimeUnit.SECONDS));
            assertEquals(said, 0, p.exitValue());
            assertTrue(said, said.contains("MEASURED 2"));
            System.out.print(said);
        } finally {
            p.destroyForcibly();
        }
    }

    /** What each of many accounts keeps after its holds ended: all of them, or all but one. */
    public static final class OwnJvm {

        private OwnJvm() {
        }

        public static void main(final String[] args) {
            int measured = 0;
            keptByEach(1); // loads the classes, which the heap keeps too
            for (final int left : new int[] {0, 1}) {
                final long each = keptByEach(left);
                System.out.println("[account-memory] " + left + " left: " + each + " bytes kept by each account");
                assertTrue(left + " left: " + each + " bytes kept by each account", each < 400);
                measured++;
            }
            System.out.println("MEASURED " + measured);
        }

        private static long keptByEach(final int left) {
            final Account[] accounts = new Account[USERS];
            final HoldPool pool = new HoldPool();
            pool.keepAtMost(PEAK);
            for (int u = 0; u < USERS; u++) {
                accounts[u] = new Account(u + 1, () -> 6, new LedgerChanges(), pool);
                accounts[u].deposit(0, PEAK);
            }
            fillAndEmpty(accounts[0], left);
            final long before = live();
            for (int u = 1; u < USERS; u++) {
                fillAndEmpty(accounts[u], left);
            }
            final long each = (live() - before) / (USERS - 1);
            for (final Account a : accounts) {
                assertEquals(left, a.holdCount());
                assertEquals(left, a.locked(0));
            }
            return each;
        }
    }

    private static void fillAndEmpty(final Account a, final int left) {
        for (int i = 1; i <= PEAK; i++) {
            assertEquals(RejectReason.NONE, a.hold(i, 0, 1));
        }
        for (int i = PEAK; i > left; i--) {
            assertEquals(1, a.release(i, -1));
        }
        for (int i = 1; i <= PEAK; i++) {
            assertEquals(i <= left ? 1 : 0, a.holdRemaining(i));
        }
    }

    private static long live() {
        for (int i = 0; i < 4; i++) {
            System.gc();
        }
        return Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
    }

    @Test
    public void openingAndClosingAFewAllocatesNothing() {
        final HoldPool pool = new HoldPool();
        pool.keepAtMost(1_000);
        final Account a = new Account(1, () -> 6, new LedgerChanges(), pool);
        final Account other = new Account(2, () -> 6, new LedgerChanges(), pool);
        a.deposit(0, 1_000);
        other.deposit(0, 1_000);
        final Account.SettleDebitResult out = new Account.SettleDebitResult();
        cycles(a, other, out, 1, 20_000); // compiled, and the map at its size for twenty
        final var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        final long none = threads.getCurrentThreadAllocatedBytes();
        final long calibration = threads.getCurrentThreadAllocatedBytes() - none;
        final long before = threads.getCurrentThreadAllocatedBytes();
        cycles(a, other, out, 10_000_000L, 1_000);
        assertEquals(0, threads.getCurrentThreadAllocatedBytes() - before - calibration);
        assertEquals(1_000, a.available(0) + other.available(0) - 1_000);
    }

    /** Twenty holds at once, which all end, half of them by a trade; then one of another account. */
    private static void cycles(final Account a, final Account other, final Account.SettleDebitResult out, final long firstId,
                               final int n) {
        long id = firstId;
        for (int k = 0; k < n; k++) {
            for (int i = 0; i < 20; i++) {
                a.hold(id + i, 0, 1);
            }
            for (int i = 0; i < 20; i += 2) {
                a.release(id + i, -1);
                a.settleCredit(0, a.settleDebit(id + i + 1, 0, 1, out));
            }
            other.hold(id + 20, 0, 1);
            other.release(id + 20, -1);
            id += 21;
        }
    }

    @Test
    public void thePoolKeepsNoMoreThanItsBound() {
        final HoldPool pool = new HoldPool();
        pool.keepAtMost(3);
        final Account a = new Account(1, () -> 6, new LedgerChanges(), pool);
        a.deposit(0, 10);
        for (int i = 1; i <= 10; i++) {
            a.hold(i, 0, 1);
        }
        for (int i = 1; i <= 10; i++) {
            a.release(i, -1);
        }
        assertEquals(3, pool.size());
        pool.keepAtMost(1);
        assertEquals(1, pool.size());
        a.hold(11, 0, 1);
        assertEquals(0, pool.size());
        assertEquals(1, a.holdRemaining(11));
    }
}
