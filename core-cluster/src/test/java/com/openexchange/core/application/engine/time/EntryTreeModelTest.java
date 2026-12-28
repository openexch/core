// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.time;

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The entry tree against the TreeSet version, and the bound on what one operation moves. */
public class EntryTreeModelTest {

    /** Small nodes make every kind of split, merge and level change happen in a short run. */
    @Test
    public void longRandomRunsMatchTheTreeSetVersion() {
        for (final int nodeSize : new int[] {4, 5, 8, EntryTree.NODE_SIZE}) {
            for (long seed = 1; seed <= 20; seed++) {
                run(nodeSize, seed);
            }
        }
    }

    private static void run(final int nodeSize, final long seed) {
        final Random random = new Random(seed);
        final TreeSetDeadlineIndex old = new TreeSetDeadlineIndex();
        final EntryTree index = new EntryTree(nodeSize);
        final List<long[]> added = new ArrayList<>();
        final int span = seed % 2 == 0 ? 200 : 1_000_000; // a small span repeats deadlines and whole entries
        long now = 0;
        for (int i = 0; i < 40_000; i++) {
            final boolean draining = i / 8_000 % 2 == 1;
            final int what = random.nextInt(100);
            if (what < (draining ? 20 : 60)) {
                // ascending like a TTL, or anywhere like a GTD
                final boolean ttl = random.nextInt(3) > 0;
                final long length = i / 5_000 % 3 == 1 ? span / 2 : span; // the TTL gets shorter and longer again
                final long deadline = ttl ? now + length : now + random.nextInt(2 * span);
                final long[] e = {deadline, random.nextInt(8) == 0 ? random.nextInt(50) - 25 : i,
                        ttl && random.nextInt(10) > 0 ? DeadlineIndex.KIND_REQUEST_TTL : 1 + random.nextInt(4)};
                old.add(e[0], e[1], (int) e[2]);
                index.add(e[0], e[1], (int) e[2]);
                added.add(e);
            } else if (what < 95 && !added.isEmpty()) {
                final int at = random.nextInt(added.size());
                final long[] e = added.get(at);
                final int kind = random.nextInt(20) == 0 ? 1 + (int) e[2] % 4 : (int) e[2];
                assertEquals(old.remove(e[0], e[1], kind), index.remove(e[0], e[1], kind));
                added.set(at, added.get(added.size() - 1));
                added.remove(added.size() - 1);
            } else {
                now += random.nextInt(random.nextInt(50) == 0 ? span : span / 50);
                final StringBuilder x = new StringBuilder();
                final StringBuilder y = new StringBuilder();
                // a handler that adds a due entry sees it in the same pass
                assertEquals(old.popDue(now, (d, id, k) -> pop(x, d, id, k, old::add)),
                        popDue(index, now, (d, id, k) -> pop(y, d, id, k, index::add)));
                assertEquals(x.toString(), y.toString());
            }
            assertEquals(old.size(), index.size());
            assertEquals(old.isEmpty(), index.isEmpty());
            assertEquals(old.firstDeadline(), index.firstDeadline());
            if (i % 1_000 == 0) {
                assertEquals(listing(old::forEach), listing(index::forEach));
            }
        }
        final StringBuilder x = new StringBuilder();
        final StringBuilder y = new StringBuilder();
        old.popDue(Long.MAX_VALUE, (d, id, k) -> x.append(d).append(':').append(id).append(':').append(k).append(' '));
        popDue(index, Long.MAX_VALUE, (d, id, k) -> y.append(d).append(':').append(id).append(':').append(k).append(' '));
        assertEquals(x.toString(), y.toString());
        assertTrue(index.isEmpty());
        assertEquals(Long.MAX_VALUE, index.firstDeadline());
    }

    private static int popDue(final EntryTree index, final long now, final DeadlineIndex.Handler handler) {
        int n = 0;
        while (!index.isEmpty() && index.firstDeadline() <= now) {
            final long deadline = index.firstDeadline();
            final long id = index.firstId();
            final int kind = index.firstKind();
            index.removeFirst();
            handler.onDue(deadline, id, kind);
            n++;
        }
        return n;
    }

    /** The next id of one scope behind any cursor, while entries come and go and the front is popped. */
    @Test
    public void idAboveMatchesASortedSet() {
        for (final int nodeSize : new int[] {4, 5, 8, EntryTree.NODE_SIZE}) {
            final Random random = new Random(nodeSize);
            final EntryTree tree = new EntryTree(nodeSize);
            final java.util.TreeMap<Long, java.util.TreeSet<Long>> model = new java.util.TreeMap<>();
            for (int i = 0; i < 60_000; i++) {
                final long scope = random.nextInt(5);
                final long id = random.nextInt(50) == 0 ? Long.MAX_VALUE - random.nextInt(2) : random.nextInt(600) - 50;
                final java.util.TreeSet<Long> ids = model.computeIfAbsent(scope, k -> new java.util.TreeSet<>());
                if (random.nextInt(100) < (i / 10_000 % 2 == 0 ? 60 : 35)) {
                    ids.add(id);
                    tree.add(scope, id, 0);
                } else {
                    assertEquals(ids.remove(id), tree.remove(scope, id, 0));
                }
                if (random.nextInt(40) == 0 && !tree.isEmpty()) {
                    assertTrue(model.get(tree.firstDeadline()).remove(tree.firstId()));
                    tree.removeFirst();
                }
                final long asked = random.nextInt(7) - 1;
                final long after = random.nextInt(30) == 0 ? Long.MAX_VALUE - random.nextInt(3)
                        : random.nextInt(30) == 0 ? Long.MIN_VALUE : random.nextInt(700) - 100;
                final Long want = model.getOrDefault(asked, new java.util.TreeSet<>()).higher(after);
                assertEquals(want == null ? -999L : want, tree.idAbove(asked, after, -999L));
            }
        }
    }

    private interface Add {
        void add(long deadline, long id, int kind);
    }

    private static void pop(final StringBuilder out, final long d, final long id, final int k, final Add add) {
        out.append(d).append(':').append(id).append(':').append(k).append(' ');
        if (id % 7 == 0 && id < 1_000_000) {
            add.add(d + (id % 2 == 0 ? 0 : 5), id + 1_000_001, k);
        }
    }

    private static List<String> listing(final java.util.function.Consumer<DeadlineIndex.Handler> forEach) {
        final List<String> out = new ArrayList<>();
        forEach.accept((d, id, k) -> out.add(d + ":" + id + ":" + k));
        return out;
    }

    /** The most entries one operation moves while {@code n} arrive (ascending, descending, scattered) and leave again. */
    private static int mostMoves(final int nodeSize, final int n) {
        int most = 0;
        for (int order = 0; order < 3; order++) {
            final EntryTree index = new EntryTree(nodeSize);
            for (int i = 0; i < n; i++) {
                index.add(deadline(order, i, n), i, DeadlineIndex.KIND_GTD);
                most = Math.max(most, index.lastMoves());
            }
            for (int i = 0; i < n; i += 2) {
                assertTrue(index.remove(deadline(order, i, n), i, DeadlineIndex.KIND_GTD));
                most = Math.max(most, index.lastMoves());
            }
            final int[] popped = {0};
            final int[] largest = {0};
            popDue(index, Long.MAX_VALUE, (d, id, k) -> {
                popped[0]++;
                largest[0] = Math.max(largest[0], index.lastMoves());
            });
            assertEquals(n / 2, popped[0]);
            most = Math.max(most, largest[0]);
        }
        return most;
    }

    private static long deadline(final int order, final int i, final int n) {
        return order == 0 ? i : order == 1 ? n - i : (i * 7_919L) % n;
    }

    @Test
    public void oneOperationMovesAFewNodesAtMost() {
        // 200 000 entries are at most four levels deep; one node's worth is shifted, and one split or merged, per level
        final int most = mostMoves(EntryTree.NODE_SIZE, 200_000);
        assertTrue("moved " + most, most <= 4 * 2 * EntryTree.NODE_SIZE);
    }

    @Test
    public void controlWithOneEndlessNodeAnOperationMovesTheTable() {
        final int n = 20_000;
        assertTrue(mostMoves(n + 1, n) >= n - 1);
    }
}
