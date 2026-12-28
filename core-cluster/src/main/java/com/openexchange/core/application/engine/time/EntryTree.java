// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.time;

import org.agrona.collections.LongArrayList;

import java.util.Arrays;

/**
 * A sorted set of {@code (deadline, id, kind)} entries, ordered exactly that way: a B+tree over primitive arrays. An add or
 * remove shifts entries inside one node and splits or merges at most one node per level; nodes are pooled. A full node
 * whose new entry belongs at its end is not halved but followed by a new node, so entries that arrive in ascending order
 * fill their leaves.
 *
 * <p>Service-thread only.</p>
 */
public final class EntryTree {

    /** Entries of a leaf, children of an inner node. */
    static final int NODE_SIZE = 64;

    /**
     * A leaf holds {@code n} entries in ascending order. An inner node holds {@code n} children; entry {@code i} of its
     * arrays is a lower bound of child {@code i} and above everything in child {@code i - 1} (entry 0 is unused).
     */
    private static final class Node {
        final long[] deadline;
        final long[] id;
        final byte[] kind;
        final Node[] child;
        int n;
        Node nextFree;

        Node(final int size, final boolean leaf) {
            deadline = new long[size];
            id = new long[size];
            kind = new byte[size];
            child = leaf ? null : new Node[size];
        }
    }

    private final int nodeSize;
    private Node root;
    /** Inner levels above the leaves. */
    private int depth;
    private int size;
    private Node freeLeaves;
    private Node freeInner;
    /** The way down to the leaf of the current operation: the node and the child taken, per inner level. */
    private Node[] path = new Node[8];
    private int[] taken = new int[8];
    private int lastMoves;

    public EntryTree() {
        this(NODE_SIZE);
    }

    /** Tests choose the node size (one endless node is the bound's negative control). */
    EntryTree(final int nodeSize) {
        this.nodeSize = nodeSize;
        root = acquire(true);
    }

    public void add(final long deadlineUs, final long id, final int kind) {
        if (kind != (byte) kind) {
            throw new IllegalArgumentException("deadline kind " + kind);
        }
        lastMoves = 0;
        Node node = descend(deadlineUs, id, kind);
        int at = position(node, deadlineUs, id, kind);
        if (holds(node, at, deadlineUs, id, kind)) {
            return;
        }
        size++;
        // what goes into `node` at `at`: first the entry, then per level the node a split made, with its lower bound
        long d = deadlineUs;
        long i = id;
        byte k = (byte) kind;
        Node child = null;
        for (int level = depth - 1; ; level--) {
            if (node.n < nodeSize) {
                insert(node, at, d, i, k, child);
                return;
            }
            final Node right = acquire(child == null);
            if (at == nodeSize) {
                insert(right, 0, d, i, k, child);
            } else {
                final int half = nodeSize / 2;
                move(node, half, right, 0, nodeSize - half);
                node.n = half;
                clearChildren(node, half, nodeSize);
                if (at > half) {
                    insert(right, at - half, d, i, k, child);
                } else {
                    insert(node, at, d, i, k, child);
                }
                d = right.deadline[0];
                i = right.id[0];
                k = right.kind[0];
            }
            child = right;
            if (level < 0) {
                final Node top = acquire(false);
                insert(top, 0, 0L, 0L, (byte) 0, root);
                insert(top, 1, d, i, k, right);
                root = top;
                depth++;
                if (depth > path.length) {
                    path = Arrays.copyOf(path, 2 * path.length);
                    taken = Arrays.copyOf(taken, 2 * taken.length);
                }
                return;
            }
            node = path[level];
            at = taken[level] + 1;
        }
    }

    /** Remove the exact entry; {@code false} when it was not present (idempotent). */
    public boolean remove(final long deadlineUs, final long id, final int kind) {
        lastMoves = 0;
        final Node leaf = descend(deadlineUs, id, kind);
        final int at = position(leaf, deadlineUs, id, kind);
        if (!holds(leaf, at, deadlineUs, id, kind)) {
            return false;
        }
        removeAt(leaf, at);
        return true;
    }

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    /** Earliest deadline, or {@code Long.MAX_VALUE} when empty. */
    public long firstDeadline() {
        return size == 0 ? Long.MAX_VALUE : firstLeaf().deadline[0];
    }

    /** The first entry's id and kind; there must be one. */
    long firstId() {
        return firstLeaf().id[0];
    }

    int firstKind() {
        return firstLeaf().kind[0];
    }

    /** Whether this tree's first entry, its deadline moved by {@code offset}, sorts before the other's; both must have one. */
    boolean startsBefore(final EntryTree other, final long offset) {
        final Node a = firstLeaf();
        final Node o = other.firstLeaf();
        final long deadline = DeadlineIndex.kept(a.deadline[0], offset);
        if (deadline != o.deadline[0]) {
            return deadline < o.deadline[0];
        }
        return a.id[0] != o.id[0] ? a.id[0] < o.id[0] : a.kind[0] < o.kind[0];
    }

    /** Remove the first entry; there must be one. */
    void removeFirst() {
        lastMoves = 0;
        removeAt(firstLeaf(), 0);
    }

    /**
     * The lowest id above {@code afterId} among the entries with this deadline, or {@code none}. For a tree whose entries
     * all have kind 0.
     */
    public long idAbove(final long deadline, final long afterId, final long none) {
        if (afterId == Long.MAX_VALUE) {
            return none;
        }
        Node leaf = descend(deadline, afterId + 1, 0);
        int at = position(leaf, deadline, afterId + 1, 0);
        for (int level = depth - 1; at == leaf.n && level >= 0; level--) {
            if (taken[level] + 1 < path[level].n) { // the entry behind this leaf: the first one of the next subtree
                leaf = path[level].child[taken[level] + 1];
                while (leaf.child != null) {
                    leaf = leaf.child[0];
                }
                at = 0;
            }
        }
        return at < leaf.n && leaf.deadline[at] == deadline ? leaf.id[at] : none;
    }

    /** Append the ids of the entries whose deadline lies in {@code [from, to]} to {@code out}, in index order. */
    public void idsBetween(final long from, final long to, final LongArrayList out) {
        idsBetween(root, from, to, out);
    }

    private static void idsBetween(final Node node, final long from, final long to, final LongArrayList out) {
        if (node.child == null) {
            for (int i = position(node, from, Long.MIN_VALUE, Byte.MIN_VALUE); i < node.n && node.deadline[i] <= to; i++) {
                out.addLong(node.id[i]);
            }
            return;
        }
        final int first = childOf(node, from, Long.MIN_VALUE, Byte.MIN_VALUE);
        for (int i = first; i < node.n && (i == first || node.deadline[i] <= to); i++) {
            idsBetween(node.child[i], from, to, out);
        }
    }

    /** Visit every entry in index order without removing (state comparisons, diagnostics). */
    public void forEach(final DeadlineIndex.Handler handler) {
        forEach(root, handler);
    }

    private static void forEach(final Node node, final DeadlineIndex.Handler handler) {
        for (int i = 0; i < node.n; i++) {
            if (node.child != null) {
                forEach(node.child[i], handler);
            } else {
                handler.onDue(node.deadline[i], node.id[i], node.kind[i]);
            }
        }
    }

    public void clear() {
        root = acquire(true);
        depth = 0;
        size = 0;
    }

    /** Entries and children the last add, remove or pop moved within or between nodes (test hook). */
    public int lastMoves() {
        return lastMoves;
    }

    // ---------------------------------------------------------------- internals

    /** The leaf the entry belongs in; fills {@link #path} and {@link #taken}. */
    private Node descend(final long d, final long id, final int kind) {
        Node node = root;
        for (int level = 0; level < depth; level++) {
            path[level] = node;
            taken[level] = childOf(node, d, id, kind);
            node = node.child[taken[level]];
        }
        return node;
    }

    /** The last child whose lower bound is at or below the entry. */
    private static int childOf(final Node node, final long d, final long id, final int kind) {
        int lo = 1;
        int hi = node.n;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (compare(node, mid, d, id, kind) <= 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo - 1;
    }

    private Node firstLeaf() {
        Node node = root;
        for (int level = 0; level < depth; level++) {
            path[level] = node;
            taken[level] = 0;
            node = node.child[0];
        }
        return node;
    }

    /** The first slot of the leaf at or above the entry. */
    private static int position(final Node leaf, final long d, final long id, final int kind) {
        int lo = 0;
        int hi = leaf.n;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (compare(leaf, mid, d, id, kind) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static boolean holds(final Node leaf, final int at, final long d, final long id, final int kind) {
        return at < leaf.n && compare(leaf, at, d, id, kind) == 0;
    }

    /** Slot {@code i} against the entry, by (deadline, id, kind). */
    private static int compare(final Node node, final int i, final long d, final long id, final int kind) {
        int c = Long.compare(node.deadline[i], d);
        if (c == 0) {
            c = Long.compare(node.id[i], id);
        }
        return c != 0 ? c : Integer.compare(node.kind[i], kind);
    }

    /** Remove one entry of the leaf at the end of {@link #path}, then mend the way up: no empty node, no two small ones. */
    private void removeAt(final Node leaf, final int at) {
        size--;
        delete(leaf, at);
        Node node = leaf;
        for (int level = depth - 1; level >= 0; level--) {
            final Node parent = path[level];
            final int i = taken[level];
            if (node.n == 0) {
                delete(parent, i);
                release(node);
            } else if (i + 1 < parent.n && node.n + parent.child[i + 1].n <= nodeSize / 2) {
                merge(parent, i);
            } else if (i > 0 && parent.child[i - 1].n + node.n <= nodeSize / 2) {
                merge(parent, i - 1);
            } else {
                break;
            }
            node = parent;
        }
        while (depth > 0 && root.n == 1) {
            final Node top = root;
            root = top.child[0];
            depth--;
            release(top);
        }
    }

    /** Append child {@code i + 1} of {@code parent} to child {@code i}. */
    private void merge(final Node parent, final int i) {
        final Node left = parent.child[i];
        final Node right = parent.child[i + 1];
        final int join = left.n;
        move(right, 0, left, join, right.n);
        if (left.child != null) { // the first child of an inner node has its lower bound one level up
            left.deadline[join] = parent.deadline[i + 1];
            left.id[join] = parent.id[i + 1];
            left.kind[join] = parent.kind[i + 1];
        }
        delete(parent, i + 1);
        release(right);
    }

    private void insert(final Node node, final int at, final long d, final long id, final byte kind, final Node child) {
        move(node, at, node, at + 1, node.n - at);
        node.n++;
        node.deadline[at] = d;
        node.id[at] = id;
        node.kind[at] = kind;
        if (child != null) {
            node.child[at] = child;
        }
    }

    private void delete(final Node node, final int at) {
        final int n = node.n;
        move(node, at + 1, node, at, n - at - 1);
        node.n = n - 1;
        clearChildren(node, n - 1, n);
    }

    /** Copy {@code count} slots; the target's {@code n} grows when they land behind its last one. */
    private void move(final Node from, final int start, final Node to, final int at, final int count) {
        System.arraycopy(from.deadline, start, to.deadline, at, count);
        System.arraycopy(from.id, start, to.id, at, count);
        System.arraycopy(from.kind, start, to.kind, at, count);
        if (from.child != null) {
            System.arraycopy(from.child, start, to.child, at, count);
        }
        if (from != to) {
            to.n = at + count;
        }
        lastMoves += count;
    }

    private static void clearChildren(final Node node, final int from, final int to) {
        if (node.child != null) {
            Arrays.fill(node.child, from, to, null);
        }
    }

    private Node acquire(final boolean leaf) {
        final Node free = leaf ? freeLeaves : freeInner;
        if (free == null) {
            return new Node(nodeSize, leaf);
        }
        if (leaf) {
            freeLeaves = free.nextFree;
        } else {
            freeInner = free.nextFree;
        }
        free.nextFree = null;
        return free;
    }

    private void release(final Node node) {
        clearChildren(node, 0, node.n);
        node.n = 0;
        if (node.child == null) {
            node.nextFree = freeLeaves;
            freeLeaves = node;
        } else {
            node.nextFree = freeInner;
            freeInner = node;
        }
    }
}
