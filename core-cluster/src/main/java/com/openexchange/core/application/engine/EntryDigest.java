// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

/**
 * The digest of one journal entry with a fixed list of fields: the fields are collected first, then mixed in one loop.
 * The value is the same as nested {@link CoreEngine#digest} calls in the same order (pinned by DigestVectorTest).
 *
 * <p>Why the fields go through an array: one mixing step reads its running value twice, three times over. Written as
 * nested calls, the steps inline into one long expression, and when one of the fields is also an array index (the market
 * id), HotSpot's C2 follows every path from the index through that expression to look for a memory access. The paths
 * double with every shift, so the compile of the trade apply did not end and kept a core busy. The array and the loop
 * end that search at the store. Reused, so no allocation; one instance per engine, used on its thread only.</p>
 */
public final class EntryDigest {

    /** The widest entry is the command outcome (27 fields). */
    private static final int MAX_FIELDS = 32;

    private final long[] fields = new long[MAX_FIELDS];
    private int count;

    EntryDigest begin() {
        count = 0;
        return this;
    }

    EntryDigest add(final long field) {
        fields[count++] = field;
        return this;
    }

    /** The digest of the collected fields, started from the entry's template key. */
    long over(final long key) {
        final long[] f = fields;
        final int n = count;
        long h = key;
        for (int i = 0; i < n; i++) {
            h = CoreEngine.digest(h, f[i]);
        }
        return h;
    }
}
