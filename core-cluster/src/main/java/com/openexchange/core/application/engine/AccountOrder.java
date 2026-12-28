// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.domain.Account;

import java.util.Arrays;
import java.util.function.Consumer;

/**
 * The accounts in ascending {@code userId}, kept in order as they are created: a sorted list of blocks of at most
 * {@link #BLOCK} accounts. A new account moves entries of one block only; a full block is split in two. The list itself
 * has one reference per block, so for a million users it is a few thousand entries.
 *
 * <p>The order depends on the ids alone. Where the blocks begin depends on history and is never visible: a member that
 * restored a snapshot has other blocks and the same order. The snapshot lists accounts in this order, so a restore only
 * ever adds at the end, which moves nothing and leaves full blocks.</p>
 *
 * <p>Accounts are never removed. Service thread only.</p>
 */
final class AccountOrder {

    static final int BLOCK = 1024;

    static final class Block {
        final Account[] accounts = new Account[BLOCK];
        /** {@code accounts[i].slot()}: a changed-since read looks at every user, and at most accounts only here. */
        final int[] slots = new int[BLOCK];
        int size;
    }

    private Block[] blocks = {new Block()};
    private int count = 1;

    int blocks() {
        return count;
    }

    Block block(final int index) {
        return blocks[index];
    }

    /** Add an account whose user is not in the list. */
    void add(final Account a) {
        final long userId = a.userId();
        int at = blockOf(userId);
        Block b = blocks[at];
        int i = firstAbove(b, userId);
        if (b.size == BLOCK) {
            final Block next = new Block();
            if (i == BLOCK && at == count - 1) {
                i = 0; // past the end of the list: the full block stays full
                insert(next, at + 1);
                b = next;
            } else {
                final int half = BLOCK / 2;
                System.arraycopy(b.accounts, half, next.accounts, 0, half);
                System.arraycopy(b.slots, half, next.slots, 0, half);
                Arrays.fill(b.accounts, half, BLOCK, null);
                b.size = half;
                next.size = half;
                insert(next, at + 1);
                if (i > half) {
                    b = next;
                    i -= half;
                }
            }
        }
        System.arraycopy(b.accounts, i, b.accounts, i + 1, b.size - i);
        System.arraycopy(b.slots, i, b.slots, i + 1, b.size - i);
        b.accounts[i] = a;
        b.slots[i] = a.slot();
        b.size++;
    }

    private void insert(final Block block, final int at) {
        if (count == blocks.length) {
            blocks = Arrays.copyOf(blocks, 2 * count);
        }
        System.arraycopy(blocks, at, blocks, at + 1, count - at);
        blocks[at] = block;
        count++;
    }

    /** The only block that can hold {@code userId}: the last one that begins at or below it, else the first. */
    int blockOf(final long userId) {
        int low = 0;
        int high = count - 1;
        while (low < high) {
            final int mid = (low + high + 1) >>> 1;
            if (blocks[mid].accounts[0].userId() <= userId) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        return low;
    }

    /** The index in {@code b} of its first account with a userId above {@code userId}; {@code b.size} when it has none. */
    static int firstAbove(final Block b, final long userId) {
        int low = 0;
        int high = b.size;
        while (low < high) {
            final int mid = (low + high) >>> 1;
            if (b.accounts[mid].userId() <= userId) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    }

    /** Visit every account; the visitor must not create one. */
    void forEach(final Consumer<Account> visitor) {
        for (int at = 0; at < count; at++) {
            final Block b = blocks[at];
            for (int i = 0; i < b.size; i++) {
                visitor.accept(b.accounts[i]);
            }
        }
    }
}
