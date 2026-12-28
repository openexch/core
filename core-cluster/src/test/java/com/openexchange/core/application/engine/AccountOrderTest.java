// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.order.AccountTable;
import com.openexchange.core.domain.Account;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/** The sorted block list and the account table against a tree set, for the insert orders that split blocks differently. */
public class AccountOrderTest {

    private static final int USERS = 10_000;

    private static AccountOrder ordered(final List<Long> ids) {
        final AccountOrder order = new AccountOrder();
        final AccountTable table = new AccountTable();
        final TreeSet<Long> model = new TreeSet<>();
        final Random random = new Random(3);
        for (int n = 0; n < ids.size(); n++) {
            final long id = ids.get(n);
            assertNull(table.get(id));
            final Account a = new Account(id);
            order.add(a);
            table.add(a);
            model.add(id);
            assertSame(a, table.get(id));
            if (n % 997 == 0 || n == ids.size() - 1) {
                check(order, model, random);
            }
        }
        assertEquals(ids.size(), table.size());
        for (final long id : ids) {
            assertEquals(id, table.get(id).userId());
        }
        final List<Long> added = new ArrayList<>();
        table.forEach(a -> added.add(a.userId()));
        assertEquals(ids, added);
        return order;
    }

    private static void check(final AccountOrder order, final TreeSet<Long> model, final Random random) {
        final List<Long> walked = new ArrayList<>();
        order.forEach(a -> walked.add(a.userId()));
        assertEquals(List.copyOf(model), walked);
        for (int at = 0; at < order.blocks(); at++) {
            final AccountOrder.Block b = order.block(at);
            assertTrue("block " + at + " holds " + b.size, b.size > 0 && b.size <= AccountOrder.BLOCK);
            for (int i = 0; i < AccountOrder.BLOCK; i++) {
                if (i < b.size) {
                    assertEquals(b.accounts[i].slot(), b.slots[i]);
                } else {
                    assertNull("a moved account is not kept twice", b.accounts[i]);
                }
            }
        }
        for (int i = 0; i < 200; i++) {
            final long after = i == 0 ? 0 : i == 1 ? model.last() : i == 2 ? model.first() : random.nextLong(model.last() + 2);
            final int at = order.blockOf(after);
            final AccountOrder.Block b = order.block(at);
            final int first = AccountOrder.firstAbove(b, after);
            final Long next = first < b.size ? (Long) b.accounts[first].userId()
                    : at + 1 < order.blocks() ? (Long) order.block(at + 1).accounts[0].userId() : null;
            assertEquals("the first above " + after, model.higher(after), next);
        }
    }

    private static List<Long> ascending() {
        final List<Long> ids = new ArrayList<>();
        for (long i = 1; i <= USERS; i++) {
            ids.add(i * 3);
        }
        return ids;
    }

    @Test
    public void everyInsertOrderGivesTheOrderOfTheIds() {
        for (int seed = 0; seed < 5; seed++) {
            final List<Long> ids = ascending();
            java.util.Collections.shuffle(ids, new Random(seed));
            ordered(ids);
        }
        final List<Long> down = ascending();
        java.util.Collections.reverse(down);
        ordered(down);
    }

    /** What a restore does: it only adds at the end, and every block but the last is full. */
    @Test
    public void idsThatRiseFillTheirBlocks() {
        final AccountOrder order = ordered(ascending());
        assertEquals((USERS + AccountOrder.BLOCK - 1) / AccountOrder.BLOCK, order.blocks());
        for (int at = 0; at < order.blocks() - 1; at++) {
            assertEquals(AccountOrder.BLOCK, order.block(at).size);
        }
    }

    /** Into a full block, at each place around its middle and its ends. */
    @Test
    public void anInsertIntoAFullBlockLandsInItsPlace() {
        for (final int place : new int[] {0, 1, 511, 512, 513, 1023, 1024}) {
            final List<Long> ids = new ArrayList<>();
            for (long i = 1; i <= 2 * AccountOrder.BLOCK; i++) {
                ids.add(i * 2);
            }
            ids.add(2L * place + 1);
            ordered(ids);
        }
    }
}
