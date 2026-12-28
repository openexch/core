// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.time;

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** The deadline index against the TreeSet version, and the two limits of one sweep. */
public class DeadlineIndexModelTest {

    private static String entry(final long d, final long id, final int k) {
        return d + ":" + id + ":" + k;
    }

    /** Like one sorted set as long as no limit is reached; only the kinds without a limit go first and the replace windows last. */
    @Test
    public void belowTheLimitsTheOrderIsThatOfOneIndex() {
        for (long seed = 1; seed <= 20; seed++) {
            final Random random = new Random(seed);
            final TreeSetDeadlineIndex old = new TreeSetDeadlineIndex();
            final DeadlineIndex index = new DeadlineIndex();
            long now = 1;
            for (int i = 0; i < 4_000; i++) {
                for (int j = random.nextInt(60); j > 0; j--) {
                    final int kind = 1 + random.nextInt(5);
                    final long d = kind == DeadlineIndex.KIND_HELD ? 0 : now + random.nextInt(50);
                    final long id = random.nextInt(40);
                    if (random.nextInt(4) == 0) {
                        assertEquals(old.remove(d, id, kind), index.remove(d, id, kind));
                    } else {
                        old.add(d, id, kind);
                        index.add(d, id, kind);
                    }
                }
                if (random.nextInt(20) == 0) { // the requests get more time: every one of them, none of the others
                    final long longer = random.nextInt(60);
                    old.keepRequests(longer);
                    index.keepRequests(longer);
                }
                now += random.nextInt(4);
                assertEquals(old.size(), index.size());
                assertEquals(old.firstDeadline(), index.firstDeadline());
                final List<String> x = new ArrayList<>();
                final List<String> y = new ArrayList<>();
                if (i % 50 == 0) {
                    old.forEach((d, id, k) -> x.add(entry(d, id, k)));
                    index.forEach((d, id, k) -> y.add(entry(d, id, k)));
                    assertEquals(x, y);
                    x.clear();
                    y.clear();
                }
                final List<String> first = new ArrayList<>();
                final List<String> replaces = new ArrayList<>();
                assertEquals(old.popDue(now, (d, id, k) -> (k == DeadlineIndex.KIND_REPLACE ? replaces
                                : k == DeadlineIndex.KIND_HELD || k == DeadlineIndex.KIND_NO_MATCHING ? first : x).add(entry(d, id, k))),
                        index.popDue(now, (d, id, k) -> y.add(entry(d, id, k))));
                first.addAll(x);
                first.addAll(replaces);
                assertEquals(first, y);
            }
        }
    }

    /** A backlog of both: every sweep takes the oldest of each, up to its limit, and nothing is lost or twice. */
    @Test
    public void aBacklogLeavesInOrderAndNeitherSideWaitsForTheOther() {
        final TreeSetDeadlineIndex oldRequests = new TreeSetDeadlineIndex();
        final TreeSetDeadlineIndex oldOrders = new TreeSetDeadlineIndex();
        final TreeSetDeadlineIndex oldReplaces = new TreeSetDeadlineIndex();
        final DeadlineIndex index = new DeadlineIndex();
        final Random random = new Random(1);
        for (int i = 0; i < 20_000; i++) { // the orders are due after every request
            index.add(i, i, DeadlineIndex.KIND_REQUEST_TTL);
            oldRequests.add(i, i, DeadlineIndex.KIND_REQUEST_TTL);
            if (i % 10 == 0) {
                final long d = 20_000 + random.nextInt(500);
                final boolean gtd = random.nextBoolean();
                index.add(d, i, gtd ? DeadlineIndex.KIND_GTD : DeadlineIndex.KIND_REPLACE);
                (gtd ? oldOrders : oldReplaces).add(d, i, gtd ? DeadlineIndex.KIND_GTD : DeadlineIndex.KIND_REPLACE);
            }
        }
        final List<String> want = new ArrayList<>();
        final List<String> requests = new ArrayList<>();
        final List<String> orders = new ArrayList<>();
        int sweeps = 0;
        while (!index.isEmpty()) {
            if (sweeps == 3) { // more time for what is left, and still due
                index.keepRequests(5_000);
                oldRequests.popDue(3L * DeadlineIndex.MOST_REQUESTS - 1, (d, id, k) -> want.add(entry(d, id, k)));
                oldRequests.keepRequests(5_000);
            }
            final int requestsBefore = requests.size();
            final int ordersBefore = orders.size();
            index.popDue(30_000, (d, id, k) -> (k == DeadlineIndex.KIND_REQUEST_TTL ? requests : orders).add(entry(d, id, k)));
            assertEquals(Math.min(DeadlineIndex.MOST_REQUESTS, 20_000 - requestsBefore), requests.size() - requestsBefore);
            assertEquals(Math.min(DeadlineIndex.MOST_ORDERS, 2_000 - ordersBefore), orders.size() - ordersBefore);
            sweeps++;
        }
        assertEquals(20_000 / DeadlineIndex.MOST_REQUESTS + 1, sweeps);
        oldRequests.popDue(Long.MAX_VALUE, (d, id, k) -> want.add(entry(d, id, k)));
        assertEquals(want, requests);
        want.clear();
        oldOrders.popDue(Long.MAX_VALUE, (d, id, k) -> want.add(entry(d, id, k)));
        oldReplaces.popDue(Long.MAX_VALUE, (d, id, k) -> want.add(entry(d, id, k))); // every GTD order before the first replace
        assertEquals(want, orders);
    }

    /** Behind every due request and more orders than one sweep takes: what is neither goes in the first sweep, and first. */
    @Test
    public void aKindWithoutALimitNeverWaits() {
        final DeadlineIndex index = new DeadlineIndex();
        final int requests = 9_000_000;
        for (int i = 0; i < requests; i++) {
            index.add(i, i, DeadlineIndex.KIND_REQUEST_TTL);
        }
        final int orders = 10 * DeadlineIndex.MOST_ORDERS;
        for (int i = 0; i < orders; i++) {
            index.add(1, i, DeadlineIndex.KIND_GTD);
        }
        final int gate = DeadlineIndex.KIND_NO_MATCHING;
        final List<String> want = new ArrayList<>();
        for (int market = 1; market <= 3 * DeadlineIndex.MOST_ORDERS; market++) { // more than either limit in all
            index.add(0, market, DeadlineIndex.KIND_HELD);
            want.add(entry(0, market, DeadlineIndex.KIND_HELD));
        }
        index.add(requests, 0, gate); // due last of all
        want.add(entry(requests, 0, gate));
        index.add(requests + 1, 0, gate); // not due
        final int[] popped = new int[DeadlineIndex.KIND_NO_MATCHING + 1];
        final List<String> first = new ArrayList<>();
        final int all = want.size() + DeadlineIndex.MOST_REQUESTS + DeadlineIndex.MOST_ORDERS;
        assertEquals(all, index.popDue(requests, (d, id, k) -> {
            popped[k]++;
            if (first.size() < want.size()) {
                first.add(entry(d, id, k));
            }
        }));
        assertEquals(want, first);
        assertEquals(DeadlineIndex.MOST_REQUESTS, popped[DeadlineIndex.KIND_REQUEST_TTL]);
        assertEquals(DeadlineIndex.MOST_ORDERS, popped[DeadlineIndex.KIND_GTD]);
        assertEquals(requests + orders + want.size() + 1 - all, index.size());
        // and a GTD order with n order deadlines before it goes in sweep n / 128 + 1, whatever the requests do
        int sweeps = 1;
        final boolean[] last = {false};
        while (!last[0]) {
            index.popDue(requests, (d, id, k) -> last[0] |= k == DeadlineIndex.KIND_GTD && id == orders - 1);
            sweeps++;
        }
        assertEquals((orders - 1) / DeadlineIndex.MOST_ORDERS + 1, sweeps);
        assertTrue("requests are still due", index.firstDeadline() < requests);
    }

    /** A handler that adds a due entry sees it in the same pass, and the pass still ends. */
    @Test
    public void anEntryThatComesBackDueEndsAtTheLimit() {
        final DeadlineIndex index = new DeadlineIndex();
        index.add(1, 1, DeadlineIndex.KIND_REPLACE);
        assertEquals(DeadlineIndex.MOST_ORDERS, index.popDue(Long.MAX_VALUE, (d, id, k) -> index.add(d + 1, id, k)));
        assertEquals(1 + DeadlineIndex.MOST_ORDERS, index.firstDeadline());
        assertFalse(index.isEmpty());
        assertTrue(index.remove(1 + DeadlineIndex.MOST_ORDERS, 1, DeadlineIndex.KIND_REPLACE));
    }
}
