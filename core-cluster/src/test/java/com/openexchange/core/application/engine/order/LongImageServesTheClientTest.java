// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.LongWork;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.function.Supplier;

import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * Writing and reading an image serves the service's Aeron client inside every section that grows with the exchange. A
 * section that does not would keep the client waiting for as long as it takes, and the driver would drop the member.
 */
public class LongImageServesTheClientTest {

    private static final int USERS = 3_072;
    /** Accounts, live orders, user risk rows and requests, a call for each 1,024. */
    private static final int CALLS = 4 * USERS / 1_024;

    private static byte[] encode(final CoreEngine e) {
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final byte[] bytes = new byte[BalanceSnapshotCodec.serialize(e, image)];
        image.getBytes(0, bytes);
        return bytes;
    }

    private static CoreEngine decode(final byte[] image) {
        final CoreEngine e = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        e.setEventSink(new RecordingCoreSink());
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, e);
        e.verifyRestoredInvariants();
        return e;
    }

    private static <T> T served(final int[] calls, final Supplier<T> work) {
        final Object[] result = {null};
        LongWork.serving(() -> calls[0]++, () -> result[0] = work.get());
        @SuppressWarnings("unchecked") final T t = (T) result[0];
        return t;
    }

    @Test
    public void everyLargeSectionServesTheClientAndTheBytesStayTheSame() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, BTC, ONE);
        r.tick(1, 100 * ONE, 101 * ONE, 1);
        for (int u = 1; u <= USERS; u++) {
            r.deposit(u, USD, 1_000 * ONE);
            r.create(r.limit(u, 1, 0, 99 * ONE, ONE));
        }
        final CoreEngine engine = r.engine;
        assertEquals("live orders", USERS, engine.orders().orders().size());
        assertEquals("requests", USERS, engine.orders().requests().size());
        assertEquals("users", USERS, engine.orders().userCount());

        final byte[] plain = encode(engine);
        final int[] written = {0};
        assertArrayEquals(plain, served(written, () -> encode(engine)));
        assertEquals("writing", CALLS, written[0]);

        final int[] read = {0};
        final CoreEngine restored = served(read, () -> decode(plain));
        assertEquals("reading, and before each of the two passes after it", CALLS + 2, read[0]);
        assertArrayEquals(plain, encode(restored));
        assertArrayEquals(plain, encode(decode(plain)));
    }
}
