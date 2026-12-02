// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.commands.DepositCommand;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The cluster time unit byte of a snapshot image (layout v8, after the flags byte): the unit of every time field in the
 * image, written from the engine's bound unit. A restore into an engine bound to another unit, or into an engine with
 * no unit bound, is refused by name before any state is applied; a byte that is not a cluster time unit is refused by
 * name. Aeron's own snapshot marker covers only Aeron's snapshots; the shadow images, the replica's start image and
 * the bundle restores pass through this byte only.
 */
public class SnapshotUnitByteTest {

    private static final ClusterTime US = ClusterTime.of(TimeUnit.MICROSECONDS);
    private static final ClusterTime MS = ClusterTime.of(TimeUnit.MILLISECONDS);

    /** A genesis and one deposit on an engine of {@code time}: the payload (no envelope). */
    private static byte[] payload(final ClusterTime time) {
        final CoreEngine e = new CoreEngine(time);
        e.setEventSink(NoopCoreEventSink.INSTANCE);
        V3Genesis.boot(e, time.millis(1_700_000_000_000L));
        final DepositCommand d = new DepositCommand();
        d.setUserId(7);
        d.setAssetId(0);
        d.setAmount(100);
        e.applyCommand(CoreEngine.CMD_DEPOSIT, d, time.millis(1_700_000_001_000L));
        assertEquals(1, e.accountCount());
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer(4_096);
        final int n = BalanceSnapshotCodec.serialize(e, b);
        final byte[] out = new byte[n];
        b.getBytes(0, out);
        return out;
    }

    private static CoreEngine restore(final byte[] payload, final CoreEngine into) {
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(payload), 0, payload.length, into);
        return into;
    }

    @Test
    public void theByteIsTheBoundUnitOfTheEngineThatWroteTheImage() {
        assertEquals(BalanceSnapshotCodec.UNIT_MICROSECONDS, payload(US)[BalanceSnapshotCodec.UNIT_OFFSET]);
        assertEquals(BalanceSnapshotCodec.UNIT_MILLISECONDS, payload(MS)[BalanceSnapshotCodec.UNIT_OFFSET]);
        assertEquals(TimeUnit.MICROSECONDS, BalanceSnapshotCodec.payloadUnit(new UnsafeBuffer(payload(US)), 0,
                payload(US).length));
    }

    @Test
    public void anImageRestoresIntoAnEngineOfItsUnit() {
        assertEquals(1, restore(payload(US), new CoreEngine(US)).accountCount());
        assertEquals(1, restore(payload(MS), new CoreEngine(MS)).accountCount());
    }

    @Test
    public void anImageOfAnotherUnitIsRefusedByNameBeforeAnyStateIsApplied() {
        final CoreEngine ms = new CoreEngine(MS);
        final ClusterTimeUnitRefused e = assertThrows(ClusterTimeUnitRefused.class,
                () -> restore(payload(US), ms));
        assertEquals("[CLUSTER-TIME] snapshot image unit MICROSECONDS != bound MILLISECONDS", e.getMessage());
        assertEquals("nothing applied", 0, ms.accountCount());
        assertFalse("nothing applied", ms.configured());
        assertEquals(0L, ms.getLastLogTime());

        final CoreEngine us = new CoreEngine(US);
        assertEquals("[CLUSTER-TIME] snapshot image unit MILLISECONDS != bound MICROSECONDS",
                assertThrows(ClusterTimeUnitRefused.class, () -> restore(payload(MS), us))
                        .getMessage());
    }

    @Test
    public void anImageRestoredIntoAnEngineWithNoUnitBoundIsRefused() {
        final CoreEngine unbound = CoreEngine.unitFromTheLog();
        assertEquals("[CLUSTER-TIME] snapshot image unit MICROSECONDS restored before the cluster time unit was bound",
                assertThrows(ClusterTimeUnitRefused.class, () -> restore(payload(US), unbound))
                        .getMessage());
        assertEquals(0, unbound.accountCount());
    }

    @Test
    public void aByteThatIsNotAClusterTimeUnitIsRefusedByName() {
        for (final byte bad : new byte[]{0, 3, -1}) {
            final byte[] p = payload(US);
            p[BalanceSnapshotCodec.UNIT_OFFSET] = bad;
            final IllegalStateException e = assertThrows(IllegalStateException.class, () -> restore(p, new CoreEngine(US)));
            assertEquals("balance snapshot cluster time unit byte " + bad + " is not a cluster time unit (1"
                    + " MILLISECONDS, 2 MICROSECONDS)", e.getMessage());
        }
    }

    /** Through the applier and the kit envelope, as a member, the replica and a shadow restore read an image. */
    @Test
    public void theApplierRefusesASealedImageOfAnotherUnit() {
        final CoreEngine us = new CoreEngine(US);
        us.setEventSink(NoopCoreEventSink.INSTANCE);
        V3Genesis.boot(us, 1_700_000_000_000_000L);
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer(4_096);
        final int length = CoreLogApplier.encode(us, image, new SnapshotEnvelope());
        final CoreLogApplier ms = new CoreLogApplier(() -> { });
        ms.bindClusterTime(TimeUnit.MILLISECONDS, "test");
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> ms.restore(image, length));
        assertTrue(e.getMessage(), e instanceof ClusterTimeUnitRefused);
        assertFalse("nothing restored", ms.engine().configured());
        final CoreLogApplier same = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        same.restore(image, length);
        assertTrue("control: the same image restores at its unit", same.engine().configured());
    }
}
