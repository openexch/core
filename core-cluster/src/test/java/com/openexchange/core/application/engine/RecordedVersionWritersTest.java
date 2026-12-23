// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.config.BehaviourTable;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;

/** Every frame is written by the writer of the recorded behaviour's version, whatever build writes it. */
public class RecordedVersionWritersTest {

    private static final long NOW = 1_700_000_000_000_000L;

    private final Map<Integer, RecordingCoreSink> egress = new HashMap<>();

    private CoreEngine nextBuild() {
        final CoreEngine e = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        TestBuilds.standIn(e, TestBuilds.NEXT_WIRE);
        e.setEventSinks(version -> egress.computeIfAbsent(version, v -> new RecordingCoreSink()));
        return e;
    }

    private int written(final int version) {
        final RecordingCoreSink s = egress.get(version);
        return s == null ? 0 : s.events().size();
    }

    @Test
    public void aNewerBuildWritesTheRecordedBehavioursVersionUntilTheSwitch() {
        final CoreEngine e = nextBuild();
        e.applyCoreConfig(V3Genesis.config(4, 5), NOW);
        final int newest = written(15);
        final int recorded = written(14);
        assertEquals("the genesis is answered in the version it records", 0, newest);
        assertEquals(true, recorded > 0);

        final CoreEngine restored = nextBuild();
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        BalanceSnapshotCodec.deserialize(image, 0, BalanceSnapshotCodec.serialize(e, image, 0), restored);
        restored.applyCoreConfig(V3Genesis.config(3, 5), NOW); // STALE
        assertEquals("a restored member writes it too", recorded + 1, written(14));
        assertEquals(0, written(15));

        final var toSix = V3Genesis.config(5, 6);
        toSix.maxWireVersion = 15;
        e.applyCoreConfig(toSix, NOW);
        assertEquals("nothing of the switch in the old version", recorded + 1, written(14));
        final CoreEngineEvent.AdminAck ack = (CoreEngineEvent.AdminAck) egress.get(15).events().get(0);
        assertEquals("its ack is the first frame of the new one", AdminResult.ACCEPTED, ack.result());
    }

    @Test
    public void beforeAConfigTheNewestVersionIsWritten() {
        final CoreEngine e = nextBuild();
        e.applyCoreConfig(V3Genesis.config(0, 5), NOW); // refused: no version 0
        assertEquals(1, written(15));
        assertEquals(0, written(14));
    }

    @Test
    public void everyRowOfThisBuildHasAWriterAndNoOtherVersionDoes() {
        final var writers = CoreEventPublisher.writers(null, () -> false);
        for (final BehaviourTable.Row row : BehaviourTable.CURRENT.rows()) {
            assertNotNull(writers.apply(row.moneyEgress()));
            assertEquals(com.openexchange.core.infrastructure.journal.OrderJournal.VERSION, row.orderJournal());
            assertEquals(com.openexchange.core.infrastructure.journal.MoneyJournal.VERSION, row.moneyJournal());
        }
        for (final int other : new int[] {13, 15}) {
            assertThrows(IllegalStateException.class, () -> writers.apply(other));
        }
    }
}
