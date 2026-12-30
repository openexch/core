// SPDX-License-Identifier: Apache-2.0
package io.aeron.archive;

import org.agrona.concurrent.SystemEpochClock;

import java.io.File;

/** Entries of ended recordings in the catalog of a stopped archive, as a member has after years of starts. */
public final class ManyRecordings {

    private ManyRecordings() {
    }

    public static void add(final File archiveDir, final int count, final int segmentLength, final int streamId) {
        try (Catalog catalog = new Catalog(archiveDir, SystemEpochClock.INSTANCE, 512L * count + (1 << 20), true, null,
                null)) {
            for (int i = 0; i < count; i++) {
                catalog.addNewRecording(0, 0, 1, 2, 0, segmentLength, 64 * 1024, 1408, i, streamId, "aeron:ipc",
                        "aeron:ipc?alias=ended", "aeron:ipc");
            }
        }
    }
}
