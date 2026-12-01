// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

/**
 * With record checksums on (every archive the members launch passes the kit's archive boot), the data frames of the
 * log recording are byte-identical on all three members up to the position all three applied: the checksum is
 * written by each archive from the same bytes, so it never makes the members' logs differ. A guard, not a red test:
 * the bytes were equal before checksums too.
 */
public class ArchiveBytesAcrossMembersTest {

    @Test(timeout = 900_000)
    public void theLogBytesAreEqualOnEveryMemberWithRecordChecksums() throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("archive-bytes-", 25_000, true)) {
            rig.start();
            rig.load(3_000);
            final long applied = rig.awaitVictimCaughtUp();
            assertTrue("the members applied a log: " + applied, applied > 2L * ArchiveRestartRig.TERM);
            for (int i = 0; i < 3; i++) {
                assertTrue("member " + i + " runs with record checksums: " + rig.nodes.get(i).log(),
                        rig.nodes.get(i).log().contains("[ARCHIVE-TAIL] archive=core dir="));
            }
            ArchiveRestartRig.assertLogBytesEqual(rig.nodes.get(0), rig.nodes.get(1), applied);
            ArchiveRestartRig.assertLogBytesEqual(rig.nodes.get(0), rig.nodes.get(2), applied);
        }
    }
}
