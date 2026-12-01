// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.testkit.ClusterTimeLiteralScan;
import com.openexchange.cluster.testkit.ClusterTimeLiteralScan.Finding;
import com.openexchange.cluster.testkit.ClusterTimeLiteralScan.Rule;
import org.junit.Test;

import java.nio.file.Path;
import java.util.EnumSet;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The build fails when a duration is mixed into cluster time without {@code ClusterTime} anywhere in the repository's
 * main sources: every package of core-cluster (the replicated {@code application} and {@code domain}, the service and
 * its timers in {@code infrastructure/persistence}, the journal and feed agents, the replica), core-common, and the
 * modules that read cluster time off the wire (core-projector, core-bridge, core-loadgen). The whole trees are scanned
 * so a package is never left out by choice: the egress pressure throttle in the service compared a timer timestamp
 * with a millisecond constant and was outside the old package list. The scan is a regex over the sources (literals
 * that are multiples of 1000, {@code TimeUnit.} calls, {@code *_MS}-style constants next to a cluster-time name);
 * camelCase {@code *Ms} names are not caught, so those sites were converted by reading (the request TTL, the client
 * GTD instant). A wall-clock variable that shared a cluster-time name was renamed with its unit ({@code wallMs},
 * {@code giveUpWallMs}, {@code nowNs}, {@code deadlineNs}); the allowlist is empty. ScalingInvarianceCorpusTest is
 * the semantic backstop.
 */
public class CoreClusterTimeLiteralScanTest {

    private static final Path ALLOWLIST = Path.of("src", "test", "resources", "cluster-time-allowlist.txt");

    @Test
    public void theClusterModuleIsClean() {
        ClusterTimeLiteralScan.assertClean(Path.of("src", "main", "java"), List.of("com"), ALLOWLIST);
    }

    @Test
    public void theCommonModuleIsClean() {
        ClusterTimeLiteralScan.assertClean(Path.of("..", "core-common", "src", "main", "java"), List.of("com"),
                ALLOWLIST);
    }

    @Test
    public void theProjectorBridgeAndLoadgenModulesAreClean() {
        for (final String module : List.of("core-projector", "core-bridge", "core-loadgen")) {
            ClusterTimeLiteralScan.assertClean(Path.of("..", module, "src", "main", "java"), List.of("com"), ALLOWLIST);
        }
    }

    /** Control: the service's egress report, as it stood, is found by the wider scan (path and line). */
    @Test
    public void controlTheRawEgressReportThrottleIsReported() {
        final List<Finding> found = ClusterTimeLiteralScan.scanLines("CoreClusteredService.java",
                List.of("        if (nowMs - lastEgressReportMs < EGRESS_REPORT_INTERVAL_MS) {"),
                EnumSet.allOf(Rule.class));
        assertEquals(found.toString(), 1, found.size());
        assertEquals(Rule.UNIT_CONSTANT, found.get(0).rule());
    }

    /** Control: a raw duration added to cluster time is reported by path and line; the converted one is not. */
    @Test
    public void controlARawDurationIsReportedByPathAndLine() {
        final List<Finding> found = ClusterTimeLiteralScan.scan(Path.of("src", "test", "resources", "cluster-time-scan"),
                List.of("CoreScanFixture.java"), EnumSet.allOf(Rule.class));
        assertEquals(found.toString(), 1, found.size());
        assertEquals("CoreScanFixture.java", found.get(0).path());
        assertEquals(4, found.get(0).line());
        assertEquals(Rule.LITERAL, found.get(0).rule());
        assertTrue(found.get(0).toString(), found.get(0).toString().startsWith("CoreScanFixture.java:4 LITERAL"));
    }

    /** Control of the control: with the literal rule off the same fixture passes, so the finding above is the rule's. */
    @Test
    public void controlWithTheLiteralRuleOffTheFixturePasses() {
        final List<Finding> found = ClusterTimeLiteralScan.scan(Path.of("src", "test", "resources", "cluster-time-scan"),
                List.of("CoreScanFixture.java"), EnumSet.of(Rule.TIME_UNIT, Rule.UNIT_CONSTANT));
        assertEquals(List.of(), found);
    }
}
