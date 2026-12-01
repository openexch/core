// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import org.junit.After;
import org.junit.Test;

import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The four archive durability settings of the profile, read by the production member process
 * ({@code com.openexchange.core.Main}): {@code ARCHIVE_FILE_SYNC_LEVEL}, {@code ARCHIVE_HOST_RESTART_VERIFY},
 * {@code ARCHIVE_HOST_RESTART_MIN_SEGMENTS} and {@code ARCHIVE_EVIDENCE_MAX_BYTES}. None has a default: a missing,
 * empty or malformed value, or an Aeron sync property that contradicts the level, stops the member with exit 78 and
 * one {@code [ARCHIVE-TAIL] REFUSED} line naming the key, before any Aeron component and before any archive file is
 * written; on an embedded and on an external driver. A valid level reaches the member archive and the consensus
 * module: the member boots, and its post-launch check would stop it if either did not carry the level.
 */
public class CoreArchiveDurabilityBootTest {

    private static final String LEVEL = "ARCHIVE_FILE_SYNC_LEVEL";
    private static final String VERIFY = "ARCHIVE_HOST_RESTART_VERIFY";
    private static final String MIN_SEGMENTS = "ARCHIVE_HOST_RESTART_MIN_SEGMENTS";
    private static final String EVIDENCE = "ARCHIVE_EVIDENCE_MAX_BYTES";

    private final ShadowRestoreExternalDriverProcessTest procs = new ShadowRestoreExternalDriverProcessTest();
    private int port = 25_500;

    @After
    public void cleanUp() throws Exception {
        procs.cleanUp();
    }

    /** The profile's four values, {@code overrides} applied (null removes a key). */
    private static Map<String, String> env(final Map<String, String> overrides) {
        final Map<String, String> env = new HashMap<>();
        env.put("SNAPSHOT_MODE", "off");
        env.put(LEVEL, "0");
        env.put(VERIFY, "recent");
        env.put(MIN_SEGMENTS, "2");
        env.put(EVIDENCE, "268435456");
        env.putAll(overrides);
        return env;
    }

    private static Map<String, String> one(final String key, final String value) {
        final Map<String, String> m = new HashMap<>();
        m.put(key, value);
        return m;
    }

    private Node node(final String name, final boolean embedded) throws Exception {
        port += 20;
        return procs.new Node(name + (embedded ? "-embedded-" : "-external-"), port, 0, 1, embedded);
    }

    private void assertRefused(final boolean embedded, final Map<String, String> overrides, final List<String> jvmArgs,
                               final String reason, final String key) throws Exception {
        final Node n = node("archive-durability", embedded);
        n.startEngine(env(overrides), jvmArgs);
        final String what = (embedded ? "embedded " : "external ") + overrides + " " + jvmArgs;
        assertTrue(what + ": exited", n.engine.waitFor(60, TimeUnit.SECONDS));
        final String log = n.log();
        assertEquals(what + " exit: " + log, 78, n.engine.exitValue());
        assertTrue(what + " names the reason and the key: " + log,
                log.contains("[ARCHIVE-TAIL] REFUSED reason=" + reason) && log.contains("key=" + key));
        assertFalse(what + " refused before any Aeron component: " + log, log.contains("Core node 0 starting"));
        assertFalse(what + " no archive file written", Files.exists(n.base.resolve("state")
                .resolve(ClusterConfig.ARCHIVE_SUB_DIR).resolve("oe-archive-format")));
    }

    @Test(timeout = 900_000)
    public void everyMissingOrMalformedSettingRefusesTheStartNamingTheKey() throws Exception {
        assertRefused(true, one(LEVEL, null), List.of(), "ARCHIVE_SETTING_MISSING", LEVEL);
        for (final String bad : new String[]{"", "3", "-1", "01", " 1"}) {
            assertRefused(true, one(LEVEL, bad), List.of(), "ARCHIVE_SETTING_INVALID", LEVEL);
        }
        assertRefused(true, one(VERIFY, null), List.of(), "ARCHIVE_SETTING_MISSING", VERIFY);
        assertRefused(true, one(VERIFY, "Recent"), List.of(), "ARCHIVE_SETTING_INVALID", VERIFY);
        assertRefused(true, one(MIN_SEGMENTS, "0"), List.of(), "ARCHIVE_SETTING_INVALID", MIN_SEGMENTS);
        assertRefused(true, one(MIN_SEGMENTS, "1025"), List.of(), "ARCHIVE_SETTING_INVALID", MIN_SEGMENTS);
        assertRefused(true, one(EVIDENCE, ""), List.of(), "ARCHIVE_SETTING_INVALID", EVIDENCE);
        assertRefused(true, one(EVIDENCE, Long.toString((1L << 40) + 1)), List.of(), "ARCHIVE_SETTING_INVALID",
                EVIDENCE);
        // an Aeron property that contradicts the profile's level
        assertRefused(true, one(LEVEL, "1"), List.of("-Daeron.archive.file.sync.level=0"),
                "ARCHIVE_SETTING_CONFLICT", LEVEL);
        assertRefused(true, one(LEVEL, "0"), List.of("-Daeron.cluster.file.sync.level=2"),
                "ARCHIVE_SETTING_CONFLICT", LEVEL);
        // the external driver mode reads the same settings at the same point
        assertRefused(false, one(LEVEL, null), List.of(), "ARCHIVE_SETTING_MISSING", LEVEL);
        assertRefused(false, one(LEVEL, "01"), List.of(), "ARCHIVE_SETTING_INVALID", LEVEL);
    }

    /**
     * A valid level boots: the member archive prepared at that level, then the member is ready, which it is only after
     * its post-launch check found the archive and the consensus module at that level.
     */
    private void assertBootsAt(final boolean embedded, final String level) throws Exception {
        final Node n = node("archive-durability-ok", embedded);
        if (!embedded) {
            n.startDriver();
        }
        n.startEngine(env(one(LEVEL, level)), List.of());
        n.awaitReady(120_000);
        final String log = n.log();
        final String mode = embedded ? "embedded" : "external";
        assertTrue(mode + " member archive prepared at " + level + ": " + log, containsLine(log, "archive=core dir=",
                "effective_sync_level=" + level + " file_sync_level=" + level + " "));
        assertTrue(mode + " marker written in the member archive", Files.exists(n.base.resolve("state")
                .resolve(ClusterConfig.ARCHIVE_SUB_DIR).resolve("oe-archive-format")));
        final String[] metrics = ArchiveFiles.get(n.probePort, "/metrics");
        assertEquals("200", metrics[0]);
        assertEquals(mode + " loss gauge: " + metrics[1], Long.valueOf(0),
                ArchiveFiles.series(metrics[1], "core_archive_host_restart_loss_unacked{archive=\"core\"}"));
        assertEquals(mode + " repairs", Long.valueOf(0),
                ArchiveFiles.series(metrics[1], "core_archive_tail_repairs_total{archive=\"core\"}"));
        n.engine.destroyForcibly();
        n.engine.waitFor(20, TimeUnit.SECONDS);
    }

    private static boolean containsLine(final String log, final String marker, final String text) {
        for (final String line : log.split("\n")) {
            if (line.contains(marker) && line.contains(" prepared ") && line.contains(text)) {
                return true;
            }
        }
        return false;
    }

    @Test(timeout = 900_000)
    public void aValidLevelReachesTheArchiveAndTheConsensusModuleInBothDriverModes() throws Exception {
        assertBootsAt(true, "1");
        assertBootsAt(false, "0");
        assertBootsAt(true, "2");
    }
}
