// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;

import java.io.File;

/**
 * Boot guard: this engine never accepts or replicates standby snapshots. Aeron 1.53 replicates
 * and promotes STANDBY_SNAPSHOT recording-log entries at CM start without consulting
 * {@code acceptStandbySnapshots}, so the guard refuses to boot when
 * <ol>
 * <li>the consensus-module context (G-A1) or the system property
 *     {@code aeron.cluster.accept.standby.snapshots} (G-A2) enables acceptance;</li>
 * <li>the cluster dir is unset (G-R0), or its {@code recording.log} cannot be read (G-R2);</li>
 * <li>any STANDBY_SNAPSHOT entry exists, valid or invalidated, that is not exactly this member's peer seed (G-R3):
 *     the kit's {@link com.openexchange.cluster.SeedFromPeer#checkBoot} admits the entries a seed write put there for
 *     this member and cluster (PENDING) or an applied seed whose snapshot is local (APPLIED), and nothing else.</li>
 * </ol>
 * An absent {@code recording.log} is genesis and passes (G-R1). The guard only reads the cluster directory.
 */
public final class StandbySnapshotBootGuard {

    static final String PREFIX = "CORE BOOT GUARD: ";
    static final String ACCEPT_PROPERTY = "aeron.cluster.accept.standby.snapshots";

    /**
     * Boot refused; the node must not launch any Aeron component. A refused setting ({@link #setting}) exits 78, which
     * the units never restart; a refusal over what is on disk or running exits 1.
     */
    public static final class Refused extends IllegalStateException {
        private static final long serialVersionUID = 1L;
        private final int exitCode;

        Refused(final String message) {
            super(PREFIX + message);
            this.exitCode = com.openexchange.cluster.EngineLifecycle.EXIT_FATAL;
        }

        Refused(final String message, final Throwable cause) {
            this(message, cause, com.openexchange.cluster.EngineLifecycle.EXIT_FATAL);
        }

        private Refused(final String message, final Throwable cause, final int exitCode) {
            super(PREFIX + message, cause);
            this.exitCode = exitCode;
        }

        /** A refused setting: exit 78. */
        static Refused setting(final String message, final Throwable cause) {
            return new Refused(message, cause, com.openexchange.cluster.EngineLifecycle.EXIT_CONFIG);
        }

        public int exitCode() {
            return exitCode;
        }
    }

    private StandbySnapshotBootGuard() {
    }

    public static void enforce(final ConsensusModule.Context ctx) {
        try {
            check(ctx);
        } catch (final Refused refused) {
            System.err.println(refused.getMessage());
            throw refused;
        }
    }

    private static void check(final ConsensusModule.Context ctx) {
        if (ctx.acceptStandbySnapshots()) {
            throw new Refused("consensus module context has acceptStandbySnapshots=true");
        }
        if (Boolean.getBoolean(ACCEPT_PROPERTY)) {
            // a setting, not the state of the cluster directory: exit 78
            throw Refused.setting("system property " + ACCEPT_PROPERTY + " is true; this engine never accepts"
                    + " standby snapshots (unset it)", null);
        }
        final File clusterDir = ctx.clusterDir();
        if (clusterDir == null) {
            throw new Refused("consensus module clusterDir is not set");
        }
        final com.openexchange.cluster.SeedFromPeer.BootState seed;
        try {
            seed = com.openexchange.cluster.SeedFromPeer.checkBoot(clusterDir, ctx.clusterMemberId(), ctx.clusterId());
        } catch (final com.openexchange.cluster.SeedFromPeer.Refused refused) {
            throw new Refused(refused.getMessage() + " (restore the cluster dir from a peer seed or a clean genesis)",
                    refused);
        } catch (final RuntimeException ex) {
            throw new Refused("cannot read " + new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME) + ": " + ex,
                    ex);
        }
        if (seed != com.openexchange.cluster.SeedFromPeer.BootState.NONE) {
            System.out.println("[BOOT-GUARD] peer seed " + seed + " acceptStandbySnapshots=false clusterDir="
                    + clusterDir);
            return;
        }
        System.out.println("[BOOT-GUARD] standby=0 acceptStandbySnapshots=false clusterDir=" + clusterDir);
    }
}
