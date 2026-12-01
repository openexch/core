// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.ArchiveBoot;
import com.openexchange.cluster.ArchiveDurability;
import com.openexchange.cluster.ArchiveLossAck;
import com.openexchange.cluster.ArchiveRole;
import com.openexchange.cluster.BuildInfo;
import com.openexchange.cluster.LogExtent;
import io.aeron.Aeron;
import io.aeron.CommonContext;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterMember;
import io.aeron.cluster.ConsensusModule;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * The archive boot of a core member: the member's archive (role {@code core}) passes the kit's {@link ArchiveBoot}
 * before any launch, in both driver modes. The money journal and the order journal record on this archive (no second
 * archive), so one boot covers the log, the snapshots and both journals. After a hard stop the archive then boots
 * with what it durably holds, or the start is refused with a named reason (exit 78) before anything is written. After
 * a host restart at file sync level 0 the archive may cut its log at the first lost write; the member then rejoins and
 * stays flagged until an operator acknowledges ({@link ArchiveLossAck}).
 *
 * <p>The profile's level ({@link ArchiveDurability}) is also set on the consensus module before launch and checked
 * after it concluded. The report holds the archive's lock for the life of the process: {@link #close} only after the
 * archive closed.</p>
 */
public final class CoreArchiveBoot implements AutoCloseable {

    /** The metric prefix of this engine's archive series. */
    public static final String METRIC_PREFIX = "core";

    /**
     * The journal kinds whose continuity after a host-restart cut a passing test shows. None yet: a cut of the money
     * journal or the order journal after a host restart is refused ({@code HOST_RESTART_CUT_UNSUPPORTED_KIND}), never
     * made. The order journal declares a hole it cannot regenerate when it finds itself behind the restored state, and
     * neither journal turns that into a refused start yet.
     */
    public static final Set<String> CONTINUITY_PROVEN = Set.of();

    private final ArchiveDurability durability;
    private final ArchiveBoot.TailReport member;

    private CoreArchiveBoot(final ArchiveDurability durability, final ArchiveBoot.TailReport member) {
        this.durability = durability;
        this.member = member;
    }

    /**
     * Prepare the member archive of {@code cfg}, then set the profile's level on the consensus module. Call before
     * any launch, after the base directory is set.
     *
     * @param peers the peers' log start positions for the host-restart check, or null when they cannot be read now
     * @throws ArchiveBoot.Refused a named refusal (exit 78); nothing on disk was changed
     */
    public static CoreArchiveBoot prepare(final ClusterConfig cfg, final ArchiveDurability durability,
                                          final BuildInfo build, final Consumer<String> log,
                                          final ArchiveBoot.PeerLogStarts peers) {
        final ConsensusModule.Context cm = cfg.consensusModuleContext();
        ArchiveBoot.Options options = ArchiveBoot.Options.defaults()
                .withClusterDir(cm.clusterDir())
                .withContinuityProven(CONTINUITY_PROVEN);
        if (peers != null) {
            options = options.withPeerLogStarts(peers);
        }
        final ArchiveBoot.TailReport member = ArchiveBoot.prepare(cfg.archiveContext(), ArchiveRole.CORE, durability,
                METRIC_PREFIX, build, log, options);
        durability.apply(cm);
        return new CoreArchiveBoot(durability, member);
    }

    /**
     * After the member archive and the consensus module launched: the archive kept the record checksum and the
     * profile's level, every recording the boot acted on has the stop it computed, and the concluded consensus module
     * runs at the profile's level. A mismatch is an engine fault (exit 1).
     */
    public void verifyAfterLaunch(final ClusterConfig cfg) {
        member.verifyAfterLaunch(cfg.archiveContext(), durability.archiveLevel(ArchiveRole.CORE));
        durability.checkApplied(cfg.consensusModuleContext());
    }

    /** The member archive's directory (its loss flag is the one the catch-up watchdog reads). */
    public File archiveDir() {
        return member.archiveDir();
    }

    /**
     * The archive series of this boot ({@code core_archive_tail_*}, {@code core_archive_host_restart_*}) and the loss
     * gauge, read from the flag file on every call (one {@code stat}), so an acknowledgement clears it without a
     * restart. Lines of one metric are kept together under one TYPE line.
     */
    public String metrics() {
        final List<String> lines = new ArrayList<>();
        addLines(lines, member.metrics(METRIC_PREFIX));
        addLines(lines, ArchiveLossAck.metricsLines(member.archiveDir(), METRIC_PREFIX, ArchiveRole.CORE));
        final TreeMap<String, List<String>> byName = new TreeMap<>();
        for (final String line : lines) {
            final int brace = line.indexOf('{');
            final int space = line.indexOf(' ');
            final String name = line.substring(0, brace >= 0 && brace < space ? brace : space);
            byName.computeIfAbsent(name, k -> new ArrayList<>()).add(line);
        }
        final StringBuilder sb = new StringBuilder();
        for (final var e : byName.entrySet()) {
            sb.append("# TYPE ").append(e.getKey()).append(e.getKey().endsWith("_total") ? " counter" : " gauge")
                    .append('\n');
            for (final String line : e.getValue()) {
                sb.append(line).append('\n');
            }
        }
        return sb.toString();
    }

    private static void addLines(final List<String> out, final String text) {
        for (final String line : text.split("\n")) {
            if (!line.isBlank() && !line.startsWith("#")) {
                out.add(line);
            }
        }
    }

    /** The health text of a pending loss flag ({@code archive_host_restart_loss: <text>}), or null. */
    public String healthText() {
        final String m = ArchiveLossAck.status(member.archiveDir()).healthText();
        return m == null ? null : "archive_host_restart_loss: " + m;
    }

    /** Release the member archive's lock. */
    @Override
    public void close() {
        member.close();
    }

    /**
     * The peers' log start positions, read before launch through the external media driver at
     * {@code aeronDirectoryName}: for each other member, the start of the log recording its archive holds. Null when
     * the driver is not up, or any peer does not answer or holds no log (the boot then cannot refuse on the peers, and
     * the catch-up watchdog decides at runtime).
     */
    public static ArchiveBoot.PeerLogStarts externalDriverPeers(final ClusterConfig cfg,
                                                                final String aeronDirectoryName,
                                                                final Consumer<String> log) {
        return () -> {
            boolean active;
            try {
                active = CommonContext.isDriverActive(new File(aeronDirectoryName), 1_000, s -> { });
            } catch (final io.aeron.exceptions.DriverTimeoutException e) {
                active = false; // cnc.dat created but not yet initialised: a driver still starting
            } catch (final Exception e) {
                // Aeron 1.54 maps cnc.dat after its existence check and rethrows the file error unchecked: a driver
                // restarting on the directory deleted it in between. Anything else is not a starting driver.
                if (!(e instanceof java.nio.file.NoSuchFileException)) {
                    throw e;
                }
                active = false;
            }
            if (!active) {
                log.accept("[ARCHIVE-TAIL] peer log starts not read: no media driver at " + aeronDirectoryName);
                return null;
            }
            final ConsensusModule.Context cm = cfg.consensusModuleContext();
            final ClusterMember[] members = ClusterMember.parse(cm.clusterMembers());
            ClusterMember self = null;
            for (final ClusterMember m : members) {
                if (m.id() == cm.clusterMemberId()) {
                    self = m;
                }
            }
            if (self == null) {
                return null;
            }
            final long timeoutMs = LogExtent.probeTimeoutMs();
            final List<Long> starts = new ArrayList<>();
            try (Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDirectoryName)
                    .errorHandler(t -> log.accept("[ARCHIVE-TAIL] peer log start read: " + t)))) {
                for (final ClusterMember peer : members) {
                    if (peer == self) {
                        continue;
                    }
                    try (AeronArchive archive = AeronArchive.connect(LogExtent.remoteContext(aeron, null,
                            peer.archiveEndpoint(), LogExtent.hostOf(self.archiveEndpoint()), timeoutMs,
                            t -> log.accept("[ARCHIVE-TAIL] peer " + peer.id() + " archive: " + t)))) {
                        final LogExtent extent = LogExtent.byStream(archive, cm.logStreamId());
                        if (extent == null) {
                            log.accept("[ARCHIVE-TAIL] peer log starts not read: member " + peer.id()
                                    + " holds no log recording");
                            return null;
                        }
                        starts.add(extent.startPosition);
                    }
                }
            } catch (final RuntimeException e) {
                log.accept("[ARCHIVE-TAIL] peer log starts not read: " + e);
                return null;
            }
            final long[] out = new long[starts.size()];
            for (int i = 0; i < out.length; i++) {
                out[i] = starts.get(i);
            }
            log.accept("[ARCHIVE-TAIL] peer log starts " + starts);
            return out;
        };
    }
}
