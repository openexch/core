// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.ArchiveBoot;
import com.openexchange.cluster.ArchiveDurability;
import com.openexchange.cluster.ArchiveLossAck;
import com.openexchange.cluster.ArchiveRole;
import com.openexchange.cluster.BuildInfo;
import com.openexchange.cluster.LogExtent;
import com.openexchange.core.infrastructure.MediaDriverProbe;
import io.aeron.Aeron;
import io.aeron.archive.Archive;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterMember;
import io.aeron.cluster.ConsensusModule;

import java.io.File;
import java.util.ArrayList;
import java.util.HashSet;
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

    private final ArchiveDurability durability;
    private final ArchiveBoot.TailReport member;

    private final JournalCut journalCut;

    private CoreArchiveBoot(final ArchiveDurability durability, final ArchiveBoot.TailReport member,
                            final JournalCut journalCut) {
        this.durability = durability;
        this.member = member;
        this.journalCut = journalCut;
    }

    /**
     * Prepare the member archive of {@code cfg}, then set the profile's level on the consensus module. Call before
     * any launch, after the base directory is set.
     *
     * @param peers          the peers' log start positions for the host-restart check, or null when they cannot be read now
     * @param embeddedDriver this process launches the media driver of {@code cfg}: its files need room too
     * @throws ArchiveBoot.Refused a named refusal (exit 78; 1 when the disk has too little room); nothing on disk was
     *                             changed
     */
    public static CoreArchiveBoot prepare(final ClusterConfig cfg, final ArchiveDurability durability,
                                          final BuildInfo build, final Consumer<String> log,
                                          final ArchiveBoot.PeerLogStarts peers, final boolean embeddedDriver) {
        final ConsensusModule.Context cm = cfg.consensusModuleContext();
        ArchiveBoot.Options options = ArchiveBoot.Options.defaults()
                .withClusterDir(cm.clusterDir());
        if (peers != null) {
            options = options.withPeerLogStarts(peers);
        }
        if (embeddedDriver) {
            options = options.withEmbeddedDriver(cfg.mediaDriverContext());
        }
        final CoreArchiveBoot boot = prepare(cfg.archiveContext(), cm.clusterDir(), durability, build, log, options);
        durability.apply(cm);
        return boot;
    }

    /** As above beside a driver of its own process. */
    public static CoreArchiveBoot prepare(final ClusterConfig cfg, final ArchiveDurability durability,
                                          final BuildInfo build, final Consumer<String> log,
                                          final ArchiveBoot.PeerLogStarts peers) {
        return prepare(cfg, durability, build, log, peers, false);
    }

    /**
     * The kit's boot, and a second run of it for a journal it refused to cut, when {@link JournalCut} allows that cut:
     * once for each of the two journals. Any other refusal, and a second one for the same journal, is final.
     */
    static CoreArchiveBoot prepare(final Archive.Context archive, final File clusterDir,
                                   final ArchiveDurability durability, final BuildInfo build, final Consumer<String> log,
                                   final ArchiveBoot.Options options) {
        final JournalCut cut = new JournalCut((archive.archiveDir() != null ? archive.archiveDir()
                : new File(archive.archiveDirectoryName())).getAbsoluteFile());
        final Set<String> allowed = new HashSet<>();
        while (true) {
            final String[] refusalLine = {null};
            final Consumer<String> lines = line -> {
                if (line.contains(" REFUSED reason=" + JournalCut.REFUSED_BY_THE_BOOT + " ")) {
                    refusalLine[0] = line; // an error only when it stands
                } else {
                    log.accept(line);
                }
            };
            try {
                final ArchiveBoot.TailReport member = ArchiveBoot.prepare(archive, ArchiveRole.CORE, durability,
                        METRIC_PREFIX, build, lines, options.withContinuityProven(Set.copyOf(allowed)));
                cut.report(log);
                return new CoreArchiveBoot(durability, member, cut);
            } catch (final ArchiveBoot.Refused refused) {
                final JournalCut.Journal journal = JournalCut.refusedJournal(refused);
                if (journal != null && allowed.add(journal.kind)) {
                    try {
                        cut.allow(journal, refused, clusterDir, log);
                        continue;
                    } catch (final JournalCut.NotAllowed why) {
                        log.accept(JournalCut.LOG + " REFUSED journal=" + journal.text + ": " + why.getMessage());
                    }
                }
                if (refusalLine[0] != null) {
                    log.accept(refusalLine[0]);
                }
                throw refused;
            }
        }
    }

    /** What this member's journals lost with the host, to compare with the state it loads. */
    JournalCut journalCut() {
        return journalCut;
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
        journalCut.metrics(lines);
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
            // a driver still starting, or restarting on the directory (its old cnc.dat deleted as it is probed),
            // is not active
            if (!MediaDriverProbe.active(new File(aeronDirectoryName), 1_000)) {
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
                            cfg.peerCredentials().archiveSupplier(),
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
                // a peer archive that refuses this member's credential is named as the configuration error it is
                log.accept("[ARCHIVE-TAIL] peer log starts not read: " + LogExtent.describeFailure(e));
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
