// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.infrastructure.archive.ArchiveJournalSource;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.generated.BoolFlag;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalMarketAddedDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalOpeningBalanceDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalSettleDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalWithdrawDecoder;
import com.openexchange.core.infrastructure.journal.generated.MessageHeaderDecoder;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.logbuffer.FragmentHandler;
import org.agrona.DirectBuffer;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.IdleStrategy;

import java.nio.ByteOrder;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * The money projector's engine: core money journal -> filter -> Postgres.
 *
 * Stateless with respect to journal position. Every epoch reads the Postgres high-water
 * ({@code MAX(journal_seq)}, 0 on an empty ledger), builds a fresh {@link ProjectorFilter}, then
 * replays every money-journal recording from the earliest retained byte forward. Postgres is
 * authoritative; a PG failure never skips, it rolls back the batch, tears down the epoch and retries
 * from the unchanged high-water.
 *
 * What it does with a record:
 *  - above the high-water and dense: projected (inserted in journalSeq order, committed in batches);
 *  - at or below the high-water (replay overlap, a restarted member's re-recorded journal): never
 *    inserted, always compared with its stored rows field for field; a difference (or no stored row)
 *    is a determinism fault and PARKS the projector with PAYLOAD_CONFLICT, never a silent skip. The one
 *    missing row that is accepted is one age-based retention deleted: at or below the mark its delete
 *    wrote in the same transaction ({@link PostgresMoneyJournalStore.PrunedMark}); every other missing
 *    row still parks;
 *  - past a dense gap: that source's fault while another configured source has not shown the same gap:
 *    everything below the gap is committed and the next epoch reads the next source; only a gap that
 *    every configured source shows at the same high-water PARKS the projector (a lost money movement);
 *  - no record at all above the high-water, because every member's journal ends below it: the members lost the end of
 *    their log and the next movements get stored numbers. An ERROR line and projector_journal_behind_records after it
 *    lasted; nothing parks, as a late member ends it ({@link #sourceIsBehind});
 *  - of a journal version outside {@link #OLDEST_JOURNAL_VERSION}..{@link #JOURNAL_VERSION}: PARKS the projector (a
 *    version 1 record has no log position; a later version is unknown to this build), or of a block length other
 *    than this build's (a deposit or withdrawal written before the journal carried its requestId);
 *  - a market the core added (template 5, from version 3 on): projected like a movement, and its market is stored in
 *    the same transaction. One that does not fit the stored markets, or a settle of a market that is not stored, PARKS
 *    the projector with MARKET;
 *  - of another schema, of a template outside the records its version holds, or a fragment whose length is not
 *    exactly header plus block: PARKS the projector with RECORD, naming the stream position (it never skips one);
 * A retention mark the login may not read PARKS it too (RETENTION_MARK), and so does a projection schema without a
 * column this build writes (SCHEMA: a migration not applied), checked at the start of every epoch.
 * A parked projector keeps serving /health and /metrics; a human decides, then restarts it.
 *
 * One projector writes one database: every epoch starts by taking, or proving it still holds, the writer lock
 * ({@link PostgresMoneyJournalStore#awaitWriter}), before it reads the high-water. A broken connection ends the epoch and
 * with it the right to write. When another projector holds the lock past the wait, this one ends the process.
 *
 * Source death is detected the same three ways as the settlement bridge, because a dead source
 * otherwise looks exactly like a quiet market: (1) a replay image that existed and vanished; (2) a
 * replay that never connects within {@link #CONNECT_TIMEOUT_MS}; (3) a periodic archive probe (the
 * recording stopped, or grew while the replay sat still, or the probe throws because the archive
 * process is gone). All three end the epoch; the next epoch re-lists the chain and re-attaches.
 *
 * Every epoch reads from the start of the first recording that counts, not from the last committed record: the database
 * stores a journalSeq and no recording position, and the epoch's compare of every stored row is what publishes
 * projector_epoch_high_water. A long history makes a new epoch long. No position is remembered from one
 * epoch to the next, also not while the process and its writer session live: each epoch compares the stored rows
 * again, so a row that was changed in the database after an earlier compare is found by the next epoch and not
 * only when the process starts anew.
 */
public final class ProjectorAgent implements Runnable {

    private static final int POLL_LIMIT = 32;
    private static final long ERROR_BACKOFF_MS = 1_000;
    private static final long STATUS_LOG_INTERVAL_MS = 10_000;
    /** While no record arrives: how often the agent checks that it still holds the writer lock. */
    private static final long WRITER_CHECK_INTERVAL_MS = 10_000;
    /** Cadence of the live-follow source-progress probe (also an archive liveness check). */
    private static final long SOURCE_CHECK_INTERVAL_MS = 10_000;
    private long sourceCheckIntervalMs = SOURCE_CHECK_INTERVAL_MS;
    /** A replay whose image never arrives is a dead source, not a slow start, past this. */
    private static final long CONNECT_TIMEOUT_MS = 15_000;
    /** Sentinel: no previous source-progress check this replay (never stall on the first probe). */
    private static final long NO_PRIOR_CHECK = Long.MIN_VALUE;
    /** Flush the pending batch once it reaches this many records mid-burst (bounds memory + latency). */
    private static final int FLUSH_MAX_BATCH = 256;
    private static final int SCHEMA_ID = JournalDepositDecoder.SCHEMA_ID;
    /**
     * The money journal versions this build reads. Version 2 carries the log position on every record; version 3 adds
     * the market record and changes no other, so one archive may hold both.
     */
    static final int OLDEST_JOURNAL_VERSION = 2;
    static final int JOURNAL_VERSION = JournalDepositDecoder.SCHEMA_VERSION;
    /**
     * The block length of each template (index = templateId) this build reads. Version 2 grew in place before any
     * release carried it (the deposit and withdrawal requestId), so a version 2 record of another block length is of a
     * layout this build does not read: it parks the projector like a refused version, never decodes a field the record
     * does not hold.
     */
    static final int[] BLOCK_LENGTHS = {0, JournalOpeningBalanceDecoder.BLOCK_LENGTH,
            JournalDepositDecoder.BLOCK_LENGTH, JournalWithdrawDecoder.BLOCK_LENGTH, JournalSettleDecoder.BLOCK_LENGTH,
            JournalMarketAddedDecoder.BLOCK_LENGTH};
    /** Byte offset of journalSeq in every money journal message, in every version (header 8, first field). */
    private static final int JOURNAL_SEQ_OFFSET = MessageHeaderDecoder.ENCODED_LENGTH;

    private final ProjectorConfig config;
    private final String aeronDirectoryName;
    private final ProjectorState state;
    private final PostgresMoneyJournalStore store;
    /** The archive clients' Aeron error handler (The lifecycle's); null = Aeron's default. */
    private final ErrorHandler aeronErrorHandler;

    private final MessageHeaderDecoder journalHeader = new MessageHeaderDecoder();
    private final JournalOpeningBalanceDecoder openingDecoder = new JournalOpeningBalanceDecoder();
    private final JournalDepositDecoder depositDecoder = new JournalDepositDecoder();
    private final JournalWithdrawDecoder withdrawDecoder = new JournalWithdrawDecoder();
    private final JournalSettleDecoder settleDecoder = new JournalSettleDecoder();
    private final JournalMarketAddedDecoder marketAddedDecoder = new JournalMarketAddedDecoder();
    private final ProjectorIdle.Mode idleMode;
    private final IdleStrategy idle;

    /** Records projected this epoch but not yet committed (journalSeq order preserved). */
    private final List<MoneyJournalRecord> pending = new ArrayList<>();
    /** Records at or below the high-water read this epoch and not yet compared with their stored rows. */
    private final List<MoneyJournalRecord> duplicates = new ArrayList<>();
    /** Sources that showed a dense gap right above {@link #gapHighWater}; reset when the high-water moves. */
    private final Set<String> gappedSources = new LinkedHashSet<>();
    private long gapHighWater = -1;
    /** Sources that had no recording to read from, and why ({@link JournalRecordings}); the others are asked first. */
    private final Map<String, String> waitingSources = new LinkedHashMap<>();
    /**
     * When the first source showed the current gap, moved forward while a source that has not shown it delivers
     * records below it; the gap parks once no such source delivered anything within the setting.
     */
    private long gapPendingSinceMs;

    /**
     * Sources whose journal, read to its end, holds no record of the high-water {@link #behindHighWater}, and the newest
     * number each has; the one asked longest ago first. Emptied by the first source that holds it.
     */
    private final Map<String, Long> sourcesBehind = new LinkedHashMap<>();
    private long behindHighWater;
    private long behindSinceMs;
    /** When the others are asked again, while this source stays behind. */
    private long nextBehindRoundMs;
    /** The newest number read in this epoch. */
    private long lastRead;

    /** True in production; a test control turns it off to show the duplicate comparison is what parks. */
    private final boolean compareDuplicates;
    /** True in production; a test control turns it off to show the source switch is what fills a one-member gap. */
    private final boolean switchSourceOnGap;
    /** True in production; a test control turns it off to show the retention mark is what accepts a deleted row. */
    private boolean acceptPruned = true;

    /** Told why this projector stopped: another one is the writer. The process ends on it. */
    private Consumer<String> onAnotherWriter = reason -> { };
    private long nextWriterCheckMs;

    private volatile boolean running = true;
    private ProjectorFilter filter;
    private String currentSource = "";
    /** Set by a gap on the current source: the epoch ends and the next one reads another source. */
    private boolean epochOver;
    /** The recording being read and the numbers it speaks for. */
    private JournalRecordings.Part part;
    private boolean partBegun;
    /** The recording reached the first number a newer one speaks for. */
    private boolean partOver;
    /** Why a record does not fit its recording's name; null: every one did. Not thrown inside the poll. */
    private String partMisfit;
    private long lastStatusLogMs;
    /** The high-water this epoch started from. */
    private long resumedFrom;
    /** The run without a hole that this epoch compared with the stored rows; zero before the first one. */
    private long comparedFrom;
    private long comparedThrough;
    private boolean comparedHoleLogged;

    public ProjectorAgent(final ProjectorConfig config, final String aeronDirectoryName,
                          final ProjectorState state, final PostgresMoneyJournalStore store) {
        this(config, aeronDirectoryName, state, store, null);
    }

    public ProjectorAgent(final ProjectorConfig config, final String aeronDirectoryName,
                          final ProjectorState state, final PostgresMoneyJournalStore store,
                          final ErrorHandler aeronErrorHandler) {
        this(config, aeronDirectoryName, state, store, aeronErrorHandler, ProjectorIdle.Mode.BACKOFF);
    }

    /** As above, idling on {@code idleMode} (the agent's and the archive clients' idle strategies). */
    public ProjectorAgent(final ProjectorConfig config, final String aeronDirectoryName,
                          final ProjectorState state, final PostgresMoneyJournalStore store,
                          final ErrorHandler aeronErrorHandler, final ProjectorIdle.Mode idleMode) {
        this(config, aeronDirectoryName, state, store, aeronErrorHandler, true, true, idleMode);
    }

    /** Tests only: {@code false} turns a money control off, to show that the control is what a test observes. */
    ProjectorAgent(final ProjectorConfig config, final String aeronDirectoryName,
                   final ProjectorState state, final PostgresMoneyJournalStore store,
                   final ErrorHandler aeronErrorHandler, final boolean compareDuplicates,
                   final boolean switchSourceOnGap) {
        this(config, aeronDirectoryName, state, store, aeronErrorHandler, compareDuplicates, switchSourceOnGap,
                ProjectorIdle.Mode.BACKOFF);
    }

    private ProjectorAgent(final ProjectorConfig config, final String aeronDirectoryName,
                           final ProjectorState state, final PostgresMoneyJournalStore store,
                           final ErrorHandler aeronErrorHandler, final boolean compareDuplicates,
                           final boolean switchSourceOnGap, final ProjectorIdle.Mode idleMode) {
        this.idleMode = idleMode;
        this.idle = ProjectorIdle.newStrategy(idleMode);
        this.config = config;
        this.aeronDirectoryName = aeronDirectoryName;
        this.state = state;
        this.store = store;
        this.aeronErrorHandler = aeronErrorHandler;
        this.compareDuplicates = compareDuplicates;
        this.switchSourceOnGap = switchSourceOnGap;
    }

    /** Tests only: a duplicate whose rows retention deleted is a missing row like any other. Call before the start. */
    ProjectorAgent withoutPrunedAccept() {
        acceptPruned = false;
        return this;
    }

    /** Tests only: the cadence of the source check. Call before the start. */
    ProjectorAgent sourceCheckInterval(final long ms) {
        sourceCheckIntervalMs = ms;
        return this;
    }

    /** What to do when another projector is this database's writer. Call before the start. */
    ProjectorAgent onAnotherWriter(final Consumer<String> action) {
        onAnotherWriter = action;
        return this;
    }

    /** The idle strategy of the agent's follow loop (tests). */
    IdleStrategy idleStrategy() {
        return idle;
    }

    public void stop() {
        running = false;
    }

    @Override
    public void run() {
        System.out.println("[PROJECTOR] starting: aeJournalArchives=" + config.journalArchiveEndpoints
                + " pg=" + config.postgresUrl
                + " idleMode=" + idleMode.name().toLowerCase(java.util.Locale.ROOT));
        while (running) {
            if (state.halted) {
                // Parked (a gap on every source, a payload conflict, a refused version): keep the process
                // (and its metrics) alive; a human decides.
                sleep(ERROR_BACKOFF_MS);
                continue;
            }
            try {
                runEpoch();
            } catch (PostgresMoneyJournalStore.AnotherWriter e) {
                state.errors++;
                running = false;
                System.err.println("[PROJECTOR] *** STOPPED *** " + e.getMessage());
                onAnotherWriter.accept(e.getMessage());
            } catch (Exception e) {
                state.errors++;
                state.connectedToPg = false;
                state.epochHighWater = ProjectorState.NOT_COMPARED; // what the database holds now is unknown
                System.err.println("[PROJECTOR] epoch failed (" + e.getClass().getSimpleName() + ": "
                        + e.getMessage() + ") - resyncing" + (running ? "" : " (stopping)"));
                sleep(ERROR_BACKOFF_MS);
            }
        }
        System.out.println("[PROJECTOR] stopped. " + state.render());
    }

    private void runEpoch() throws SQLException {
        // First: the previous writer's last transaction is over once the lock is ours, so the high-water read below
        // is final, also after a commit whose answer was lost.
        store.awaitWriter(() -> !running);
        nextWriterCheckMs = System.currentTimeMillis() + WRITER_CHECK_INTERVAL_MS;
        final List<String> missing = store.missingColumns();
        state.connectedToPg = true;
        if (!missing.isEmpty()) {
            park("SCHEMA", "*** HALTED - MONEY PROJECTION SCHEMA INCOMPLETE *** the database lacks " + missing
                    + ", which this build writes: the projector applies its packaged migrations at its start "
                    + "(ProjectorSchema), so the schema changed under it; restart it. Nothing is projected.");
            return;
        }
        state.epochHighWater = ProjectorState.NOT_COMPARED; // withdrawn first: see ProjectorMetricsServer#render
        final long hwm;
        final PostgresMoneyJournalStore.HistoryStart start;
        try {
            hwm = store.resume();
            start = store.historyStart();
        } catch (final SQLException e) {
            if (!PostgresMoneyJournalStore.INSUFFICIENT_PRIVILEGE.equals(e.getSQLState())) {
                throw e;
            }
            park("RETENTION_MARK", "*** HALTED - THE MONEY HISTORY'S START IS UNREADABLE *** " + e.getMessage()
                    + ". Without it nobody knows from which movement on this history is complete. Grant the projector's"
                    + " login SELECT on the projection's tables, then restart it. Nothing is projected.");
            return;
        }
        if (start.firstSeq() != state.historyFirstSeq) {
            System.out.println("[PROJECTOR] this money history begins at journalSeq=" + start.firstSeq() + ", complete from "
                    + java.time.Instant.EPOCH.plus(start.firstTimeUs(), java.time.temporal.ChronoUnit.MICROS)
                    + ": an operator recorded that the movements below it are lost");
        }
        state.historyFirstTimeUs = start.firstTimeUs();
        state.historyFirstSeq = start.firstSeq();
        state.commitsDurably = store.commitsDurably() ? 1 : 0;
        if (hwm != gapHighWater) {
            clearGap(); // the high-water moved: an earlier gap was filled
        }
        if (parkIfGapUnfilled()) {
            return;
        }
        filter = new ProjectorFilter(hwm);
        pending.clear();
        duplicates.clear();
        epochOver = false;
        resumedFrom = hwm;
        lastRead = 0;
        if (hwm != behindHighWater) {
            nobodyIsBehind(); // the database moved
        }
        nextBehindRoundMs = System.currentTimeMillis() + config.gapUnfilledParkMs;
        comparedFrom = 0;
        comparedThrough = 0;
        comparedHoleLogged = false;
        if (state.lastJournalSeq > hwm) {
            state.lastJournalSeq = hwm; // the database lost rows
        }
        state.lastLogPosition = store.newestLogPosition();
        if (hwm == start.firstSeq() - 1) {
            state.epochHighWater = hwm; // nothing stored, nothing to compare
        }
        state.sourceBacklogBytes = 0;
        state.epochs++;
        System.out.println("[PROJECTOR] epoch " + state.epochs + ": Postgres high-water journalSeq=" + hwm);

        try (ArchiveJournalSource source = ArchiveJournalSource.connectFirstHealthy(
                sourceOrder(),
                config.archiveControlStreamId,
                ProjectorConfig.MONEY_JOURNAL_STREAM_ID,
                ProjectorConfig.MONEY_JOURNAL_CHANNEL,
                ProjectorConfig.REPLAY_STREAM_ID,
                aeronDirectoryName,
                config.localHost,
                aeronErrorHandler,
                ProjectorIdle.newStrategy(idleMode), config.archiveReader)) {
            currentSource = source.endpoint();
            state.journalSource = currentSource;
            state.sourceWait = waitingSources.getOrDefault(currentSource, "");
            followChain(source);
        }
    }

    /**
     * The configured endpoints: those that answer for no number now behind the others, then those that end below the
     * high-water, and those that showed the current gap last (still tried: they may be the only ones up).
     */
    private List<String> sourceOrder() {
        final List<String> first = new ArrayList<>();
        final List<String> last = new ArrayList<>();
        for (final String e : config.journalArchiveEndpoints) {
            if (gappedSources.contains(e.trim())) {
                last.add(e.trim());
            } else if (!waitingSources.containsKey(e.trim()) && !sourcesBehind.containsKey(e.trim())) {
                first.add(e.trim());
            }
        }
        for (final String waiting : waitingSources.keySet()) { // the one asked longest ago first
            if (!gappedSources.contains(waiting)) {
                first.add(waiting);
            }
        }
        for (final String behind : sourcesBehind.keySet()) { // the one asked longest ago first
            if (!gappedSources.contains(behind) && !waitingSources.containsKey(behind)) {
                first.add(behind);
            }
        }
        first.addAll(last);
        return first;
    }

    private void followChain(final ArchiveJournalSource source) {
        final JournalRecordings.Chain chain = JournalRecordings.readable(source.recordings(), JournalRecordings.MONEY,
                state.genesisId);
        if (chain.refused() != null) {
            sourceWaits(chain.refused());
            sleep(ERROR_BACKOFF_MS);
            return;
        }
        state.sourceWait = "";
        if (chain.parts().isEmpty()) {
            // Journal enabled but nothing recorded yet (or dark): wait and re-list next epoch.
            System.out.println("[PROJECTOR] no journal recordings at " + source.endpoint() + " yet - waiting");
            sourceIsBehind(0);
            sleep(ERROR_BACKOFF_MS);
            return;
        }
        final FragmentHandler handler = (buffer, offset, length, header) ->
                onJournalEntry(buffer, offset, length, header.position(), header.sessionId());

        for (final JournalRecordings.Part next : chain.parts()) {
            part = next;
            partBegun = false;
            partOver = false;
            partMisfit = null;
            final ArchiveJournalSource.Recording recording = part.recording();
            if (!recording.isActive() && recording.stopPosition() == recording.startPosition()) {
                continue; // empty: the archive refuses a replay of nothing
            }
            System.out.println("[PROJECTOR] following recording " + recording.recordingId() + " from "
                    + part.name().firstSeq() + (recording.isActive() ? " (ACTIVE, live-follow)"
                    : " (stopped), below " + part.endSeq()));
            try (Subscription replay = source.openReplay(recording)) {
                final boolean liveFollow = recording.isActive();
                final long connectGiveUpWallMs = System.currentTimeMillis() + CONNECT_TIMEOUT_MS;
                long nextSourceCheckMs = System.currentTimeMillis() + sourceCheckIntervalMs;
                long consumedAtLastCheck = NO_PRIOR_CHECK;
                boolean imageWasLive = false;
                boolean followedRecordingEnded = false;
                while (running && !state.halted && !epochOver) {
                    final int fragments = source.poll(replay, handler, POLL_LIMIT);
                    maybeLogStatus();
                    imageWasLive |= replay.imageCount() > 0;
                    if (partMisfit != null) {
                        sourceWaits(partMisfit);
                        sourceStall(partMisfit);
                    }
                    if (epochOver || state.halted || partOver) {
                        break;
                    }
                    if (fragments == 0) {
                        // Caught up for now: compare the duplicates read, durably commit what this batch projected.
                        flush();
                        if (state.halted || parkIfGapUnfilled()) {
                            break;
                        }
                        requireWriter();
                        if (!liveFollow && replayDrained(replay, recording)) {
                            break; // stopped recording fully consumed -> next in chain
                        }
                        if (replay.isClosed() || (imageWasLive && replay.imageCount() == 0)) {
                            // The image we HAD is gone (source node died / purge race):
                            // epoch restart re-lists the chain and re-attaches.
                            sourceStall("journal replay image lost on recording "
                                    + recording.recordingId());
                        }
                        if (!imageWasLive && System.currentTimeMillis() > connectGiveUpWallMs) {
                            // Replay accepted but no image ever arrived: dead source, not slow start.
                            sourceStall("journal replay never connected on recording "
                                    + recording.recordingId() + " within " + CONNECT_TIMEOUT_MS + "ms");
                        }
                        if (liveFollow && System.currentTimeMillis() >= nextSourceCheckMs) {
                            nextSourceCheckMs = System.currentTimeMillis() + sourceCheckIntervalMs;
                            final long consumed = replay.imageCount() > 0
                                    ? replay.imageAtIndex(0).position() : -1;
                            // Throws when the archive itself is gone -> epoch restart. This is
                            // what un-wedges a live-follow whose source process was killed.
                            final long recPos = source.recordingPosition(recording.recordingId());
                            if (recPos == AeronArchive.NULL_POSITION) {
                                // Recording stopped under our live-follow (source restarted; its
                                // successor recording isn't in this epoch's chain listing).
                                final long stop = source.stopPosition(recording.recordingId());
                                if (consumed >= stop) {
                                    System.out.println("[PROJECTOR] followed recording "
                                            + recording.recordingId() + " stopped and is fully "
                                            + "consumed - ending epoch to re-list the chain");
                                    followedRecordingEnded = true;
                                    break;
                                }
                                if (consumed == consumedAtLastCheck && consumedAtLastCheck != NO_PRIOR_CHECK) {
                                    sourceStall("recording " + recording.recordingId()
                                            + " stopped but replay is stuck at " + consumed
                                            + " short of stop position " + stop);
                                }
                            } else {
                                state.sourceBacklogBytes = Math.max(0, recPos - Math.max(consumed, 0));
                                if (consumed >= recPos) {
                                    sourceIsBehind(Math.max(lastRead, part.name().firstSeq() - 1));
                                }
                                if (recPos > consumed && consumed == consumedAtLastCheck
                                        && consumedAtLastCheck != NO_PRIOR_CHECK) {
                                    sourceStall("replay stalled on recording " + recording.recordingId()
                                            + ": recorded position " + recPos
                                            + " but replay stuck at " + consumed);
                                }
                            }
                            consumedAtLastCheck = consumed;
                        }
                        idle.idle();
                    } else {
                        if (pending.size() >= FLUSH_MAX_BATCH || duplicates.size() >= FLUSH_MAX_BATCH) {
                            flush();
                        }
                        idle.reset();
                    }
                }
                if (followedRecordingEnded) {
                    break; // end the epoch: the next one re-lists and follows the successor
                }
            }
            if (!running || state.halted || epochOver) {
                return;
            }
        }
        sourceIsBehind(Math.max(lastRead, part.name().firstSeq() - 1));
        // Chain exhausted without a live-follow in progress (source down or mid-restart):
        // pause before the next epoch so we don't hot-loop re-reading the whole chain.
        sleep(ERROR_BACKOFF_MS);
    }

    /** A quiet projector notices a lost writer lock and lost rows too, not only at its next batch. */
    private void requireWriter() {
        final long wallMs = System.currentTimeMillis();
        if (wallMs < nextWriterCheckMs) {
            return;
        }
        nextWriterCheckMs = wallMs + WRITER_CHECK_INTERVAL_MS;
        if (!store.holdsWriter()) {
            throw new IllegalStateException("the writer lock's connection is lost");
        }
        try {
            store.requireCommitted();
            state.commitsDurably = store.commitsDurably() ? 1 : 0;
        } catch (final SQLException e) {
            throw new IllegalStateException(e.getMessage(), e);
        }
    }

    /** This source answers for no number now: the others are asked first, until it does again. */
    private void sourceWaits(final String why) {
        final String before = waitingSources.remove(currentSource);
        waitingSources.put(currentSource, why); // to the end, so that every waiting source has its turn
        if (!why.equals(before)) {
            System.err.println("[PROJECTOR] nothing is read from " + currentSource + " now: " + why);
        }
        state.sourceWait = why;
    }

    /**
     * The current source was read to its end, {@code held}. Below the high-water, the other sources are read before
     * anything is said; when none that answers holds more for {@link ProjectorConfig#gapUnfilledParkMs}, one ERROR line
     * and the gauge say so until one does. Nothing parks: no record contradicts the database yet, and one that does parks
     * by itself (PAYLOAD_CONFLICT). A gap that waits for another source is handled first.
     */
    private void sourceIsBehind(final long held) {
        if (held >= resumedFrom || !gappedSources.isEmpty()) {
            return;
        }
        final long nowMs = System.currentTimeMillis();
        if (sourcesBehind.isEmpty()) {
            behindHighWater = resumedFrom;
            behindSinceMs = nowMs;
        }
        final boolean askedBefore = sourcesBehind.remove(currentSource) != null;
        sourcesBehind.put(currentSource, held);
        final int sources = config.journalArchiveEndpoints.size();
        if (!askedBefore && sourcesBehind.size() < sources) {
            epochOver = true; // an epoch on a source asked before means that no other one answered
            System.err.println("[PROJECTOR] the money journal of " + currentSource + " ends at journalSeq=" + held
                    + ", below the stored high-water " + resumedFrom + ": reading the next member");
            return;
        }
        if (nowMs - behindSinceMs >= config.gapUnfilledParkMs) {
            final long newest = java.util.Collections.max(sourcesBehind.values());
            if (state.journalBehindRecords == 0) {
                final List<String> notRead = new ArrayList<>();
                for (final String e : config.journalArchiveEndpoints) {
                    if (!sourcesBehind.containsKey(e.trim())) {
                        notRead.add(e.trim());
                    }
                }
                System.err.println("[PROJECTOR] ERROR MONEY JOURNAL BEHIND THE DATABASE: it holds records up to journalSeq="
                        + resumedFrom + ", and no member's journal reaches that for " + (nowMs - behindSinceMs)
                        + " ms: newest record per member " + sourcesBehind + ", not read: " + notRead + " | the members lost"
                        + " the end of their log (a power loss of all servers), or this is another exchange's database. Keep"
                        + " the exchange closed and do not change the database by hand. If the core says CORE_BEHIND with"
                        + " cause MONEY_AHEAD, this exchange is closed for good and goes on through a restore; a"
                        + " PAYLOAD_CONFLICT of this projector is expected then. This ends by itself when a member's"
                        + " journal reaches journalSeq=" + resumedFrom);
            }
            state.journalBehindRecords = resumedFrom - newest;
        }
        if (sources > 1 && nowMs >= nextBehindRoundMs) {
            epochOver = true; // the others again
        }
    }

    private void nobodyIsBehind() {
        if (sourcesBehind.isEmpty()) {
            return;
        }
        sourcesBehind.clear();
        if (state.journalBehindRecords > 0) {
            state.journalBehindRecords = 0;
            System.out.println("[PROJECTOR] a money journal reaches the stored high-water again or the database changed: "
                    + "no longer behind the database");
        }
    }

    private void sourceStall(final String reason) {
        state.sourceStalls++;
        throw new IllegalStateException(reason);
    }

    private boolean replayDrained(final Subscription replay, final ArchiveJournalSource.Recording recording) {
        if (replay.imageCount() == 0) {
            return replay.isClosed(); // bounded replay closes its image at the bound
        }
        return replay.imageAtIndex(0).position()
                >= recording.stopPosition() || replay.imageAtIndex(0).isEndOfStream();
    }

    /**
     * Decode one journal fragment into a {@link MoneyJournalRecord} and act on the filter's answer. After a gap ended
     * the epoch or the projector parked, the rest of the poll batch is ignored.
     *
     * <p>Every fragment of the money journal stream is one of the five money journal records, whole: the core writes
     * nothing else there (no other schema, no other template, no padding record of its own). So a fragment of another
     * schema, of a template its version does not hold (1..4 in version 2,
     * 1..5 in version 3), shorter than its header or than its block, or with a byte past its block,
     * PARKS the projector naming the stream position: skipping a record of the journal can skip money. There is no
     * template the projector sees and legitimately ignores.</p>
     *
     * @param position the stream position right after the fragment (Aeron's {@code Header.position()})
     * @param session  the replay image's session id (names the replay in the halt line)
     */
    private void onJournalEntry(final DirectBuffer buffer, final int offset, final int length, final long position,
                                final long session) {
        if (epochOver || state.halted || partOver || partMisfit != null) {
            return;
        }
        if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
            refuseRecord("a fragment of " + length + " bytes, shorter than the message header", position, session);
            return;
        }
        journalHeader.wrap(buffer, offset);
        if (journalHeader.schemaId() != SCHEMA_ID) {
            refuseRecord("schema id " + journalHeader.schemaId() + " (template " + journalHeader.templateId()
                    + ", version " + journalHeader.version() + "); the money journal is schema " + SCHEMA_ID,
                    position, session);
            return;
        }
        final int templateId = journalHeader.templateId();
        final int lastTemplate = journalHeader.version() == OLDEST_JOURNAL_VERSION
                ? JournalSettleDecoder.TEMPLATE_ID : JournalMarketAddedDecoder.TEMPLATE_ID;
        if (templateId < JournalOpeningBalanceDecoder.TEMPLATE_ID || templateId > lastTemplate) {
            refuseRecord("template " + templateId + " (version " + journalHeader.version() + "); the money journal "
                    + "holds templates " + JournalOpeningBalanceDecoder.TEMPLATE_ID + ".." + lastTemplate + " only",
                    position, session);
            return;
        }
        if (length < JOURNAL_SEQ_OFFSET + Long.BYTES) {
            refuseRecord("template " + templateId + " in a fragment of " + length + " bytes, shorter than its"
                    + " journalSeq", position, session);
            return;
        }
        final long seqAt = buffer.getLong(offset + JOURNAL_SEQ_OFFSET, ByteOrder.LITTLE_ENDIAN);
        if (seqAt >= part.endSeq()) {
            partOver = true; // from here on the member's next recording holds what happened
            return;
        }
        partMisfit = part.misfit(!partBegun, seqAt);
        if (partMisfit != null) {
            return;
        }
        if (!partBegun) {
            partBegun = true;
            waitingSources.remove(currentSource);
        }
        lastRead = Math.max(lastRead, seqAt);
        if (lastRead >= resumedFrom) {
            nobodyIsBehind();
        }
        if (journalHeader.version() < OLDEST_JOURNAL_VERSION || journalHeader.version() > JOURNAL_VERSION) {
            refuseVersion(journalHeader.version(), templateId, seqAt, position);
            return;
        }
        if (journalHeader.blockLength() != BLOCK_LENGTHS[templateId]) {
            refuseBlockLength(journalHeader.blockLength(), templateId, seqAt, position);
            return;
        }
        if (length != MessageHeaderDecoder.ENCODED_LENGTH + BLOCK_LENGTHS[templateId]) {
            refuseRecord("template " + templateId + " (journalSeq " + seqAt + ") in a fragment of " + length
                    + " bytes; the record is exactly " + (MessageHeaderDecoder.ENCODED_LENGTH
                    + BLOCK_LENGTHS[templateId]) + " (a trailing or a missing byte)", position, session);
            return;
        }
        final MoneyJournalRecord r;
        final String kind;
        switch (templateId) {
            case JournalOpeningBalanceDecoder.TEMPLATE_ID -> {
                openingDecoder.wrapAndApplyHeader(buffer, offset, journalHeader);
                kind = "opening";
                r = MoneyJournalRecord.opening(openingDecoder.journalSeq(), openingDecoder.userId(),
                        openingDecoder.assetId(), openingDecoder.amount(), openingDecoder.logPosition());
            }
            case JournalDepositDecoder.TEMPLATE_ID -> {
                depositDecoder.wrapAndApplyHeader(buffer, offset, journalHeader);
                kind = "deposit";
                r = MoneyJournalRecord.deposit(depositDecoder.journalSeq(), depositDecoder.userId(),
                        depositDecoder.assetId(), depositDecoder.amount(), depositDecoder.balanceAfter(),
                        depositDecoder.clusterTimeUs(), depositDecoder.logPosition(), depositDecoder.requestIdHigh(),
                        depositDecoder.requestIdLow());
            }
            case JournalWithdrawDecoder.TEMPLATE_ID -> {
                withdrawDecoder.wrapAndApplyHeader(buffer, offset, journalHeader);
                kind = "withdraw";
                r = MoneyJournalRecord.withdraw(withdrawDecoder.journalSeq(), withdrawDecoder.userId(),
                        withdrawDecoder.assetId(), withdrawDecoder.amount(), withdrawDecoder.balanceAfter(),
                        withdrawDecoder.clusterTimeUs(), withdrawDecoder.logPosition(), withdrawDecoder.requestIdHigh(),
                        withdrawDecoder.requestIdLow());
            }
            case JournalMarketAddedDecoder.TEMPLATE_ID -> {
                marketAddedDecoder.wrapAndApplyHeader(buffer, offset, journalHeader);
                kind = "market added";
                r = MoneyJournalRecord.marketAdded(marketAddedDecoder.journalSeq(), marketAddedDecoder.marketId(),
                        marketAddedDecoder.baseAssetId(), marketAddedDecoder.quoteAssetId(),
                        marketAddedDecoder.assetCount(), marketAddedDecoder.clusterTimeUs(),
                        marketAddedDecoder.logPosition());
            }
            default -> {
                settleDecoder.wrapAndApplyHeader(buffer, offset, journalHeader);
                kind = "settle";
                r = MoneyJournalRecord.settle(settleDecoder.journalSeq(), settleDecoder.tradeId(),
                        settleDecoder.marketId(), settleDecoder.price(), settleDecoder.quantity(),
                        settleDecoder.buyerUserId(), settleDecoder.sellerUserId(),
                        settleDecoder.takerIsBuy() == BoolFlag.TRUE,
                        settleDecoder.buyerBaseAfter(), settleDecoder.buyerQuoteAfter(),
                        settleDecoder.sellerBaseAfter(), settleDecoder.sellerQuoteAfter(),
                        settleDecoder.clusterTimeUs(), settleDecoder.logPosition());
            }
        }
        switch (filter.onRecord(r.journalSeq())) {
            case PROJECT -> pending.add(r);
            case DUPLICATE -> onDuplicate(r);
            case GAP -> onGap(kind, r.journalSeq());
        }
        state.gapsDetected = filter.gapsDetected();
    }

    /**
     * A record at or below the high-water: queued for comparison with its stored rows. Anything pending is committed
     * first, so the stored rows of every queued duplicate exist (a duplicate can repeat a record of this epoch).
     */
    private void onDuplicate(final MoneyJournalRecord r) {
        state.duplicateRecords++;
        if (state.gapPending && !gappedSources.contains(currentSource)) {
            // a source that has not shown the gap is still reading up to it: its catch-up is not silence
            gapPendingSinceMs = System.currentTimeMillis();
        }
        if (!compareDuplicates) {
            return;
        }
        if (!pending.isEmpty()) {
            flush();
            if (state.halted) {
                return;
            }
        }
        duplicates.add(r);
    }

    /**
     * A dense gap on the current source. Everything below it is committed first. While another configured source has
     * not shown a gap at this high-water, the epoch ends and the next one reads that source; a gap every source shows
     * parks the projector.
     */
    private void onGap(final String kind, final long seq) {
        // Persist everything strictly below the gap (throws on PG failure -> the epoch retries and re-detects the
        // gap; nothing below it is lost).
        flush();
        if (state.halted) {
            return;
        }
        state.gapsDetected = filter.gapsDetected();
        final long below = filter.highWater();
        if (below != gapHighWater || gappedSources.isEmpty()) {
            gappedSources.clear();
            gapHighWater = below;
            gapPendingSinceMs = System.currentTimeMillis();
            state.gapPendingHighWater = below;
            state.gapPending = true;
        }
        final boolean seenBefore = !gappedSources.add(currentSource);
        if (switchSourceOnGap && !allSourcesGapped()) {
            state.sourceSwitches++;
            epochOver = true;
            System.err.println("[PROJECTOR] dense journalSeq gap on source " + currentSource + ": " + kind
                    + " journalSeq=" + seq + " after high-water=" + below + " | a source fault while another member "
                    + "may hold the range: reading the next source before parking (sources with this gap: "
                    + gappedSources + ")");
            if (seenBefore) {
                sleep(ERROR_BACKOFF_MS); // this source again: the others were unreachable; do not spin on it
            }
            return;
        }
        park("GAP", "*** HALTED - LOST MONEY MOVEMENT SUSPECTED *** dense journalSeq gap: "
                + kind + " journalSeq=" + seq + " after high-water=" + below + " on "
                + (switchSourceOnGap ? "every configured source " + gappedSources : "source " + currentSource)
                + " | a journal gap means a money movement Postgres will never see; NOT projecting past it. "
                + "Investigate the core journal archives and the money_journal table, then restart the projector."
                + (below == 0 ? " An empty database behind members that no longer hold journalSeq=1: restore a backup of the "
                        + "database; only without one, record where the history begins (MoneyHistoryStart)." : ""));
    }

    private void clearGap() {
        gappedSources.clear();
        state.gapPending = false;
    }

    /**
     * A gap one source showed that no other source filled, or read towards, within
     * {@link ProjectorConfig#gapUnfilledParkMs} (they are empty, quiet at the high-water, or unreachable) parks the
     * projector: it is not left waiting unseen.
     */
    private boolean parkIfGapUnfilled() {
        if (gappedSources.isEmpty()
                || System.currentTimeMillis() - gapPendingSinceMs < config.gapUnfilledParkMs) {
            return false;
        }
        final List<String> silent = new ArrayList<>();
        for (final String e : config.journalArchiveEndpoints) {
            if (!gappedSources.contains(e.trim())) {
                silent.add(e.trim());
            }
        }
        park("GAP", "*** HALTED - LOST MONEY MOVEMENT SUSPECTED *** dense journalSeq gap after high-water="
                + gapHighWater + " shown by " + gappedSources + " and not filled within " + config.gapUnfilledParkMs
                + " ms by " + silent + " (empty, quiet at the high-water, or unreachable) | NOT projecting past it. "
                + "Investigate the core journal archives and the money_journal table, then restart the projector.");
        return true;
    }

    private boolean allSourcesGapped() {
        for (final String e : config.journalArchiveEndpoints) {
            if (!gappedSources.contains(e.trim())) {
                return false;
            }
        }
        return true;
    }

    /**
     * A fragment that is not one whole money journal record (another schema, an unknown template, another length)
     * parks the projector with {@code RECORD}, naming the source and the stream position. Everything before it is
     * committed; nothing past it is projected.
     */
    private void refuseRecord(final String what, final long position, final long session) {
        flush();
        if (state.halted) {
            return;
        }
        state.versionRefusals++;
        park("RECORD", "*** HALTED - MONEY JOURNAL RECORD REFUSED *** " + what + ", ending at stream position "
                + position + " (replay session " + session + ") from source " + currentSource
                + ". Nothing past it is projected.");
    }

    private void refuseVersion(final int version, final int templateId, final long seq, final long position) {
        flush();
        if (state.halted) {
            return;
        }
        state.versionRefusals++;
        park("VERSION", "*** HALTED - MONEY JOURNAL VERSION REFUSED *** record version " + version + " (template "
                + templateId + ", journalSeq " + seq + ", ending at stream position " + position
                + ") from source " + currentSource + "; this projector reads "
                + "versions " + OLDEST_JOURNAL_VERSION + " and " + JOURNAL_VERSION + " only: a version 1 record carries no log position, a later version "
                + "is unknown to this build. Nothing past it is projected.");
    }

    private void refuseBlockLength(final int blockLength, final int templateId, final long seq, final long position) {
        flush();
        if (state.halted) {
            return;
        }
        state.versionRefusals++;
        park("VERSION", "*** HALTED - MONEY JOURNAL LAYOUT REFUSED *** record block length " + blockLength
                + " (template " + templateId + ", journalSeq " + seq + ", ending at stream position " + position
                + ") from source " + currentSource
                + "; this projector reads versions " + OLDEST_JOURNAL_VERSION + " and " + JOURNAL_VERSION
                + " with block length "
                + BLOCK_LENGTHS[templateId] + " only: a deposit or withdrawal written before the journal carried the "
                + "requestId is shorter. Nothing past it is projected.");
    }

    /**
     * Compare the queued duplicates with their stored rows; a difference or a missing row parks the projector. A
     * duplicate with no stored header row is accepted only when the retention mark, read after the rows, covers it.
     */
    private void compareQueuedDuplicates() {
        if (duplicates.isEmpty()) {
            return;
        }
        final List<Long> seqs = new ArrayList<>(duplicates.size());
        for (final MoneyJournalRecord r : duplicates) {
            seqs.add(r.journalSeq());
        }
        final Map<Long, MoneyJournalRecord> stored;
        PostgresMoneyJournalStore.PrunedMark mark = null;
        try {
            stored = store.load(seqs);
            for (final MoneyJournalRecord r : duplicates) {
                if (!stored.containsKey(r.journalSeq())) {
                    store.requireCommitted(); // not one row, but the end of the history: the epoch starts again
                    mark = readPrunedMark(r); // after the load: see PostgresMoneyJournalStore#prunedMark
                    if (mark == null) {
                        return; // parked
                    }
                    break;
                }
            }
        } catch (SQLException e) {
            state.pgFlushFailures++;
            state.connectedToPg = false;
            throw new IllegalStateException("postgres compare failed (the epoch re-reads and compares again): "
                    + e.getMessage(), e);
        }
        for (final MoneyJournalRecord r : duplicates) {
            final MoneyJournalRecord s = stored.get(r.journalSeq());
            if (s == null && acceptPruned && mark != null && mark.covers(r)) {
                state.prunedRecords++;
                continue;
            }
            if (!r.equals(s)) {
                duplicates.clear();
                parkConflict(r, s == null ? "none (no row below the high-water, and not one retention deleted: "
                        + "retention mark " + mark + ")" : s.toString());
                return;
            }
        }
        for (final MoneyJournalRecord r : duplicates) {
            onCompared(r.journalSeq());
            if (state.halted) {
                break;
            }
        }
        duplicates.clear();
    }

    /**
     * The stored row of {@code seq} matches the journal. The high-water is published once the compared run reaches it,
     * so a stored row the source has no record for is never below a published one.
     */
    private void onCompared(final long seq) {
        if (seq > resumedFrom) {
            return; // a record this epoch wrote, delivered again
        }
        if (comparedFrom == 0 || seq < comparedFrom) {
            comparedFrom = seq;
            comparedThrough = seq;
        } else if (seq == comparedThrough + 1) {
            comparedThrough = seq;
        } else if (seq > comparedThrough) {
            if (!comparedHoleLogged) {
                comparedHoleLogged = true;
                System.err.println("[PROJECTOR] source " + currentSource + " holds no record journalSeq="
                        + (comparedThrough + 1) + " (next is " + seq + "), so its stored row is not compared; "
                        + "projector_epoch_high_water stays unpublished in this epoch and the money journal is not "
                        + "purged past what was published before. Compare the members' money journals");
            }
            return;
        }
        if (comparedThrough == resumedFrom) {
            publishHighWater();
        }
    }

    /** The last check before the high-water is published: rows below the source's first record can be missing too. */
    private void publishHighWater() {
        final long missing;
        try {
            missing = store.firstMissing(resumedFrom);
        } catch (final SQLException e) {
            if (PostgresMoneyJournalStore.INSUFFICIENT_PRIVILEGE.equals(e.getSQLState())) {
                parkUnreadableMark("the rows up to journalSeq=" + resumedFrom + " cannot be counted", e);
                return;
            }
            state.pgFlushFailures++;
            throw new IllegalStateException("postgres count failed (the epoch counts again): " + e.getMessage(), e);
        }
        if (missing == 0) {
            state.epochHighWater = resumedFrom;
            return;
        }
        park("MISSING_ROWS", "*** HALTED - MONEY HISTORY INCOMPLETE *** no row is stored for money journal record "
                + "journalSeq=" + missing + ", below the high-water " + resumedFrom + ", and retention did not delete it; "
                + "source " + currentSource + " no longer holds the record. Nothing is projected and the money journal is "
                + "not purged; a restart alone parks here again. Keep this database as evidence, and restart the "
                + "projector on an empty one if a member's journal still holds every record from the first, else on a "
                + "backup from before the row went missing. If the oldest rows were deleted on purpose, the owner "
                + "records that with money_history_adopt_v2.");
    }

    /** Nothing of the conflicting batch is committed and no row is changed; only a repair of one side ends it. */
    private void parkConflict(final MoneyJournalRecord r, final String stored) {
        state.payloadConflicts++;
        park("PAYLOAD_CONFLICT", "*** HALTED - PAYLOAD_CONFLICT *** money journal record journalSeq="
                + r.journalSeq() + " from source " + currentSource + " differs from what Postgres holds: "
                + "journal=" + r + " stored=" + stored + " | nothing is projected past it and no stored row was "
                + "changed; a restart alone parks here again. Compare every member's money journal at this journalSeq. "
                + "One member differs from the others: take it out of PROJECTOR_CORE_JOURNAL_ARCHIVES until it is rebuilt, "
                + "and restart. The members agree and the stored row differs: when the core says CORE_BEHIND with "
                + "cause MONEY_AHEAD this was to be expected, the exchange is closed for good and goes on through a "
                + "restore, and nothing in the database is repaired by hand. Otherwise keep this database as evidence, and "
                + "restart the projector on an empty one if the journal still holds every record from the first, else on "
                + "a backup from before the difference.");
    }

    /**
     * The retention mark for a duplicate with no stored row. A mark this login may not read is not a failure that a
     * retry heals: it parks the projector (null), instead of an epoch that fails every second.
     */
    private PostgresMoneyJournalStore.PrunedMark readPrunedMark(final MoneyJournalRecord missing) throws SQLException {
        try {
            return store.prunedMark();
        } catch (SQLException e) {
            if (!PostgresMoneyJournalStore.INSUFFICIENT_PRIVILEGE.equals(e.getSQLState())) {
                throw e;
            }
            duplicates.clear();
            parkUnreadableMark("money journal record journalSeq=" + missing.journalSeq() + " from source "
                    + currentSource + " has no stored row", e);
            return null;
        }
    }

    private void parkUnreadableMark(final String what, final SQLException e) {
        park("RETENTION_MARK", "*** HALTED - RETENTION MARK UNREADABLE *** " + what + ", and this login may not read "
                + "money_journal_pruned (" + e.getMessage() + "), so it cannot be told what retention deleted. The "
                + "retention migration must be applied as the projector's own login (the owner of money_journal); fix "
                + "the ownership or grant SELECT on money_journal_pruned, then restart the projector.");
    }

    private void park(final String reason, final String text) {
        state.haltReason = reason;
        state.halted = true;
        pending.clear(); // uncommitted records are re-read after the restart; nothing past the fault is committed
        System.err.println("[PROJECTOR] " + text + " " + state.render());
    }

    /**
     * Compare the queued duplicates, then commit the pending batch. On success advance the in-memory
     * progress. On failure count it, drop the PG-connected flag and THROW: the batch rolled back, the
     * epoch tears down and retries from the unchanged Postgres high-water (never skip). Preserves
     * journalSeq order: the batch was built in order and committed atomically, so the high-water only
     * ever advances over committed records. A conflict found by the comparison, or by the insert itself,
     * parks the projector and commits nothing.
     */
    private void flush() {
        compareQueuedDuplicates();
        if (state.halted || pending.isEmpty()) {
            return;
        }
        try {
            store.project(pending);
            state.connectedToPg = true;
            state.rowsProjected += pending.size();
            state.lastLogPosition = pending.get(pending.size() - 1).logPosition(); // before the number: see the field
            state.lastJournalSeq = pending.get(pending.size() - 1).journalSeq();
            pending.clear();
            if (state.lastJournalSeq > gapHighWater) {
                clearGap(); // another source filled the gap
            }
        } catch (PostgresMoneyJournalStore.RowConflict e) {
            parkConflict(e.record, e.stored.toString());
        } catch (PostgresMoneyJournalStore.MarketRefused e) {
            park("MARKET", "*** HALTED - MONEY JOURNAL MARKET REFUSED *** " + e.getMessage() + "; record " + e.record
                    + " from source " + currentSource + " | the journal and the markets of this database "
                    + "(money_market_asset, money_catalog) do not fit each other, and which assets a settle moved is never "
                    + "guessed. Nothing of the batch is projected; a restart alone parks here again. Compare the markets "
                    + "with the core's recorded configuration and PROJECTOR_MARKET_ASSETS. If the first start had the "
                    + "wrong markets, restart the projector on an empty database with the right ones.");
        } catch (SQLException e) {
            state.pgFlushFailures++;
            state.connectedToPg = false;
            throw new IllegalStateException("postgres flush failed (batch kept for retry): "
                    + e.getMessage(), e);
        }
    }

    private void maybeLogStatus() {
        final long wallMs = System.currentTimeMillis();
        if (wallMs - lastStatusLogMs >= STATUS_LOG_INTERVAL_MS) {
            lastStatusLogMs = wallMs;
            System.out.println("[PROJECTOR] " + state.render());
        }
    }

    private static void sleep(final long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
