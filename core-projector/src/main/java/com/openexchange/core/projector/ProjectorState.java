// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

/**
 * Cross-thread observable projector state: written by the projector agent thread, read by the
 * metrics server and the periodic status log. Volatile single-writer fields, no locks needed
 * (mirrors the settlement bridge's BridgeState).
 */
public final class ProjectorState {
    /** The genesis stored in the database and set for this projector; zero until the start has checked it. */
    public volatile long genesisId;

    public volatile boolean halted;
    /**
     * Why the projector parked (empty while it runs): a gap on every source, a payload conflict, a refused version, a
     * retention mark its login may not read, a projection schema without a column this build writes (SCHEMA), a
     * row missing below the high-water (MISSING_ROWS).
     */
    public volatile String haltReason = "";
    /** True while a Postgres connection is usable (flips false on a flush failure / connect error). */
    public volatile boolean connectedToPg;
    public volatile String journalSource = "";
    /** Why nothing is read from {@link #journalSource} now: its recordings do not say up to where they hold; else empty. */
    public volatile String sourceWait = "";
    /** No stored high-water of this epoch is compared with the journal yet. */
    public static final long NOT_COMPARED = -1;
    /**
     * Postgres high-water (MAX(journal_seq)) of the current epoch, {@link #NOT_COMPARED} until the stored rows up to
     * it were compared with the journal: a reader purges journal records at or below it.
     */
    public volatile long epochHighWater = NOT_COMPARED;
    /** {@link #lastLogPosition} and {@link #commitsDurably}: not read, or there is nothing to read. */
    public static final long UNKNOWN = -1;
    /**
     * The core log position of the newest stored movement, never below the one {@link #lastJournalSeq} names: raised
     * before it, lowered after it. {@link #UNKNOWN} on an empty history.
     */
    public volatile long lastLogPosition = UNKNOWN;
    /** 1 when what the writer's session commits survives a power loss, 0 when a setting of it says otherwise. */
    public volatile long commitsDurably = UNKNOWN;
    /** The first movement this history has: 1, or what an operator recorded after the database was lost. */
    public volatile long historyFirstSeq = 1;
    /** From when this history is complete; 0 while it begins at the first movement. */
    public volatile long historyFirstTimeUs;
    /** journalSeq of the last record durably committed to Postgres; lower again when the database lost rows. */
    public volatile long lastJournalSeq;
    public volatile long rowsProjected;
    /** Records at or below the high-water: never inserted, each compared with its stored rows. */
    public volatile long duplicateRecords;
    /** Duplicates whose stored rows differed (or were missing): each one parks the projector. */
    public volatile long payloadConflicts;
    /** Duplicates with no stored row that age-based retention deleted (at or below its mark): accepted, not compared. */
    public volatile long prunedRecords;
    /** Epochs ended on a gap of one source so that the next source is read before parking. */
    public volatile long sourceSwitches;
    /** Records of a journal version or version 2 layout this projector does not read (each one parks the projector). */
    public volatile long versionRefusals;
    public volatile long gapsDetected;
    /** True while a gap one source showed is neither filled by another source nor parked on. */
    public volatile boolean gapPending;
    /** The Postgres high-water right below the pending gap (meaningful while {@link #gapPending}). */
    public volatile long gapPendingHighWater;
    /**
     * How many records the stored high-water is above the newest one in any member's journal, once that has lasted; 0
     * otherwise.
     */
    public volatile long journalBehindRecords;
    public volatile long epochs;
    public volatile long errors;
    /** Journal-source stalls/losses detected (image lost, never connected, stopped-and-stuck). */
    public volatile long sourceStalls;
    /** Bytes recorded in the followed journal recording not yet delivered to the projector. */
    public volatile long sourceBacklogBytes;
    /** Postgres flush failures (a flush that threw); each keeps the batch pending for retry. */
    public volatile long pgFlushFailures;

    /** The projector's own session with the core is open and registered ({@link CoreSession}). */
    public volatile boolean coreConnected;
    /** Start checks the core announced as open. */
    public volatile int startChecksOpen;
    public volatile long startCheckReports;
    /** Answers not given: the database could not be read, or cannot tell. */
    public volatile long startCheckReadFailures;

    public String render() {
        return "projector{halted=" + halted + (halted ? " reason=" + haltReason : "") + " pgConnected=" + connectedToPg
                + " source=" + journalSource + (sourceWait.isEmpty() ? "" : " waits=[" + sourceWait + "]")
                + " epochHwm=" + (epochHighWater == NOT_COMPARED ? "not-compared" : epochHighWater)
                + " lastJournalSeq=" + lastJournalSeq
                + (historyFirstSeq > 1 ? " historyBeginsAt=" + historyFirstSeq : "")
                + (commitsDurably == 0 ? " commitsNotDurable" : "")
                + " rowsProjected=" + rowsProjected + " duplicates=" + duplicateRecords
                + " conflicts=" + payloadConflicts + " pruned=" + prunedRecords + " switches=" + sourceSwitches
                + " versionRefusals=" + versionRefusals
                + " gaps=" + gapsDetected + (gapPending ? " gapPendingAbove=" + gapPendingHighWater : "")
                + (journalBehindRecords > 0 ? " journalBehind=" + journalBehindRecords : "")
                + " epochs=" + epochs + " errors=" + errors
                + " stalls=" + sourceStalls + " backlog=" + sourceBacklogBytes
                + " pgFlushFailures=" + pgFlushFailures
                + " coreConnected=" + coreConnected + " startChecksOpen=" + startChecksOpen + "}";
    }
}
