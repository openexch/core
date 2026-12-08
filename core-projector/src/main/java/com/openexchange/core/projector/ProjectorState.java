// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

/**
 * Cross-thread observable projector state: written by the projector agent thread, read by the
 * metrics server and the periodic status log. Volatile single-writer fields, no locks needed
 * (mirrors the settlement bridge's BridgeState).
 */
public final class ProjectorState {

    public volatile boolean halted;
    /**
     * Why the projector parked (empty while it runs): a gap on every source, a payload conflict, a refused version, a
     * retention mark its login may not read, a projection schema without a column this build writes (SCHEMA), a money
     * history in Postgres that went below what this process committed (HISTORY_RESET).
     */
    public volatile String haltReason = "";
    /** True while a Postgres connection is usable (flips false on a flush failure / connect error). */
    public volatile boolean connectedToPg;
    public volatile String journalSource = "";
    /**
     * The journal cursor a retention pusher reads, as ONE immutable snapshot replaced whole: a scraper that reads it once
     * gets a genesis id, a high-water and a last journalSeq that belonged together. Plain fields could pair the
     * high-water of one history with the genesis of another. {@link Cursor#UNBOUND} until the first epoch has read the
     * Postgres high-water and attached to a journal source, and again after a history reset was refused.
     */
    public volatile Cursor cursor = Cursor.UNBOUND;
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
    public volatile long epochs;
    public volatile long errors;
    /** Journal-source stalls/losses detected (image lost, never connected, stopped-and-stuck). */
    public volatile long sourceStalls;
    /** Bytes recorded in the followed journal recording not yet delivered to the projector. */
    public volatile long sourceBacklogBytes;
    /** Postgres flush failures (a flush that threw); each keeps the batch pending for retry. */
    public volatile long pgFlushFailures;

    /**
     * What the projector has durably applied, and of which genesis.
     *
     * @param genesisId      the genesis id of the core money journal this projector follows
     *                       ({@code PROJECTOR_CORE_GENESIS_ID}); {@link #NONE} when the setting is unset or the projector
     *                       is not bound. The money journal's records carry no genesis id, so this is the genesis the
     *                       projector was started for, not one read from the records.
     * @param epochHighWater the Postgres high-water (MAX(journal_seq)) as read at the start of the current epoch
     * @param lastJournalSeq the journalSeq of the last record this process durably committed to Postgres, never below
     *                       the high-water it bound to ({@link #NONE} before the first bind)
     */
    public record Cursor(long genesisId, long epochHighWater, long lastJournalSeq) {
        /** The value of every field before the projector has bound to a journal (and of an unknown genesis). */
        public static final long NONE = -1L;
        /** Not bound: no field is a cursor. */
        public static final Cursor UNBOUND = new Cursor(NONE, NONE, NONE);

        public boolean bound() {
            return epochHighWater >= 0;
        }

        /** The highest journalSeq this process saw durably stored in Postgres: the history may never go below it. */
        public long committed() {
            return Math.max(epochHighWater, lastJournalSeq);
        }

        Cursor withHighWater(final long hwm) {
            return new Cursor(genesisId, hwm, Math.max(lastJournalSeq, hwm));
        }

        Cursor withLast(final long seq) {
            return new Cursor(genesisId, epochHighWater, seq);
        }
    }

    public String render() {
        final Cursor c = cursor;
        return "projector{halted=" + halted + (halted ? " reason=" + haltReason : "") + " pgConnected=" + connectedToPg
                + " source=" + journalSource
                + " genesis=" + c.genesisId()
                + " epochHwm=" + c.epochHighWater()
                + " lastJournalSeq=" + c.lastJournalSeq()
                + " rowsProjected=" + rowsProjected + " duplicates=" + duplicateRecords
                + " conflicts=" + payloadConflicts + " pruned=" + prunedRecords + " switches=" + sourceSwitches
                + " versionRefusals=" + versionRefusals
                + " gaps=" + gapsDetected + (gapPending ? " gapPendingAbove=" + gapPendingHighWater : "")
                + " epochs=" + epochs + " errors=" + errors
                + " stalls=" + sourceStalls + " backlog=" + sourceBacklogBytes
                + " pgFlushFailures=" + pgFlushFailures + "}";
    }
}
