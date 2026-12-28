// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/** A read-only view of the hold and the seal of the exchange; valid during the sink call only. */
public interface ExchangeHoldView {

    /** A trading command or an orphan cancel has no answer. */
    int MISSING_COMMANDS = 1;
    /** A release has no confirmation: more trades of an answered command may be on their way. */
    int MISSING_RELEASES = 2;
    /** A start check is open, or the match engine reported journal entries this core has not read. */
    int MISSING_START_CHECK = 4;
    int MISSING_CORE_BEHIND = 8;
    int MISSING_FEED_HALTED = 16;
    int MISSING_MONEY_JOURNAL_OFF = 32;

    ExchangeState state();

    /** Empty while OPEN. */
    String restoreId();

    /** Empty when no hold was lifted. */
    String lastLiftedRestoreId();

    /** Empty unless SEALED. */
    String successorBranch();

    long heldAtUs();

    long heldLogPosition();

    long heldMoneySeq();

    long sealedAtUs();

    long sealedLogPosition();

    long sealedMoneySeq();

    /** The money journal sequence now. */
    long moneySeq();

    long feedCursor();

    int pendingCommands();

    int pendingReleases();

    /** What is missing now ({@code MISSING_*}), in every state. */
    int missing();

    /** What the seal accepted; 0 unless SEALED. */
    int acceptedMissing();
}
