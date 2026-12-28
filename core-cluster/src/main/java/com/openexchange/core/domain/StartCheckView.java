// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/** A read-only view of the open start checks and of the CORE_BEHIND record; valid during the sink call only. */
public interface StartCheckView {

    /** Part bits of {@link #openParts} and {@link #olderParts}: {@code 1 << part code}. */
    int PART_MATCH = 1;
    int PART_MONEY = 2;
    int PART_OPERATOR = 4;

    /** The open checks, oldest first. */
    int openChecks();

    long checkTerm(int index);

    long checkTimeUs(int index);

    /**
     * The parts that have not passed for the newest check; 0 when no check is open. {@link #PART_OPERATOR} is in it as long
     * as a check is open: its pass is the last one and closes every check.
     */
    int openParts();

    /** Those of {@link #openParts} whose latest answer is older than this core. */
    int olderParts();

    /** More checks came up than the list holds: only the operator can pass the parts. */
    boolean checksDropped();

    CoreBehindCause behindCause();

    /** Why every new deposit is refused and has to be sent again: START_CHECK or CORE_BEHIND; null = deposits are taken. */
    RejectReason depositWait();

    long behindSeq();

    long behindOrderId();

    long behindSinceUs();
}
