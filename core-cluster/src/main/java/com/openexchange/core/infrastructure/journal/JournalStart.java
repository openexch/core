// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.core.infrastructure.archive.JournalRecordings;

/**
 * Where a journal's writer begins: known once the member has loaded its state. The service thread gives it, the writer
 * waits for it, because a recording's name says where the recording starts.
 */
final class JournalStart {

    private final String title;
    private volatile JournalRecordings.Name first;

    JournalStart(final String title) {
        this.title = title;
    }

    /** Service thread, once, after the state is loaded and before the first append. */
    void at(final long firstJournalSeq, final long genesisId) {
        if (first != null) {
            throw new IllegalStateException("the " + title + " starts at " + firstJournalSeq + " after it started at "
                    + first);
        }
        first = new JournalRecordings.Name(firstJournalSeq, genesisId);
    }

    /** Null until {@link #at}. */
    JournalRecordings.Name first() {
        return first;
    }
}
