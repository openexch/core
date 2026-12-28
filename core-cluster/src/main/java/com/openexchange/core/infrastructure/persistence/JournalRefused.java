// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

/** A journal of this member does not go with the state it restored; the message says what to do. The exit is 78. */
class JournalRefused extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    JournalRefused(final String message) {
        super(message);
    }
}
