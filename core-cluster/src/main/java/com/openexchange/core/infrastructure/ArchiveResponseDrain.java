// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;

import java.util.function.Consumer;

/**
 * Reads what the archive sent to a client that has nothing to ask for a long time. The archive pings every control
 * session and sends the signals of the session's own recordings; when nobody reads them the response window (half a term)
 * fills up and the archive ends the session, so the owner's next request fails.
 */
public final class ArchiveResponseDrain {

    /** How often an owner reads: far below the time a window takes to fill, far above the cost of an empty poll. */
    public static final long INTERVAL_NS = 1_000_000_000L;
    /** One call stays bounded on the owner's thread; a poll takes up to ten messages and the rest waits for the next call. */
    private static final int MAX_POLLS = 128;

    private ArchiveResponseDrain() {
    }

    /**
     * Reads until nothing is left or the bound is reached. Call it from the thread that uses the client, or under the
     * lock of the client's context, and never while a request of that client waits for its answer.
     *
     * @param errors gets the text of every error response that was waiting
     * @return false when the session is gone: the client is unusable and its owner replaces it before the next request
     */
    public static boolean drain(final AeronArchive archive, final Consumer<String> errors) {
        final Subscription responses = archive.controlResponsePoller().subscription();
        for (int polls = 0; polls < MAX_POLLS; polls++) {
            if (archive.state() != AeronArchive.State.CONNECTED || !responses.isConnected()) {
                return false;
            }
            final long before = position(responses);
            final String error = archive.pollForErrorResponse();
            if (archive.state() != AeronArchive.State.CONNECTED) {
                return false;
            }
            if (error != null) {
                errors.accept(error);
            }
            if (position(responses) == before) {
                return true;
            }
        }
        return true;
    }

    private static long position(final Subscription responses) {
        final Image image = responses.imageCount() == 0 ? null : responses.imageAtIndex(0);
        return image == null ? -1 : image.position();
    }
}
