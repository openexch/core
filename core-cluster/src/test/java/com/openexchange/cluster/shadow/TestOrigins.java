// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

/** Records where a copy a test wrote straight into an archive stands for (kit package, core TEST sources only). */
public final class TestOrigins {

    private TestOrigins() {
    }

    /** As this member's own writer records its copy. */
    public static void written(final ShadowOrigins origins, final ShadowEntry copy) {
        origins.written(copy.recordingId(), copy.alias());
        require(origins, copy);
    }

    /** As the puller records a copy it fetched from {@code source}. */
    public static void pulled(final ShadowOrigins origins, final ShadowEntry copy, final String source) {
        origins.pulled(copy.recordingId(), copy.alias(), source);
        require(origins, copy);
    }

    /** As the puller handles a copy it fetched from {@code source}, which is not its producer's own archive. */
    public static void relayed(final ShadowOrigins origins, final ShadowEntry copy, final String source) {
        origins.pulled(copy.recordingId(), copy.alias(), source);
        if (origins.of(copy) != null) {
            throw new IllegalArgumentException("its producer's own archive: " + copy);
        }
    }

    private static void require(final ShadowOrigins origins, final ShadowEntry copy) {
        if (origins.of(copy) == null) {
            throw new IllegalArgumentException("not its producer's own archive: " + copy);
        }
    }
}
