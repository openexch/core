// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

/**
 * A snapshot image of another cluster time unit than the one the restoring engine is bound to, or an image restored
 * into an engine with no unit bound ({@link BalanceSnapshotCodec}): refused by name, before any state is applied. A
 * member halts on it as a cluster time halt ({@code cluster-time-unit}); a replica or a tool refuses the image.
 */
public final class ClusterTimeUnitRefused extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    ClusterTimeUnitRefused(final String text) {
        super(text);
    }
}
