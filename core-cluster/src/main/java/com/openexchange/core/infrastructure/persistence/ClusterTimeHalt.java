// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

/**
 * A {@code [CLUSTER-TIME]} halt of the service: already logged, latched and ran the FATAL seam (callers only rethrow
 * it). Its own class so that the restore path ({@code ShadowRestore}) can recognise it without depending on the
 * service.
 */
final class ClusterTimeHalt extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    ClusterTimeHalt(final String text) {
        super(text);
    }
}
