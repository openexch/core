// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.metrics.CoreMetricsBody;

import java.lang.reflect.Method;

/** The metrics page a member's service serves, rendered in place, without its HTTP endpoint (tests only). */
public final class ImagesPage {

    private ImagesPage() {
    }

    public static String of(final CoreClusteredService service) {
        try {
            final Method body = CoreClusteredService.class.getDeclaredMethod("metricsBody");
            body.setAccessible(true);
            return ((CoreMetricsBody)body.invoke(service)).render();
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }
}
