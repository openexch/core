// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.TestClusterTime;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * The two cluster time units the unit-time rows run on: milliseconds with every scenario time as written, and
 * microseconds (the production unit) with every scenario time times 1000: clock values and a client's GTD instant,
 * which a client sends in cluster units. Durations ({@code LIMITS orderTtlMs=}) stay as written. A row passes on both or
 * names its unit.
 */
enum UnitRows {
    MILLISECONDS(ClusterTime.of(TimeUnit.MILLISECONDS), 1L),
    MICROSECONDS(TestClusterTime.US, 1_000L);

    final ClusterTime time;
    /** Cluster units per scenario millisecond. */
    final long scale;

    UnitRows(final ClusterTime time, final long scale) {
        this.time = time;
        this.scale = scale;
    }

    /** A runner on this unit with {@code lines} applied. */
    CoreScenarioRunner run(final List<String> lines) {
        final CoreScenarioRunner r = CoreScenarioRunner.newRunner(time, scale);
        r.execAll(lines);
        return r;
    }

    /** The last rendered event whose text contains {@code needle}; fails naming the unit when there is none. */
    static String last(final CoreScenarioRunner r, final String needle, final String why) {
        final List<String> events = r.renderedEvents();
        for (int i = events.size() - 1; i >= 0; i--) {
            if (events.get(i).contains(needle)) {
                return events.get(i);
            }
        }
        throw new AssertionError(why + ": no event with '" + needle + "' in " + events);
    }

    static Object[][] parameters() {
        return new Object[][]{{MILLISECONDS}, {MICROSECONDS}};
    }
}
