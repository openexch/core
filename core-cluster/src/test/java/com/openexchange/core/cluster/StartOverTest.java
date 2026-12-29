// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.JUnitCore;

import static org.junit.Assert.assertEquals;

/** Only a lost answer after an unasked change of leader starts a test over. */
public class StartOverTest {
    private static int runs;

    @Test
    public void aLostAnswerAfterAnUnaskedChangeStartsOver() {
        assertEquals("green in the second run", 0, failures(LostOnce.class));
        assertEquals(2, runs);
    }

    @Test
    public void itStaysAFailureWhenEveryRunLosesOne() {
        assertEquals(1, failures(LostEachTime.class));
        assertEquals(3, runs);
    }

    @Test
    public void aLostAnswerUnderTheLeadersTheTestAskedForFailsAtOnce() {
        assertEquals(1, failures(LostWithoutAChange.class));
        assertEquals(1, runs);
    }

    @Test
    public void aWrongValueFailsAtOnce() {
        assertEquals(1, failures(WrongValue.class));
        assertEquals(1, runs);
    }

    @Test
    public void aWrongValueInALaterRunFailsToo() {
        assertEquals(1, failures(WrongLater.class));
        assertEquals(2, runs);
    }

    private static int failures(final Class<?> test) {
        runs = 0;
        return new JUnitCore().run(test).getFailureCount();
    }

    /** A new instance for each run, or the second one fails. */
    public abstract static class Sample {
        @Rule
        public final StartOver startOver = new StartOver();
        private int used;

        final void lost(final boolean unasked) {
            assertEquals("a fresh instance", 1, ++used);
            HoldMembers.unasked += unasked ? 1 : 0;
            throw new HoldMembers.NoAnswer("lost");
        }
    }

    public static final class LostOnce extends Sample {
        @Test
        public void t() {
            if (++runs == 1) {
                lost(true);
            }
        }
    }

    public static final class LostEachTime extends Sample {
        @Test
        public void t() {
            ++runs;
            lost(true);
        }
    }

    public static final class LostWithoutAChange extends Sample {
        @Test
        public void t() {
            ++runs;
            lost(false);
        }
    }

    public static final class WrongValue extends Sample {
        @Test
        public void t() {
            ++runs;
            HoldMembers.unasked++;
            assertEquals(1, 2);
        }
    }

    public static final class WrongLater extends Sample {
        @Test
        public void t() {
            if (++runs == 1) {
                lost(true);
            }
            assertEquals(1, 2);
        }
    }
}
