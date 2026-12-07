// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

import org.junit.Test;

import java.io.IOException;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * multiplyFits exists only in this repository's copy of FixedPoint, so it has no cases in the
 * shared parity vectors. Its contract is that it answers exactly whether multiply succeeds; this
 * checks that against every multiply case of the shared vectors (the overflow bands around 2^63
 * and 2^64 included) and a few cases written out.
 */
public class FixedPointMultiplyFitsTest {

    private static final long S = FixedPoint.SCALE_FACTOR;

    @Test
    public void agreesWithEveryMultiplyVector() throws IOException {
        int checked = 0;
        int overflows = 0;
        for (List<String> c : FixedPointParityVectorsTest.cases()) {
            if (!c.get(0).equals("multiply")) {
                continue;
            }
            final long a = Long.parseLong(c.get(1));
            final long b = Long.parseLong(c.get(2));
            final boolean fits = c.get(3).equals("=");
            if (!fits) {
                overflows++;
            }
            assertEquals("multiplyFits(" + a + ", " + b + ")", fits, FixedPoint.multiplyFits(a, b));
            checked++;
        }
        assertTrue("multiply vectors checked: " + checked, checked > 3000);
        assertTrue("overflowing multiply vectors checked: " + overflows, overflows > 500);
    }

    @Test
    public void writtenOutCases() {
        assertTrue(FixedPoint.multiplyFits(0, Long.MIN_VALUE));
        assertTrue(FixedPoint.multiplyFits(3_037_000_500L, 3_037_000_500L)); // raw product overflows, result fits
        assertTrue(FixedPoint.multiplyFits(Long.MAX_VALUE, S));               // Long.MAX_VALUE exactly
        assertTrue(FixedPoint.multiplyFits(Long.MIN_VALUE, S));               // Long.MIN_VALUE exactly
        assertTrue(FixedPoint.multiplyFits(S, Long.MIN_VALUE));
        assertEquals(false, FixedPoint.multiplyFits(Long.MIN_VALUE, -S));     // +2^63
        assertEquals(false, FixedPoint.multiplyFits(Long.MAX_VALUE, S + 1));
        assertEquals(false, FixedPoint.multiplyFits(Long.MIN_VALUE, S + 1));
        assertEquals(false, FixedPoint.multiplyFits(Long.MIN_VALUE, Long.MIN_VALUE));
        assertEquals(false, FixedPoint.multiplyFits(Long.MAX_VALUE, Long.MAX_VALUE));
    }
}
