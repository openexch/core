// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.config;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** The one integer parser of a setting: trimmed, and a refusal that names the setting and the value. */
public class IntegerSettingTest {

    private static String refused(final org.junit.function.ThrowingRunnable parse) {
        return assertThrows(IllegalArgumentException.class, parse).getMessage();
    }

    @Test
    public void aNumberParsesTrimmed() {
        assertEquals(4201, IntegerSetting.parseInt("BALANCE_FEED_STREAM_ID", " 4201 "));
        assertEquals(-1, IntegerSetting.parseInt("X", "-1"));
        assertEquals(60_000L, IntegerSetting.parseLong("PROJECTOR_GAP_UNFILLED_PARK_MS", "60000"));
    }

    @Test
    public void anythingElseIsRefusedNamingTheSetting() {
        assertEquals("BALANCE_FEED_STREAM_ID=42x: not an integer",
                refused(() -> IntegerSetting.parseInt("BALANCE_FEED_STREAM_ID", " 42x ")));
        assertEquals("TRANSPORT_MTU=: not an integer", refused(() -> IntegerSetting.parseInt("TRANSPORT_MTU", "  ")));
        assertEquals("TRANSPORT_MTU=: not an integer", refused(() -> IntegerSetting.parseInt("TRANSPORT_MTU", null)));
        assertEquals("PROJECTOR_METRICS_PORT=99999999999: not an integer",
                refused(() -> IntegerSetting.parseInt("PROJECTOR_METRICS_PORT", "99999999999")));
        assertEquals("PROJECTOR_GAP_UNFILLED_PARK_MS=1m: not an integer",
                refused(() -> IntegerSetting.parseLong("PROJECTOR_GAP_UNFILLED_PARK_MS", "1m")));
    }
}
