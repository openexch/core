// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.config;

import org.junit.Test;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class PackageDescriptionTest {

    @Test
    public void sortedCompactJson() {
        assertEquals("{\"provides\":{\"a-b\":2,\"money-wire\":12},\"settings\":[\"CORE_A\",\"CORE_B\"]}",
                PackageDescription.json(Map.of("money-wire", 12, "a-b", 2), List.of("CORE_B", "CORE_A", "CORE_A")));
        assertEquals("{\"provides\":{},\"settings\":[]}", PackageDescription.json(Map.of(), List.of()));
    }

    @Test
    public void refusesABadNameVersionOrSetting() {
        assertThrows(IllegalArgumentException.class, () -> PackageDescription.json(Map.of("Money_Wire", 1), List.of()));
        assertThrows(IllegalArgumentException.class, () -> PackageDescription.json(Map.of("money-wire", 0), List.of()));
        assertThrows(IllegalArgumentException.class, () -> PackageDescription.json(Map.of(), List.of("core.role")));
        assertThrows(IllegalArgumentException.class, () -> PackageDescription.json(Map.of(), List.of("A\"B")));
    }
}
