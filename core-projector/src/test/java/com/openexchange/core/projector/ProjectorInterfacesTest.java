// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.Test;

import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;

/**
 * The money-read-db version the package manifest declares is the balance movements view the packaged migrations
 * leave behind: replay every CREATE and DROP of {@code gateway_balance_movements_v<N>} in migration order.
 */
public class ProjectorInterfacesTest {

    private static final Pattern VIEW = Pattern.compile(
            "\\b(CREATE(?:\\s+OR\\s+REPLACE)?|DROP)\\s+VIEW\\s+(?:IF\\s+EXISTS\\s+)?gateway_balance_movements_v(\\d+)\\b",
            Pattern.CASE_INSENSITIVE);

    @Test
    public void moneyReadDbIsTheBalanceMovementsViewTheMigrationsLeave() {
        final TreeSet<Integer> views = new TreeSet<>();
        for (final ProjectorSchema.Migration m : ProjectorSchema.packaged()) {
            final String sql = m.sql().replaceAll("--[^\\n]*", "");
            final Matcher v = VIEW.matcher(sql);
            while (v.find()) {
                final int n = Integer.parseInt(v.group(2));
                if (v.group(1).toUpperCase().startsWith("DROP")) {
                    views.remove(n);
                } else {
                    views.add(n);
                }
            }
        }
        assertEquals(new TreeSet<>(java.util.List.of(ProjectorInterfaces.MONEY_READ_DB)), views);
        assertEquals(Map.of("money-read-db", ProjectorInterfaces.MONEY_READ_DB), ProjectorInterfaces.provides());
    }
}
