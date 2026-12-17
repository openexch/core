// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assume.assumeTrue;

/**
 * The money check's read role (V006) over a throwaway Postgres with the packaged migrations applied: a login that is a
 * member of oe_money_check_reader reads money_catalog, money_journal, money_journal_pruned and money_journal_pruned_totals, and
 * nothing else; it writes none of them.
 */
public class MoneyCheckReaderTest {

    private static final List<String> READ = List.of("money_catalog", "money_journal", "money_journal_pruned",
            "money_journal_pruned_totals");

    private ProjectorProcesses procs;

    @Before
    public void setUp() throws Exception {
        procs = new ProjectorProcesses();
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (Connection c = DriverManager.getConnection(procs.jdbcUrl("core"), "core", "")) {
            c.createStatement().execute("CREATE ROLE mc_login LOGIN; GRANT oe_money_check_reader TO mc_login");
        }
    }

    @After
    public void tearDown() throws Exception {
        if (procs != null) {
            procs.close();
        }
    }

    @Test
    public void theRoleReadsOnlyTheRequiredTables() throws Exception {
        try (Connection c = DriverManager.getConnection(procs.jdbcUrl("core"), "mc_login", "")) {
            for (final String table : READ) {
                c.createStatement().executeQuery("SELECT count(*) FROM " + table).close();
            }
            for (final String other : List.of("money_journal_leg", "money_market_asset", "money_journal_leg_asset",
                    "gateway_balance_movements_v2")) {
                assertRefused(c, "SELECT 1 FROM " + other + " LIMIT 1");
            }
            for (final String table : READ) {
                assertRefused(c, "DELETE FROM " + table);
                assertRefused(c, "TRUNCATE " + table);
            }
        }
        try (Connection c = DriverManager.getConnection(procs.jdbcUrl("core"), "core", "");
             ResultSet rs = c.createStatement().executeQuery(
                     "SELECT table_name, privilege_type FROM information_schema.role_table_grants "
                             + "WHERE grantee = 'oe_money_check_reader' ORDER BY table_name, privilege_type")) {
            final List<String> grants = new ArrayList<>();
            while (rs.next()) {
                grants.add(rs.getString(1) + ":" + rs.getString(2));
            }
            assertEquals(List.of("money_catalog:SELECT", "money_journal:SELECT", "money_journal_pruned:SELECT",
                    "money_journal_pruned_totals:SELECT"), grants);
        }
    }

    @Test
    public void catalogIsBoundOnceBeforeReplay() throws Exception {
        try (Connection db = DriverManager.getConnection(procs.jdbcUrl("core"), "core", "")) {
            var catalog = ProjectorCatalog.parse("71", "1:0,2:1,3:2,4:3,5:4,6:5,7:6,0:7");
            catalog.bind(db);
            catalog.bind(db);
            assertEquals("2|1", procs.query("SELECT base_asset_id,quote_asset_id FROM money_market_asset WHERE market_id=2"));
            assertEquals("0|7", procs.query("SELECT base_asset_id,quote_asset_id FROM money_market_asset WHERE market_id=8"));
            org.junit.Assert.assertThrows(ProjectorSchema.Refused.class,
                    () -> ProjectorCatalog.parse("72", "0:1").bind(db));
            org.junit.Assert.assertThrows(ProjectorSchema.Refused.class,
                    () -> ProjectorCatalog.parse("71", null).bind(db));
            procs.query("UPDATE money_market_asset SET quote_asset_id=0 WHERE market_id=2");
            org.junit.Assert.assertThrows(ProjectorSchema.Refused.class, () -> catalog.bind(db));
        }
    }

    private static void assertRefused(final Connection c, final String sql) {
        try {
            c.createStatement().execute(sql);
            throw new AssertionError("the money check's role may: " + sql);
        } catch (final SQLException e) {
            assertEquals(sql + ": " + e.getMessage(), "42501", e.getSQLState());
        }
    }
}
