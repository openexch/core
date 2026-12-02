// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The packaged migrations as the applier reads them (no database): what the jar carries, the statements of a file
 * without its own BEGIN and COMMIT, and the refusals that need no database.
 */
public class ProjectorSchemaTest {

    @Test
    public void theJarCarriesV001ToV005InOrderWithTheirSha256() {
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        assertEquals(ProjectorProcesses.PROJECTOR_MIGRATIONS, packaged.stream().map(ProjectorSchema.Migration::name)
                .toList());
        for (int i = 0; i < packaged.size(); i++) {
            assertEquals(i + 1, packaged.get(i).version());
            assertTrue(packaged.get(i).sha256().matches("[0-9a-f]{64}"));
        }
        // the sha256 of the file's bytes (lower-case hex), the form every applier of the record uses
        final ProjectorSchema.Migration m = ProjectorSchema.migration("V001__x.sql",
                "abc".getBytes(StandardCharsets.UTF_8));
        assertEquals("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", m.sha256());
    }

    @Test
    public void aFilesOwnBeginAndCommitAreLeftOutAndNothingElse() {
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        for (final ProjectorSchema.Migration m : packaged) {
            for (final String s : m.statements()) {
                final String head = s.replaceAll("--[^\n]*", "").strip().toUpperCase(java.util.Locale.ROOT);
                assertFalse(m.name() + ": " + head, head.equals("BEGIN") || head.equals("COMMIT"));
            }
        }
        final List<String> v004 = packaged.get(3).statements();
        assertEquals("V004: the ALTER and the index", 2, v004.size());
        assertTrue(v004.get(0).strip().startsWith("ALTER TABLE money_journal"));
        // a dollar-quoted body is one statement, its semicolons included
        final List<String> v005 = packaged.get(4).statements();
        assertTrue(v005.stream().anyMatch(s -> s.contains("DO $$") && s.contains("RAISE EXCEPTION 'cluster time "
                + "migration refused: % movements") && s.contains("END IF;")));
        assertEquals("SET LOCAL lock_timeout = '5s'", v005.get(0).replaceAll("--[^\n]*", "").strip());
    }

    @Test
    public void theStatementSplitterKeepsQuotesCommentsAndDollarQuotesWhole() {
        final List<String> s = ProjectorSchema.statements("V001__t.sql", """
                -- a; comment
                CREATE TABLE t (a TEXT DEFAULT 'x;y', "b;c" INT); /* block; /* nested; */ still; */
                CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $body$ BEGIN RETURN 1; END $body$;
                SELECT $1x, 'it''s; fine';
                """);
        assertEquals(3, s.size());
        assertTrue(s.get(0).contains("'x;y', \"b;c\" INT)"));
        assertTrue(s.get(1).contains("RETURN 1; END $body$"));
        assertTrue(s.get(2).contains("'it''s; fine'"));
    }

    @Test
    public void transactionControlOtherThanTheWrappingPairIsRefused() {
        assertEquals(List.of("\nSELECT 1"), ProjectorSchema.statements("V001__t.sql", "BEGIN;\nSELECT 1;\nCOMMIT;\n"));
        for (final String sql : List.of("SELECT 1;\nCOMMIT;\n", "BEGIN;\nSELECT 1;\n",
                "BEGIN;\nCOMMIT;\nSELECT 1;\n", "SELECT 1;\nROLLBACK;\n", "START TRANSACTION;\nSELECT 1;\nCOMMIT;\n",
                "BEGIN;\nSAVEPOINT a;\nCOMMIT;")) {
            final ProjectorSchema.Refused r = assertThrows(sql, ProjectorSchema.Refused.class,
                    () -> ProjectorSchema.statements("V001__t.sql", sql));
            assertTrue(r.getMessage(), r.getMessage().startsWith("money schema refused: V001__t.sql controls its "
                    + "transaction"));
            assertEquals(78, r.exitCode());
        }
        assertThrows(ProjectorSchema.Refused.class, () -> ProjectorSchema.statements("V001__t.sql", "SELECT $$x;"));
        assertThrows(ProjectorSchema.Refused.class, () -> ProjectorSchema.statements("V001__t.sql", "SELECT 'x;"));
    }

    @Test
    public void aJarWithAGapOrAMisnamedFileIsRefused() {
        assertThrows(ProjectorSchema.Refused.class, () -> ProjectorSchema.migration("V1_x.sql", new byte[0]));
        final List<ProjectorSchema.Migration> gap = List.of(
                ProjectorSchema.migration("V001__a.sql", "SELECT 1;".getBytes(StandardCharsets.UTF_8)),
                ProjectorSchema.migration("V003__c.sql", "SELECT 1;".getBytes(StandardCharsets.UTF_8)));
        final ProjectorSchema.Refused r = assertThrows(ProjectorSchema.Refused.class,
                () -> ProjectorSchema.migrate(null, gap, line -> { }));
        assertTrue(r.getMessage(), r.getMessage().contains("not V001 to V002 without a gap (found V003__c.sql"));
    }

    @Test
    public void onlyFailuresARestartMayFixAreTransient() {
        for (final String state : List.of("08006", "40001", "40P01", "53300", "57014", "57P01", "55P03")) {
            assertTrue(state, ProjectorSchema.transientFailure(new SQLException("x", state)));
        }
        assertTrue("no state: the driver lost the connection", ProjectorSchema.transientFailure(new SQLException("x")));
        for (final String state : List.of("P0001", "23514", "42501", "42P07", "42703")) {
            assertFalse(state, ProjectorSchema.transientFailure(new SQLException("x", state)));
        }
    }
}
