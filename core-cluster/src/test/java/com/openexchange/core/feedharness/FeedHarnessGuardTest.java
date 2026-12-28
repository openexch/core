// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.feedharness;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.jar.JarFile;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The harness stays out of every runtime path. No production source imports
 * the harness; the production classes and jar carry no harness class; the pump imports no archive client; the
 * production code's identity ({@code main_tree_id}) is a content id anyone can recompute from a commit; and a built
 * harness jar names the content ids its consumers check. Nothing here pins a commit: a production change needs no bump.
 */
public class FeedHarnessGuardTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    /** The core repository root (surefire runs in the module directory). */
    static Path root() {
        Path p = Path.of(System.getProperty("user.dir")).toAbsolutePath();
        while (p != null && !Files.isRegularFile(p.resolve("core-cluster/pom.xml"))) {
            p = p.getParent();
        }
        if (p == null) {
            throw new IllegalStateException("no core root above " + System.getProperty("user.dir"));
        }
        return p;
    }

    /** Production sources under {@code <module>/src/main/} that name the harness (the R1 violations). */
    public static List<String> harnessReferencesInMain(final Path repo) throws IOException {
        final List<String> bad = new ArrayList<>();
        try (Stream<Path> modules = Files.list(repo)) {
            for (final Path m : modules.toList()) {
                final Path main = m.resolve("src/main");
                if (!Files.isDirectory(main)) {
                    continue;
                }
                try (Stream<Path> files = Files.walk(main)) {
                    for (final Path f : files.filter(x -> x.toString().endsWith(".java")).toList()) {
                        final String text = Files.readString(f, StandardCharsets.UTF_8);
                        if (text.contains("com.openexchange.core.feedharness") || text.contains("CoreApplyRunner")) {
                            bad.add(repo.relativize(f).toString());
                        }
                    }
                }
            }
        }
        return bad;
    }

    @Test
    public void noProductionSourceImportsTheHarness() throws Exception {
        assertEquals("R1: production sources naming the harness", List.of(), harnessReferencesInMain(root()));
    }

    /** The RED as a check: a probe import in a scratch main class is found (recorded in evidence, never in the tree). */
    @Test
    public void aProbeImportInAScratchMainClassIsFound() throws Exception {
        final Path repo = tmp.newFolder("repo").toPath();
        final Path probe = repo.resolve("core-cluster/src/main/java/com/openexchange/core/Probe.java");
        Files.createDirectories(probe.getParent());
        Files.writeString(probe, "package com.openexchange.core;\nimport com.openexchange.core.feedharness.FeedHarnessMain;\n"
                + "final class Probe { }\n");
        assertEquals(List.of("core-cluster/src/main/java/com/openexchange/core/Probe.java"), harnessReferencesInMain(repo));
    }

    @Test
    public void theProductionClassesCarryNoHarnessClass() throws Exception {
        final Path classes = root().resolve("core-cluster/target/classes");
        assertTrue("target/classes exists", Files.isDirectory(classes));
        assertTrue("no feedharness package in the production classes",
                !Files.exists(classes.resolve("com/openexchange/core/feedharness")));
        assertTrue("no CoreApplyRunner in the production classes", !Files.exists(
                classes.resolve("com/openexchange/core/infrastructure/persistence/CoreApplyRunner.class")));
        final Path jar = root().resolve("core-cluster/target/core-cluster.jar");
        if (Files.isRegularFile(jar)) {
            try (JarFile j = new JarFile(jar.toFile())) {
                final long harness = j.stream().filter(e -> e.getName().contains("feedharness")
                        || e.getName().contains("CoreApplyRunner") || e.getName().startsWith("com/match/")).count();
                assertEquals("the production core-cluster.jar carries no harness class and no match-common", 0, harness);
            }
        }
    }

    @Test
    public void thePumpImportsNoArchiveClient() throws Exception {
        final Path pump = root().resolve("core-cluster/src/test/java/com/openexchange/core/feedharness/ReferencePump.java");
        final String text = Files.readString(pump, StandardCharsets.UTF_8);
        assertTrue("the pump reads no archive", !text.contains("io.aeron.archive"));
        assertTrue("and uses no T1 journal host", !text.contains("T1Journal"));
    }

    /**
     * {@code main_tree_id} is the sha256 of the sorted {@code <path> <blob id>} lines and nothing else: consumers recompute
     * it from a commit with the same function, so its definition is pinned here.
     */
    @Test
    public void theMainTreeIdIsTheSha256OfTheSortedPathBlobLines() {
        final Map<String, String> tree = new java.util.HashMap<>();
        tree.put("b/src/main/r/y.xml", "ccee8c9dd249f92899b9c3783a75992dc335317c");
        tree.put("a/src/main/X.java", "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391");
        assertEquals(EXPECTED_TINY_ID, MainTree.id(new java.util.TreeMap<>(tree)));
        tree.put("a/src/main/X.java", "e69de29bb2d1d6434b8b29ae775ad8c2e48c5392");
        assertTrue("a changed blob changes the id", !EXPECTED_TINY_ID.equals(MainTree.id(new java.util.TreeMap<>(tree))));
    }

    /** {@code printf 'a/src/main/X.java e69de29...\nb/src/main/r/y.xml ccee8c9...\n' | sha256sum} (full ids above). */
    static final String EXPECTED_TINY_ID = "050e834533ca7bf670bd39e68a574513899408effde76d73e72aab30ea443eca";

    /**
     * The id the jar records for its working tree is the id anyone gets from the commit: {@link MainTree#atRef} of HEAD
     * equals {@link MainTree#workingTree} while no production file differs from HEAD (a CI checkout; skipped, and
     * reported, in a tree with uncommitted production changes).
     */
    @Test
    public void theWorkingTreesIdIsItsCommitsId() throws Exception {
        final List<String> changed = new ArrayList<>();
        for (final String line : MainTree.git(root(), null, "status", "--porcelain", "--untracked-files=all").split("\n")) {
            if (line.length() > 3 && MainTree.isMain(line.substring(3))) {
                changed.add(line.substring(3));
            }
        }
        org.junit.Assume.assumeTrue("production files differ from HEAD: " + changed, changed.isEmpty());
        final Map<String, String> work = MainTree.workingTree(root());
        assertTrue("non-vacuous: the working tree has main files", work.size() > 100);
        assertEquals(MainTree.atRef(root(), "HEAD"), work);
        assertEquals(MainTree.id(MainTree.atRef(root(), "HEAD")), MainTree.id(work));
    }

    /** The harness jar (when the feed-harness profile built it) names the content ids its consumers pin. */
    @Test
    public void aBuiltHarnessJarNamesItsPins() throws Exception {
        final Path jar = root().resolve("core-cluster/target/core-feed-harness.jar");
        org.junit.Assume.assumeTrue("the feed-harness profile built the jar", Files.isRegularFile(jar));
        try (JarFile j = new JarFile(jar.toFile())) {
            assertEquals("com.openexchange.core.feedharness.FeedHarnessMain",
                    j.getManifest().getMainAttributes().getValue("Main-Class"));
            assertEquals("Add-Opens", FeedHarnessJarBuilder.ADD_OPENS,
                    j.getManifest().getMainAttributes().getValue("Add-Opens"));
            final Properties p = new Properties();
            try (InputStream s = j.getInputStream(j.getEntry(FeedHarnessMain.PROPERTIES_RESOURCE))) {
                p.load(s);
            }
            assertEquals(FeedFiles.sha256Hex(Files.readAllBytes(root().resolve(
                    "core-common/src/main/resources/sbe/money-schema.xml"))), p.getProperty("money_schema_sha256"));
            assertEquals(FeedHarnessMain.JOURNAL_SCHEMA_SHA256, p.getProperty("me_journal_schema_sha256"));
            assertEquals(MainTree.id(MainTree.workingTree(root())), p.getProperty("main_tree_id"));
            assertEquals("no commit pin in the jar", null, p.getProperty("main_tree_ref"));
            assertEquals("1.0-runtime.20261225.journalv3.g9b0205a", p.getProperty("match_journal_version"));
            assertTrue("the jar carries match-common's schema 4", j.getEntry(FeedHarnessMain.JOURNAL_SCHEMA_RESOURCE) != null);
            assertTrue("and the production main", j.getEntry("com/openexchange/core/Main.class") != null);
        }
    }

    /**
     * The built jar starts with plain {@code java -jar} and no JVM flag ({@code Add-Opens} in the manifest),
     * for {@code random} and {@code serve}. The RED as a check: the same jar with the attribute removed fails on its
     * first buffer access (agrona's UnsafeApi), exit 70.
     */
    @Test
    public void theJarStartsWithPlainJavaJar() throws Exception {
        final Path jar = root().resolve("core-cluster/target/core-feed-harness.jar");
        org.junit.Assume.assumeTrue("the feed-harness profile built the jar", Files.isRegularFile(jar));
        assertEquals("random, plain java -jar", 0, plain(jar, "random", "3", "500", tmp.newFolder("r").toString()));
        assertEquals("serve, plain java -jar (QUIT)", 0, plainServe(jar));
        final Path stripped = tmp.getRoot().toPath().resolve("stripped.jar");
        stripAddOpens(jar, stripped);
        assertEquals("without Add-Opens the first buffer access fails: 70", 70, plain(stripped, "random", "3", "500",
                tmp.newFolder("r2").toString()));
    }

    static int plain(final Path jar, final String... args) throws Exception {
        final List<String> cmd = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", jar.toString()));
        cmd.addAll(List.of(args));
        final Process p = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        assertTrue(p.waitFor(120, java.util.concurrent.TimeUnit.SECONDS));
        return p.exitValue();
    }

    static int plainServe(final Path jar) throws Exception {
        final Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-jar",
                jar.toString(), "serve").redirectError(ProcessBuilder.Redirect.DISCARD).start();
        p.getOutputStream().write(CoreServe.request(CoreServe.QUIT, new byte[0]));
        p.getOutputStream().close();
        final byte[] reply = p.getInputStream().readAllBytes();
        assertTrue(p.waitFor(60, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals("BYE", CoreServe.QUIT | 0x80, reply[4] & 0xFF);
        return p.exitValue();
    }

    /** A copy of the jar whose manifest has no Add-Opens attribute. */
    static void stripAddOpens(final Path from, final Path to) throws Exception {
        try (java.util.zip.ZipFile z = new java.util.zip.ZipFile(from.toFile());
             java.util.zip.ZipOutputStream out = new java.util.zip.ZipOutputStream(Files.newOutputStream(to))) {
            final var en = z.entries();
            while (en.hasMoreElements()) {
                final java.util.zip.ZipEntry e = en.nextElement();
                byte[] b = z.getInputStream(e).readAllBytes();
                if (e.getName().equals("META-INF/MANIFEST.MF")) {
                    final java.util.jar.Manifest m = new java.util.jar.Manifest(new java.io.ByteArrayInputStream(b));
                    m.getMainAttributes().remove(new java.util.jar.Attributes.Name("Add-Opens"));
                    final java.io.ByteArrayOutputStream mb = new java.io.ByteArrayOutputStream();
                    m.write(mb);
                    b = mb.toByteArray();
                }
                out.putNextEntry(new java.util.zip.ZipEntry(e.getName()));
                out.write(b);
                out.closeEntry();
            }
        }
    }
}
