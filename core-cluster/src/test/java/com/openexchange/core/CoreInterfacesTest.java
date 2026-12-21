// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.config.PackageDescription;
import com.openexchange.core.infrastructure.persistence.CoreMemberCompat;
import com.openexchange.core.infrastructure.status.ConfigStatusJson;
import org.junit.Test;
import org.w3c.dom.Element;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The package manifest is written from {@link CoreInterfaces}: what it provides must be the versions the code speaks,
 * its settings the strict reader's accepted names, and the ranges in {@code interfaces.json} (the repository root) the
 * floors and ceilings of the code that reads them.
 */
public class CoreInterfacesTest {

    private static final Pattern RANGE = Pattern.compile("\"([a-z0-9-]+)\"\\s*:\\s*\\[\\s*(\\d+)\\s*,\\s*(\\d+)\\s*]");

    private static int schemaVersionAttribute(final String resource) throws Exception {
        final DocumentBuilderFactory f = DocumentBuilderFactory.newInstance();
        f.setNamespaceAware(true);
        f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        try (InputStream in = CoreInterfacesTest.class.getResourceAsStream(resource)) {
            final Element root = f.newDocumentBuilder().parse(in).getDocumentElement();
            return Integer.parseInt(root.getAttribute("version"));
        }
    }

    @Test
    public void providesTheVersionsTheCodeSpeaks() throws Exception {
        final int money = com.openexchange.core.infrastructure.generated.MessageHeaderDecoder.SCHEMA_VERSION;
        final int orderJournal =
                com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderDecoder.SCHEMA_VERSION;
        // the generated codecs and the schema files the manifest's money sha is taken from agree
        assertEquals(money, schemaVersionAttribute("/sbe/money-schema.xml"));
        assertEquals(orderJournal, schemaVersionAttribute("/sbe/order-journal-schema.xml"));

        final int[] behaviours = CoreConfigStateMachine.SUPPORTED_BEHAVIOR_VERSIONS;

        final Map<String, Integer> expected = new TreeMap<>();
        expected.put("money-wire", money);
        expected.put("order-journal", orderJournal);
        expected.put("cluster-auth", CoreInterfaces.CLUSTER_AUTH);
        expected.put("core-behaviour", Arrays.stream(behaviours).max().orElseThrow());
        expected.put("aeron-protocol", CoreInterfaces.AERON_PROTOCOL);
        expected.put("config-status", Integer.parseInt(ConfigStatusJson.FORMAT.replace("oe-config-status/", "")));
        expected.put("engine-http", CoreInterfaces.ENGINE_HTTP);
        assertEquals(expected, CoreInterfaces.provides());
    }

    @Test
    public void clusterAuthIsTheVersionOfTheKitsSessionHello() {
        final ClusterCredentials c = new ClusterCredentials(ClusterSessionClass.ADMIN, 7, new byte[32]);
        assertEquals(CoreInterfaces.CLUSTER_AUTH, c.sessionSupplier().encodedCredentials()[0]);
        assertEquals(CoreInterfaces.CLUSTER_AUTH, c.archiveSupplier().encodedCredentials()[0]);
    }

    /**
     * aeron-protocol 1 is Aeron 1.54.3 with cluster codecs schema 111 version 18 and archive codecs schema 101 version
     * 14. An Aeron upgrade fails here: when the other repositories' clients cannot speak the new wire, bump
     * {@link CoreInterfaces#AERON_PROTOCOL} and the ranges that read it; then record the new release here.
     */
    @Test
    public void aeronProtocolIsThePinnedAeronRelease() {
        assertEquals(1, CoreInterfaces.AERON_PROTOCOL);
        assertEquals("1.54.3", io.aeron.AeronVersion.VERSION);
        assertEquals(111, io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_ID);
        assertEquals(18, io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_VERSION);
        assertEquals(101, io.aeron.archive.codecs.MessageHeaderDecoder.SCHEMA_ID);
        assertEquals(14, io.aeron.archive.codecs.MessageHeaderDecoder.SCHEMA_VERSION);
    }

    /**
     * engine-http 1 is these metric names, which the money check reads from every member's {@code /metrics}. A name
     * that goes or changes meaning fails here: bump {@link CoreInterfaces#ENGINE_HTTP} and record the new set.
     */
    @Test
    public void engineHttpIsTheMetricNamesOtherRepositoriesRead() throws Exception {
        assertEquals(1, CoreInterfaces.ENGINE_HTTP);
        final StringBuilder sources = new StringBuilder();
        try (java.util.stream.Stream<Path> files = Files.walk(Path.of("src", "main", "java"))) {
            for (final Path f : (Iterable<Path>) files.filter(p -> p.toString().endsWith(".java"))::iterator) {
                sources.append(Files.readString(f));
            }
        }
        for (final String name : List.of("core_journal_seq", "core_pending_commands", "core_release_backlog",
                "core_member_id", "core_catalog_genesis_id", "core_catalog_assets", "core_money_journal_enabled")) {
            assertTrue(name + " is not served", Pattern.compile("\"" + name + "[\" ]").matcher(sources).find());
        }
    }

    @Test
    public void settingsAreTheEnvironmentNamesTheStrictReaderAccepts() {
        final TreeSet<String> expected = new TreeSet<>();
        for (final String name : CoreSettingNames.accepted()) {
            if (name.startsWith("CORE_")) {
                expected.add(name);
            }
        }
        assertEquals(List.of("CORE_"), CoreSettingNames.ENV_PREFIXES);
        assertFalse(expected.isEmpty());
        assertTrue(expected.contains("CORE_ROLE"));
        assertEquals(List.copyOf(expected), CoreInterfaces.settings());
    }

    @Test
    public void mainPrintsTheDescriptionOnOneLine() {
        final PrintStream out = System.out;
        final ByteArrayOutputStream buf = new ByteArrayOutputStream();
        System.setOut(new PrintStream(buf, true, StandardCharsets.UTF_8));
        try {
            CoreInterfaces.main(new String[0]);
        } finally {
            System.setOut(out);
        }
        assertEquals(PackageDescription.json(CoreInterfaces.provides(), CoreInterfaces.settings()) + "\n",
                buf.toString(StandardCharsets.UTF_8).replace(System.lineSeparator(), "\n"));
    }

    @Test
    public void interfacesJsonRangesAreTheFloorsAndCeilingsInTheCode() throws Exception {
        final String text = Files.readString(Path.of("..", "interfaces.json"));
        final Map<String, int[]> requires = new TreeMap<>();
        final Matcher m = RANGE.matcher(text);
        while (m.find()) {
            requires.put(m.group(1), new int[]{Integer.parseInt(m.group(2)), Integer.parseInt(m.group(3))});
        }
        // every range in the file is checked below: a new one needs its check here
        assertEquals(new TreeSet<>(List.of("aeron-protocol", "core-behaviour", "money-wire")), requires.keySet());

        // the money schema versions a member decodes and replays: the ingress floor and the jar's wire ceiling
        assertArrayEquals(new int[]{CoreMemberCompat.wireFloor(), CoreMemberCompat.wireTop()},
                requires.get("money-wire"));

        // the replicated behaviour version the core runs: the supported set, which must have no gap
        final int[] behaviours = CoreConfigStateMachine.SUPPORTED_BEHAVIOR_VERSIONS.clone();
        Arrays.sort(behaviours);
        for (int i = 1; i < behaviours.length; i++) {
            assertEquals("supported behaviour versions have a gap", behaviours[i - 1] + 1, behaviours[i]);
        }
        assertArrayEquals(new int[]{behaviours[0], behaviours[behaviours.length - 1]}, requires.get("core-behaviour"));

        assertArrayEquals(new int[]{CoreInterfaces.AERON_PROTOCOL, CoreInterfaces.AERON_PROTOCOL},
                requires.get("aeron-protocol"));
    }
}
