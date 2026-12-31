// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.core.application.engine.config.BehaviourTable;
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
import java.security.MessageDigest;
import java.util.HexFormat;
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

        final Map<String, Integer> expected = new TreeMap<>();
        expected.put("money-wire", money);
        expected.put("order-journal", orderJournal);
        expected.put("cluster-auth", CoreInterfaces.CLUSTER_AUTH);
        expected.put("core-behaviour", BehaviourTable.CURRENT.newest().behaviour());
        expected.put("aeron-protocol", CoreInterfaces.AERON_PROTOCOL);
        expected.put("cluster-consensus", CoreInterfaces.CLUSTER_CONSENSUS);
        expected.put("config-status", Integer.parseInt(ConfigStatusJson.FORMAT.replace("oe-config-status/", "")));
        expected.put("engine-http", CoreInterfaces.ENGINE_HTTP);
        expected.put("market-worst-price-sent", 1);
        expected.put("egress-total-bound", 1);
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
     * cluster-consensus is told by the consensus module classes on the class path: the version string is 1.54.3 with the
     * official Aeron too.
     */
    @Test
    public void clusterConsensusNamesTheConsensusModuleThisJarCarries() throws Exception {
        assertEquals(2, CoreInterfaces.CLUSTER_CONSENSUS);
        int classes = 0;
        for (final String line : Files.readAllLines(Path.of("..", ".github", "scripts", "member-aeron.sha256"))) {
            final String[] f = line.split(" ");
            if (f[0].equals("2")) {
                try (InputStream in = io.aeron.AeronVersion.class.getResourceAsStream("/" + f[2])) {
                    assertEquals(f[2], f[1], HexFormat.of().formatHex(
                            MessageDigest.getInstance("SHA-256").digest(in.readAllBytes())));
                }
                classes++;
            }
        }
        assertEquals(5, classes);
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
        assertEquals(new TreeSet<>(List.of("aeron-protocol", "core-behaviour", "market-worst-price-bound", "money-wire")), requires.keySet());

        // the money schema versions a member decodes and replays: the ingress floor and the jar's wire ceiling
        assertArrayEquals(new int[]{CoreMemberCompat.wireFloor(), CoreMemberCompat.wireTop()},
                requires.get("money-wire"));

        // the replicated behaviour version the core runs: the supported set, which must have no gap
        final int[] behaviours = BehaviourTable.CURRENT.behaviours();
        for (int i = 1; i < behaviours.length; i++) {
            assertEquals("supported behaviour versions have a gap", behaviours[i - 1] + 1, behaviours[i]);
        }
        assertArrayEquals(new int[]{behaviours[0], behaviours[behaviours.length - 1]}, requires.get("core-behaviour"));

        assertArrayEquals(new int[]{CoreInterfaces.AERON_PROTOCOL, CoreInterfaces.AERON_PROTOCOL},
                requires.get("aeron-protocol"));

        // the matching engine must keep to the worst price this core sends
        assertArrayEquals(new int[]{1, 1}, requires.get("market-worst-price-bound"));
    }

    /** egress-total-bound 1: a setting with this name bounds what all queues hold together, and the bound is served. */
    @Test
    public void egressTotalBoundIsTheSettingAndItsMetric() throws Exception {
        assertEquals(1, CoreInterfaces.EGRESS_TOTAL_BOUND);
        assertEquals("core.egress.total.capacity.bytes", com.openexchange.core.infrastructure.publisher.EgressMemory.TOTAL_SETTING);
        assertEquals("what the memory limit of a member holds for them", 256L << 20,
                com.openexchange.core.infrastructure.publisher.EgressMemory.TOTAL_DEFAULT);
        assertTrue(Files.readString(Path.of("src", "main", "java", "com", "openexchange", "core", "infrastructure", "persistence",
                "CoreClusteredService.java")).contains("\"core_egress_held_limit_bytes\""));
    }

    /** market-worst-price-sent 1: a MARKET create on the wire carries its worst price, 5 % beyond the quote it takes. */
    @Test
    public void marketWorstPriceSentIsThePriceOfAMarketCreate() {
        assertEquals(1, CoreInterfaces.MARKET_WORST_PRICE_SENT);
        final com.openexchange.core.determinism.CoreReplica r = new com.openexchange.core.determinism.CoreReplica();
        for (final String line : List.of("CLOCK 1700000000000", "V3GENESIS", "GATE market=0 open=1",
                "DEPOSIT u=2 asset=1 amt=10.0", "MARKETTICK market=1 bid=100.0 ask=101.0 ver=1 epoch=24301",
                "CREATE u=2 market=1 side=1 type=1 qty=1.0 rid=1")) {
            r.apply(line);
        }
        assertTrue(r.events().toString(), r.events().stream().anyMatch(
                e -> e.startsWith("MEDISPATCH ") && e.contains(" kind=CREATE ") && e.contains(" type=1 side=1 px=9500000000 ")));
    }
}
