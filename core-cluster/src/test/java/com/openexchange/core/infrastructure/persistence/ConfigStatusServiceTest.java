// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.Market;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.status.ConfigStatus;
import com.openexchange.core.infrastructure.status.ConfigStatusWriter;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@code config-status.json} through the service: written after the genesis CoreConfig, after every accepted
 * CoreConfig, CoreLimitsSet and RiskConfigSet and after a snapshot load, with exactly the recorded config, the entry's
 * log position and its cluster time; never on order or money traffic, nor on a refused, duplicate or stale config. A
 * writer that fails or hangs changes nothing in the cluster: the same frames give the same replies and the same
 * snapshot bytes, and the failure is counted on {@code core_config_status_write_failures_total}.
 */
public class ConfigStatusServiceTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    static final long TICK = 500_000;
    static final long MIN = 500_000;
    static final long MAX = 100_000_000_000_000L;
    static final long LOT = 1_000;
    static final String MAX_LONG = "\"9223372036854775807\"";
    static final String BUILD = "test-build";
    static final long WRITTEN_AT = 42L;

    /** The risk row keys after marketId, in document order: the whole RiskConfigSet record. */
    static final String[] RISK_KEYS = {"riskConfigVersion", "minQuantity", "maxQuantity", "minNotional", "maxNotional",
            "priceCollarBps", "maxOrdersPerSec", "maxOrdersPerMin", "maxOpenOrders", "maxPositionPerMarket",
            "marketBuySlippageBps"};

    /** The genesis record of every market (the engine's boot defaults, version 0). */
    static String[] genesisRisk() {
        return new String[] {"0", "1", MAX_LONG, "0", MAX_LONG, "2000", "100", "1000", "500", MAX_LONG, "500"};
    }

    /** CoreFrameEncoders.riskConfig's record at {@code version} with perSec 50, maxOpen 100, collar 1000. */
    static String[] riskSet(final long version) {
        return new String[] {Long.toString(version), "1", "100000000000000", "0", MAX_LONG, "1000", "50", "1500", "100",
                MAX_LONG, "500"};
    }

    /**
     * The document written by hand from the commands the test sent (not from the code under test): the compiled assets,
     * the CoreConfig rows at {@link #TICK}/{@link #MIN}/{@link #MAX}/{@link #LOT}, the risk rows and the limits.
     */
    static String expected(final int member, final long configVersion, final Long appliedAt, final Long logPosition,
                           final String[][] risk, final long limitsVersion, final long orderTtl, final long moneyTtl, final int ring) {
        return expected(member, configVersion, false, appliedAt, logPosition, risk, limitsVersion, orderTtl, moneyTtl, ring);
    }

    static String expected(final int member, final long configVersion, final boolean journal, final Long appliedAt,
                           final Long logPosition, final String[][] risk, final long limitsVersion, final long orderTtl,
                           final long moneyTtl, final int ring) {
        final StringBuilder b = new StringBuilder();
        b.append("{\"format\":\"oe-config-status/1\",\"engine\":\"core\",\"member\":").append(member)
                .append(",\"build\":\"").append(BUILD).append("\",\"genesisId\":").append(CoreFrameStory.GENESIS)
                .append(",\"configVersion\":").append(configVersion).append(",\"behaviourVersion\":5,\"maxWireVersion\":")
                .append(com.openexchange.core.infrastructure.generated.MessageHeaderEncoder.SCHEMA_VERSION)
                .append(",\"moneyJournalEnabled\":").append(journal)
                .append(",\"appliedAt\":")
                .append(appliedAt).append(",\"logPosition\":").append(logPosition).append(",\"writtenAt\":").append(WRITTEN_AT)
                .append(",\"assets\":[");
        for (final Asset a : Asset.values()) {
            b.append(a.id() == 0 ? "" : ",").append("{\"assetId\":").append(a.id()).append(",\"code\":\"").append(a.name())
                    .append("\",\"scale\":8}");
        }
        b.append("],\"markets\":[");
        for (int i = 0; i < Market.ALL.length; i++) {
            final Market m = Market.ALL[i];
            b.append(i == 0 ? "" : ",").append("{\"marketId\":").append(m.marketId()).append(",\"symbol\":\"").append(m.symbol())
                    .append("\",\"baseAssetId\":").append(m.baseAsset().id()).append(",\"quoteAssetId\":").append(m.quoteAsset().id())
                    .append(",\"tickSize\":").append(TICK).append(",\"minPrice\":").append(MIN).append(",\"maxPrice\":").append(MAX)
                    .append(",\"lotSize\":").append(LOT).append('}');
        }
        b.append("],\"risk\":[");
        for (int i = 0; i < Market.ALL.length; i++) {
            final String[] r = risk[i];
            b.append(i == 0 ? "" : ",").append("{\"marketId\":").append(Market.ALL[i].marketId());
            for (int k = 0; k < RISK_KEYS.length; k++) {
                b.append(",\"").append(RISK_KEYS[k]).append("\":").append(r[k]);
            }
            b.append('}');
        }
        b.append("],\"limits\":{\"limitsVersion\":").append(limitsVersion).append(",\"orderRequestTtlMs\":").append(orderTtl)
                .append(",\"moneyRequestTtlMs\":").append(moneyTtl).append(",\"orderEventRingCapacity\":").append(ring)
                .append(",\"maxRememberedRequests\":").append(limitsVersion == 0 ? 0 : com.openexchange.core.determinism.V3Genesis.REMEMBERED)
                .append(",\"maxUsers\":").append(limitsVersion == 0 ? 0 : com.openexchange.core.determinism.V3Genesis.USERS)
                .append(",\"maxOpenOrders\":").append(limitsVersion == 0 ? 0 : com.openexchange.core.determinism.V3Genesis.OPEN_ORDERS).append("},\"meBinding\":null}");
        return b.toString();
    }

    static String[][] allGenesisRisk() {
        final String[][] out = new String[Market.ALL.length][];
        Arrays.fill(out, genesisRisk());
        return out;
    }

    /** A rig whose service hands its values to a real writer on a temp directory. */
    final class Fixture {
        final ServiceEgressRig rig = new ServiceEgressRig();
        final Path dir;
        final ConfigStatusWriter writer;
        final ServiceEgressRig.RecSession admin;

        Fixture() throws IOException {
            this(ConfigStatusWriter.ATOMIC);
        }

        Fixture(final ConfigStatusWriter.FileReplace io) throws IOException {
            dir = tmp.newFolder().toPath();
            writer = io == null ? null : new ConfigStatusWriter(dir, -1, () -> BUILD, () -> WRITTEN_AT, io);
            if (writer != null) {
                rig.service.configStatusWriter(writer);
            }
            admin = rig.registered(11, SessionClass.ADMIN);
        }

        /** Send an ADMIN frame; returns the frame-end position it was applied at. */
        long admin(final byte[] frame) {
            rig.send(admin, frame);
            return rig.position;
        }

        long adopt() {
            return admin(rig.enc.coreConfig(rig.nextCorr(), 1, 5, TICK, MIN, MAX, LOT));
        }

        String file() throws Exception {
            awaitIdle();
            return Files.readString(dir.resolve(ConfigStatusWriter.FILE_NAME));
        }

        void awaitIdle() throws InterruptedException {
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!writer.idle()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("writer busy");
                }
                Thread.sleep(1);
            }
        }

        void close() {
            if (writer != null) {
                writer.close();
            }
        }
    }

    @Test
    public void riskDigestMatchesTheTwoMarketCatalogVector() {
        final var rows = List.of(
                new ConfigStatus.RiskRow(1, 1, 100_000, MAX, 0, Long.MAX_VALUE, 5_000, 1_000, 30_000, 5_000, Long.MAX_VALUE, 100),
                new ConfigStatus.RiskRow(2, 1, 100, MAX, 0, Long.MAX_VALUE, 5_000, 1_000, 30_000, 5_000, Long.MAX_VALUE, 100));
        final var config = new ConfigStatus(7_301_000_000_000_002L, 1, 5, 12, true, null, null, List.of(), List.of(),
                rows, 1, 60_000, 900_000, 65_536, 1_000_000, 1_000_000, 1_000_000, null);
        assertEquals("cfdc435ad43f3491d1bc801e92690ec0403c251af613a73bd999c9d34e35e8d4", config.riskDigest());
    }

    private static String riskToken(final CoreClusteredService service) {
        return Arrays.stream(service.probe().detail().split(" ")).filter(t -> t.startsWith("riskSha256="))
                .findFirst().orElseThrow();
    }

    @Test
    public void probeReportsAcceptedRiskWithoutDependingOnAFileWriter() throws Exception {
        final Fixture f = new Fixture(null);
        assertEquals("riskSha256=none", riskToken(f.rig.service));
        f.adopt();
        final String before = riskToken(f.rig.service);
        assertTrue(before.matches("riskSha256=[0-9a-f]{64}"));
        f.admin(f.rig.enc.riskConfig(f.rig.nextCorr(), 3, 2, 50, 100, 1_000));
        final String after = riskToken(f.rig.service);
        assertNotEquals(before, after);
        assertEquals("riskSha256=" + ConfigStatus.of(f.rig.engine().configReport(), null, null).riskDigest(), after);
        f.admin(f.rig.enc.riskConfig(f.rig.nextCorr(), 3, 2, 50, 1, 1_000)); // stale, same version
        assertEquals(after, riskToken(f.rig.service));
    }

    @Test
    public void theGenesisCoreConfigWritesTheRecordedConfigAtItsEntry() throws Exception {
        final Fixture f = new Fixture();
        try {
            assertFalse("nothing before the genesis", Files.exists(f.dir.resolve(ConfigStatusWriter.FILE_NAME)));
            assertEquals("a virgin member hands nothing over", 0, f.writer.submitted());
            final long p = f.adopt();
            assertEquals(1, f.writer.submitted());
            assertEquals(expected(-1, 1, f.rig.now, p, allGenesisRisk(), 0, 60_000, 900_000, 65_536), f.file());
            assertEquals("the file holds what the engine recorded",
                    1, f.rig.engine().coreConfig().recorded().configVersion);
        } finally {
            f.close();
        }
    }

    @Test
    public void everyAcceptedConfigCommandRewritesAndARefusedDuplicateOrStaleOneDoesNot() throws Exception {
        final Fixture f = new Fixture();
        try {
            f.adopt();
            long submitted = f.writer.submitted();

            f.rig.now += 1_000;
            final long pLimits = f.admin(f.rig.enc.limits(f.rig.nextCorr(), 1, 60_000, 120_000, 1_024));
            assertEquals("CoreLimitsSet ACCEPT", ++submitted, f.writer.submitted());
            assertEquals(expected(-1, 1, f.rig.now, pLimits, allGenesisRisk(), 1, 60_000, 120_000, 1_024), f.file());

            f.admin(f.rig.enc.limits(f.rig.nextCorr(), 1, 60_000, 120_000, 1_024)); // DUPLICATE
            f.admin(f.rig.enc.limits(f.rig.nextCorr(), 1, 70_000, 120_000, 1_024)); // STALE
            f.admin(f.rig.enc.limits(f.rig.nextCorr(), 2, 0, 120_000, 1_024));      // INVALID
            assertEquals("a duplicate, stale or invalid CoreLimitsSet writes nothing", submitted, f.writer.submitted());

            f.rig.now += 1_000;
            final long pRisk = f.admin(f.rig.enc.riskConfig(f.rig.nextCorr(), 3, 2, 50, 100, 1_000));
            assertEquals("RiskConfigSet ACCEPT", ++submitted, f.writer.submitted());
            final String[][] risk = allGenesisRisk();
            risk[1] = riskSet(3);
            assertEquals(expected(-1, 1, f.rig.now, pRisk, risk, 1, 60_000, 120_000, 1_024), f.file());

            f.admin(f.rig.enc.riskConfig(f.rig.nextCorr(), 3, 2, 50, 100, 1_000)); // DUPLICATE
            f.admin(f.rig.enc.riskConfig(f.rig.nextCorr(), 2, 2, 60, 100, 1_000)); // STALE
            f.admin(f.rig.enc.riskConfig(f.rig.nextCorr(), 9, 99, 60, 100, 1_000)); // unknown market
            assertEquals("a refused RiskConfigSet writes nothing", submitted, f.writer.submitted());

            f.rig.now += 1_000;
            final long pConfig = f.admin(f.rig.enc.coreConfig(f.rig.nextCorr(), 2, 5, TICK, MIN, MAX, LOT));
            assertEquals("CoreConfig ACCEPT", ++submitted, f.writer.submitted());
            assertEquals(expected(-1, 2, f.rig.now, pConfig, risk, 1, 60_000, 120_000, 1_024), f.file());

            f.admin(f.rig.enc.coreConfig(f.rig.nextCorr(), 2, 5, TICK, MIN, MAX, LOT)); // DUPLICATE
            f.admin(f.rig.enc.coreConfig(f.rig.nextCorr(), 1, 5, TICK, MIN, MAX, LOT)); // STALE
            f.admin(f.rig.enc.coreConfig(f.rig.nextCorr(), 3, 5, TICK * 2, MIN * 2, MAX, LOT)); // INVALID: tables changed
            assertEquals("a refused CoreConfig writes nothing", submitted, f.writer.submitted());
            assertEquals(expected(-1, 2, f.rig.now, pConfig, risk, 1, 60_000, 120_000, 1_024), f.file());
            assertEquals(0, f.writer.failures());
        } finally {
            f.close();
        }
    }

    @Test
    public void orderAndMoneyTrafficNeverWrites() throws Exception {
        final ServiceEgressRig r = new ServiceEgressRig();
        final Path dir = tmp.newFolder().toPath();
        final ConfigStatusWriter w = new ConfigStatusWriter(dir, -1, () -> BUILD, () -> WRITTEN_AT, ConfigStatusWriter.ATOMIC);
        r.service.configStatusWriter(w);
        try {
            r.v3(); // the genesis and the ME bind through the engine: two values
            assertEquals(2, w.submitted());
            r.deposit(1);
            r.deposit(2);
            final ServiceEgressRig.RecSession gw = r.registered(52, SessionClass.GATEWAY);
            final ServiceEgressRig.RecSession bridge = r.registered(53, SessionClass.BRIDGE);
            r.create(gw, 1);
            r.create(gw, 2);
            r.ack(bridge, 1, 1, 101);
            r.send(gw, r.enc.cancel(r.nextCorr(), 2, 2, 0xCC, r.nextCorr()));
            r.ack(bridge, 2, 2, 102);
            r.send(gw, r.enc.cancel(r.nextCorr(), 1, 1, 0xCC, r.nextCorr()));
            r.send(bridge, r.enc.terminal(++r.egress, 101, 1, 1, 3, r.now, 1, ++r.jseq));
            r.send(gw, r.enc.coreConfigRequest(r.nextCorr())); // a config query is not a config change
            assertTrue("the order traffic was applied", r.engine().getEventSeq() > 0 && r.engine().getDispatchSeq() >= 2);
            assertEquals("order, money and query traffic hands nothing to the writer", 2, w.submitted());
        } finally {
            w.close();
        }
    }

    @Test
    public void aSnapshotLoadWritesTheRestoredConfigWithAnUnknownEntry() throws Exception {
        final Fixture a = new Fixture();
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length;
        final String written;
        try {
            a.adopt();
            a.rig.now += 5_000;
            a.admin(a.rig.enc.limits(a.rig.nextCorr(), 4, 61_000, 130_000, 2_048));
            a.admin(a.rig.enc.riskConfig(a.rig.nextCorr(), 7, 5, 50, 100, 1_000));
            written = a.file();
            length = CoreClusteredService.encodeSnapshot(a.rig.engine(), image, new SnapshotEnvelope());
        } finally {
            a.close();
        }

        final CoreClusteredService b = ApplierParityRig.bound(new CoreClusteredService());
        b.failFast = () -> { throw new AssertionError("restore refused"); };
        final Path dir = tmp.newFolder().toPath();
        final ConfigStatusWriter w = new ConfigStatusWriter(dir, -1, () -> BUILD, () -> WRITTEN_AT, ConfigStatusWriter.ATOMIC);
        b.configStatusWriter(w);
        try {
            b.restoreFromImage(image, length);
            assertEquals("one value after the load", 1, w.submitted());
            assertEquals("the restored member reports the same risk", riskToken(a.rig.service), riskToken(b));
            assertNotEquals("riskSha256=none", riskToken(b));
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!w.idle() && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            final String restored = Files.readString(dir.resolve(ConfigStatusWriter.FILE_NAME));
            final String[][] risk = allGenesisRisk();
            risk[4] = riskSet(7);
            // the config is the one the writer member recorded; the entry that applied it is not in the image, so its
            // time and position are null (unknown)
            assertEquals(expected(-1, 1, null, null, risk, 4, 61_000, 130_000, 2_048), restored);
            assertEquals("the same recorded config as the member that took the image",
                    configPart(written), configPart(restored));
        } finally {
            w.close();
        }
    }

    @Test
    public void aPreGenesisSnapshotLoadWritesNothing() throws Exception {
        final ServiceEgressRig a = new ServiceEgressRig();
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = CoreClusteredService.encodeSnapshot(a.engine(), image, new SnapshotEnvelope());
        final CoreClusteredService b = ApplierParityRig.bound(new CoreClusteredService());
        b.failFast = () -> { throw new AssertionError("restore refused"); };
        final Path dir = tmp.newFolder().toPath();
        final ConfigStatusWriter w = new ConfigStatusWriter(dir, -1, () -> BUILD, () -> WRITTEN_AT, ConfigStatusWriter.ATOMIC);
        b.configStatusWriter(w);
        try {
            b.restoreFromImage(image, length);
            assertEquals(0, w.submitted());
            assertFalse(Files.exists(dir.resolve(ConfigStatusWriter.FILE_NAME)));
        } finally {
            w.close();
        }
    }

    /** The config part of a document: everything between writtenAt and the end (assets, markets, risk, limits). */
    static String configPart(final String doc) {
        return doc.substring(doc.indexOf("\"assets\""));
    }

    /** The same frames through a service with a working, a failing, a hanging and no writer. */
    private static void story(final Fixture f) {
        f.adopt();
        f.rig.now += 100;
        f.admin(f.rig.enc.limits(f.rig.nextCorr(), 1, 60_000, 120_000, 1_024));
        f.admin(f.rig.enc.riskConfig(f.rig.nextCorr(), 3, 2, 50, 100, 1_000));
        f.rig.deposit(1);
        f.admin(f.rig.enc.coreConfigRequest(f.rig.nextCorr()));
        f.admin(f.rig.enc.coreConfig(f.rig.nextCorr(), 2, 5, TICK, MIN, MAX, LOT));
    }

    private static byte[] imageBytes(final Fixture f) {
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = CoreClusteredService.encodeSnapshot(f.rig.engine(), image, new SnapshotEnvelope());
        final byte[] out = new byte[length];
        image.getBytes(0, out);
        return out;
    }

    private static List<String> replies(final Fixture f) {
        final List<String> out = new ArrayList<>();
        for (final byte[] frame : f.admin.delivered) {
            out.add(java.util.HexFormat.of().formatHex(frame));
        }
        return out;
    }

    @Test
    public void aFailingOrHangingWriterChangesNothingInTheClusterAndIsCounted() throws Exception {
        final CountDownLatch never = new CountDownLatch(1);
        final Fixture working = new Fixture();
        final Fixture failing = new Fixture((dir, bytes) -> { throw new IOException("injected: disk failed"); });
        final Fixture hanging = new Fixture((dir, bytes) -> {
            try {
                never.await();
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        final Fixture none = new Fixture(null);
        final List<Fixture> all = List.of(working, failing, hanging, none);
        try {
            final long start = System.nanoTime();
            for (final Fixture f : all) {
                story(f);
            }
            assertTrue("a hanging disk does not hold the apply", System.nanoTime() - start < TimeUnit.SECONDS.toNanos(10));
            working.awaitIdle();
            failing.awaitIdle();
            final byte[] reference = imageBytes(working);
            final List<String> referenceReplies = replies(working);
            for (final Fixture f : all) {
                assertArrayEquals("snapshot bytes do not depend on the writer", reference, imageBytes(f));
                assertEquals("replies do not depend on the writer", referenceReplies, replies(f));
            }
            assertEquals("every accepted config entry is a value", 4, failing.writer.submitted());
            // latest wins: values superseded while the writer was busy are never attempted, so 1 to 4 attempts
            assertTrue("the failed writes are counted: " + failing.writer.failures(), failing.writer.failures() >= 1);
            assertEquals("the failure counter on /metrics", failing.writer.failures(),
                    failing.rig.series("core_config_status_write_failures_total"));
            assertEquals(0L, failing.rig.series("core_config_status_writes_total"));
            assertEquals(0L, working.rig.series("core_config_status_write_failures_total"));
            assertTrue(working.writer.writes() >= 1);
            assertEquals(working.writer.writes(), working.rig.series("core_config_status_writes_total"));
            assertEquals("a member without a writer counts what it could not hand over", 4L,
                    none.rig.series("core_config_status_write_failures_total"));
            assertFalse("the failing writer wrote nothing", Files.exists(failing.dir.resolve(ConfigStatusWriter.FILE_NAME)));
            assertNotEquals(0, working.file().length());
        } finally {
            never.countDown();
            all.forEach(Fixture::close);
        }
    }

    /** onStart's writer start cannot fail onStart: a cluster whose context throws leaves the member without a writer. */
    @Test
    public void aWriterThatCannotStartDoesNotFailOnStart() throws Exception {
        final ServiceEgressRig r = new ServiceEgressRig(); // its stub cluster's context() throws
        final java.lang.reflect.Method start = CoreClusteredService.class.getDeclaredMethod("startConfigStatusWriter",
                io.aeron.cluster.service.Cluster.class);
        start.setAccessible(true);
        start.invoke(r.service, r.cluster); // must not throw
        assertEquals(null, r.service.configStatusWriter());
        r.v3(); // the genesis and the ME bind are applied all the same; each value it could not hand over is counted
        assertEquals(2L, r.series("core_config_status_write_failures_total"));
    }

    private static byte[] setMoneyJournal(final long corr, final boolean on) {
        final byte[] out = new byte[64];
        final org.agrona.concurrent.UnsafeBuffer buf = new org.agrona.concurrent.UnsafeBuffer(out);
        final com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder e =
                new com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder().wrapAndApplyHeader(buf, 0,
                        new com.openexchange.core.infrastructure.generated.MessageHeaderEncoder()).correlationId(corr)
                        .enabled(on ? com.openexchange.core.infrastructure.generated.BoolFlag.TRUE
                                : com.openexchange.core.infrastructure.generated.BoolFlag.FALSE);
        return Arrays.copyOf(out, com.openexchange.core.infrastructure.generated.MessageHeaderEncoder.ENCODED_LENGTH
                + e.encodedLength());
    }

    /** The money-journal switch is replicated config: a change rewrites the file, a no-op does not. */
    @Test
    public void theMoneyJournalSwitchIsWrittenOnEachChange() throws Exception {
        final Fixture f = new Fixture();
        try {
            f.adopt();
            long submitted = f.writer.submitted();
            f.rig.now += 1_000;
            final long pOn = f.admin(setMoneyJournal(f.rig.nextCorr(), true));
            assertTrue("the switch is on", f.rig.engine().isMoneyJournalEnabled());
            assertEquals("SetMoneyJournal on", ++submitted, f.writer.submitted());
            assertEquals(expected(-1, 1, true, f.rig.now, pOn, allGenesisRisk(), 0, 60_000, 900_000, 65_536), f.file());
            f.admin(setMoneyJournal(f.rig.nextCorr(), true)); // no change
            assertEquals("a SetMoneyJournal that changes nothing writes nothing", submitted, f.writer.submitted());
            f.rig.now += 1_000;
            final long pOff = f.admin(setMoneyJournal(f.rig.nextCorr(), false));
            assertEquals(++submitted, f.writer.submitted());
            assertEquals(expected(-1, 1, false, f.rig.now, pOff, allGenesisRisk(), 0, 60_000, 900_000, 65_536), f.file());
        } finally {
            f.close();
        }
    }

    /** A SetMoneyJournal before the genesis records the switch but writes nothing; the genesis file then carries it. */
    @Test
    public void aMoneyJournalSwitchBeforeTheGenesisWritesNothing() throws Exception {
        final Fixture f = new Fixture();
        try {
            f.admin(setMoneyJournal(f.rig.nextCorr(), true));
            assertTrue("the switch is recorded", f.rig.engine().isMoneyJournalEnabled());
            assertEquals("no value before the genesis", 0, f.writer.submitted());
            f.awaitIdle();
            assertFalse("no file before the genesis", Files.exists(f.dir.resolve(ConfigStatusWriter.FILE_NAME)));
            assertEquals(0L, f.rig.series("core_config_status_write_failures_total"));
            f.rig.now += 1_000;
            final long p = f.adopt();
            assertEquals(1, f.writer.submitted());
            assertEquals(expected(-1, 1, true, f.rig.now, p, allGenesisRisk(), 0, 60_000, 900_000, 65_536), f.file());
        } finally {
            f.close();
        }
    }

    /** A listener that throws never fails the apply: the config is recorded and the throw is counted. */
    @Test
    public void aThrowingListenerNeverFailsAnApply() {
        final com.openexchange.core.application.engine.CoreEngine engine =
                ApplierParityRig.bound(new CoreClusteredService()).engine();
        engine.setEventSink(new SnapshotEnvelopeAdoptionTest.NoopSink());
        engine.setConfigAppliedListener((view, position, timestamp) -> { throw new IllegalStateException("injected"); });
        V3Genesis.adopt(engine, 10);
        assertTrue("the genesis is recorded", engine.configured());
        assertEquals("the throw is counted", 1L, engine.configAppliedListenerFailures());
    }

    static String meBinding(final long configVersion) {
        return "\"meBinding\":{\"boundMeEpoch\":" + CoreFrameStory.GENESIS + ",\"meConfigVersion\":" + configVersion
                + ",\"meBehaviorVersion\":2,\"meLedgerCapacity\":4096,\"meMaxWireVersion\":12}}";
    }

    /** The ME binding is replicated config: the FRESH bind and a BUMP rewrite the file; a refused record does not. */
    @Test
    public void theMeBindingIsWrittenOnTheBindAndEachBump() throws Exception {
        final Fixture f = new Fixture();
        try {
            f.adopt();
            assertTrue(f.file(), f.file().endsWith("\"meBinding\":null}"));
            final ServiceEgressRig.RecSession bridge = f.rig.registered(53, SessionClass.BRIDGE);
            long submitted = f.writer.submitted();
            f.rig.now += 1_000;
            f.rig.send(bridge, f.rig.enc.meEngineConfig(++f.rig.egress, 1, CoreFrameStory.GENESIS, 1, 0)); // FRESH
            final long pBind = f.rig.position;
            assertEquals("the bind", CoreFrameStory.GENESIS, f.rig.engine().feed().boundMeEpoch());
            assertEquals(++submitted, f.writer.submitted());
            final String bound = f.file();
            assertEquals(expected(-1, 1, f.rig.now, pBind, allGenesisRisk(), 0, 60_000, 900_000, 65_536)
                    .replace("\"meBinding\":null}", meBinding(1)), bound);

            f.rig.now += 1_000;
            f.rig.send(bridge, f.rig.enc.meEngineConfig(++f.rig.egress, 2, CoreFrameStory.GENESIS, 2, 3)); // BUMP
            final long pBump = f.rig.position;
            assertEquals(++submitted, f.writer.submitted());
            assertEquals(expected(-1, 1, f.rig.now, pBump, allGenesisRisk(), 0, 60_000, 900_000, 65_536)
                    .replace("\"meBinding\":null}", meBinding(2)), f.file());

            f.rig.send(bridge, f.rig.enc.meEngineConfig(++f.rig.egress, 3, CoreFrameStory.GENESIS, 2, 3)); // stale BUMP
            assertEquals("a refused record writes nothing", submitted, f.writer.submitted());
        } finally {
            f.close();
        }
    }

    /**
     * An added market is recorded config: the member's metric of the asset count, its config file and its risk digest have
     * it at once, and a member restored from its snapshot says the same.
     */
    @Test
    public void anAddedMarketRaisesTheAssetCountOnTheRunningAndOnTheRestoredMember() throws Exception {
        final Fixture f = new Fixture();
        try {
            f.adopt();
            f.admin(f.rig.enc.limits(f.rig.nextCorr(), 1, 60_000, 900_000, 1_024));
            f.rig.send(f.rig.registered(53, SessionClass.BRIDGE),
                    f.rig.enc.meEngineConfig(++f.rig.egress, 1, CoreFrameStory.GENESIS, 1, 0));
            f.rig.engine().setMoneyJournalEnabled(true);
            f.admin(f.rig.enc.gate(f.rig.nextCorr(), 0, true));
            final int assets = Asset.values().length;
            final int markets = Market.ALL.length;
            assertAssets(assets, f.rig.service);
            final long submitted = f.writer.submitted();
            final String risk = riskToken(f.rig.service);

            final var row = new com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef(markets + 1, "NEW-USD", assets, 0,
                    TICK, MIN, MAX, LOT);
            final var asset = new com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef(assets, "NEW", 8);
            final var limits = new com.openexchange.core.domain.commands.RiskConfigSetCommand();
            limits.minQuantity = LOT;
            limits.maxQuantity = limits.maxNotional = limits.maxPositionPerMarket = MAX;
            limits.priceCollarBps = limits.maxOrdersPerSec = limits.maxOrdersPerMin = limits.maxOpenOrders = 1_000;
            limits.marketBuySlippageBps = 100;
            f.admin(com.openexchange.core.application.engine.order.AddMarketTest.frame(
                    new com.openexchange.core.domain.commands.AddMarketCommand(f.rig.nextCorr(), CoreFrameStory.GENESIS, 1, row,
                            new com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef[] {asset}, limits,
                            100_00000000L, 100_000000L)));
            assertEquals("the config version", 2, f.rig.engine().coreConfig().recorded().configVersion);
            assertAssets(assets + 1, f.rig.service);
            assertNotEquals(risk, riskToken(f.rig.service));
            assertEquals("the file is written with the command", submitted + 1, f.writer.submitted());
            assertTrue(f.file(), f.file().contains("\"symbol\":\"NEW-USD\""));

            final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
            final int length = CoreClusteredService.encodeSnapshot(f.rig.engine(), image, new SnapshotEnvelope());
            final CoreClusteredService b = ApplierParityRig.bound(new CoreClusteredService());
            b.failFast = () -> { throw new AssertionError("restore refused"); };
            assertAssets(0, b);
            b.restoreFromImage(image, length);
            assertAssets(assets + 1, b);
            assertEquals(riskToken(f.rig.service), riskToken(b));
        } finally {
            f.close();
        }
    }

    private static void assertAssets(final int count, final CoreClusteredService service) {
        final String line = ServiceProbe.metrics(service).lines().filter(l -> l.startsWith("core_catalog_assets")).findFirst()
                .orElseThrow();
        assertEquals(line, count, (int) Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)));
    }
}
