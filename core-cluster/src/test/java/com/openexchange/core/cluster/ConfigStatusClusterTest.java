// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import com.openexchange.core.infrastructure.status.ConfigStatusWriter;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * {@code config-status.json} in a real three-member cluster: no member writes before the genesis; after the genesis
 * CoreConfig, a CoreLimitsSet and a RiskConfigSet every member's file carries the same document (all but the
 * member-local {@code member}, {@code build} and {@code writtenAt}), with the same log position; deposits write nothing;
 * a follower restarted from a snapshot writes the same config again with the applying entry unknown (null).
 */
public class ConfigStatusClusterTest {

    private static final int PORT_BASE = 30100;

    private static Path file(final Member m) {
        return m.clusterDir().toPath().resolve(ConfigStatusWriter.FILE_NAME);
    }

    private static String read(final Member m) {
        try {
            return Files.readString(file(m));
        } catch (final NoSuchFileException absent) {
            return null;
        } catch (final IOException e) {
            throw new AssertionError(e);
        }
    }

    /** The document without its member-local keys. */
    static String shared(final String doc) {
        return doc.replaceFirst("\"member\":-?\\d+,\"build\":\"[^\"]*\",", "")
                .replaceFirst(",\"writtenAt\":\\d+,", ",");
    }

    /** Every live member's document once each satisfies {@code ready}. */
    private static Map<Integer, String> awaitAll(final ShadowClusterRig rig, final Predicate<String> ready, final String what) {
        rig.await(() -> {
            for (final Member m : rig.live()) {
                final String d = read(m);
                if (d == null || !ready.test(d) || !ServiceProbe.configStatusIdle(m.service)) {
                    return false;
                }
            }
            return true;
        }, 60_000, () -> what + ": files " + docs(rig));
        return docs(rig);
    }

    private static Map<Integer, String> docs(final ShadowClusterRig rig) {
        final Map<Integer, String> out = new TreeMap<>();
        for (final Member m : rig.live()) {
            out.put(m.id, read(m));
        }
        return out;
    }

    /** Every member's shared part is equal; {@code tamper} rewrites one member's (negative control). */
    static void assertEqualAcrossMembers(final Map<Integer, String> docs, final String stage,
                                         final java.util.function.BiFunction<Integer, String, String> tamper) {
        String first = null;
        for (final Map.Entry<Integer, String> e : docs.entrySet()) {
            final String s = shared(tamper.apply(e.getKey(), e.getValue()));
            if (first == null) {
                first = s;
            } else if (!first.equals(s)) {
                throw new AssertionError("config-status differs between members (" + stage + "): " + docs);
            }
        }
    }

    private static void assertEqualAcrossMembers(final Map<Integer, String> docs, final String stage) {
        assertEqualAcrossMembers(docs, stage, (id, d) -> d);
        for (final Map.Entry<Integer, String> e : docs.entrySet()) {
            assertTrue("member " + e.getKey() + " names itself: " + e.getValue(),
                    e.getValue().contains("\"engine\":\"core\",\"member\":" + e.getKey() + ","));
        }
        System.out.println("[config-status] " + stage + ": " + docs.size() + " members equal: " + docs.values().iterator().next());
    }

    @Test
    public void everyMemberWritesTheSameRecordedConfigAndARestoredFollowerWritesItAgain() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "config-status")) {
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            final Member host = rig.followerOtherThan(leader, null);
            final Member restored = rig.followerOtherThan(leader, host);
            final Client admin = rig.connect(SessionClass.ADMIN, host);

            rig.pumpMs(500);
            for (final Member m : rig.live()) {
                assertFalse("member " + m.id + " writes nothing before the genesis", Files.exists(file(m)));
            }

            rig.adopt(admin);
            final Map<Integer, String> genesis = awaitAll(rig, d -> d.contains("\"configVersion\":1,"), "after the genesis");
            assertEqualAcrossMembers(genesis, "after the genesis");
            final String g = genesis.get(leader.id);
            assertTrue(g, g.startsWith("{\"format\":\"oe-config-status/1\",\"engine\":\"core\","));
            assertTrue(g, g.contains("\"genesisId\":" + ShadowClusterRig.GENESIS + ",\"configVersion\":1,\"behaviourVersion\":4,"
                    + "\"maxWireVersion\":" + com.openexchange.core.infrastructure.generated.MessageHeaderEncoder.SCHEMA_VERSION + ","));
            assertTrue("the applying entry's position, a number: " + g, g.matches(".*\"logPosition\":[1-9]\\d*,.*"));
            assertTrue(g, g.contains("\"limits\":{\"limitsVersion\":0,"));
            assertTrue(g, g.contains("{\"marketId\":1,\"symbol\":\"BTC-USD\",\"baseAssetId\":1,\"quoteAssetId\":0,"));
            assertTrue(g, g.contains("{\"assetId\":0,\"code\":\"USD\",\"scale\":8}"));

            final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
            admin.offer(enc.buf, enc.limits(0x51L, 1, 60_000, 32, 1_024));
            final Map<Integer, String> limits = awaitAll(rig,
                    d -> d.contains("\"limits\":{\"limitsVersion\":1,\"requestTtlMs\":60000,\"requestPerUserCap\":32,"
                            + "\"orderEventRingCapacity\":1024}"), "after CoreLimitsSet");
            assertEqualAcrossMembers(limits, "after CoreLimitsSet");

            final int riskLength = new com.openexchange.core.infrastructure.generated.RiskConfigSetEncoder()
                    .wrapAndApplyHeader(enc.buf, 0, new com.openexchange.core.infrastructure.generated.MessageHeaderEncoder())
                    .correlationId(0x52L).configVersion(3).marketId(2).minQuantity(5).maxQuantity(1_000_000)
                    .minNotional(10).maxNotional(20_000_000).priceCollarBps(2_000).maxOrdersPerSec(50)
                    .maxOrdersPerMin(500).maxOpenOrders(100).maxPositionPerMarket(Long.MAX_VALUE)
                    .marketBuySlippageBps(500).encodedLength()
                    + com.openexchange.core.infrastructure.generated.MessageHeaderEncoder.ENCODED_LENGTH;
            admin.offer(enc.buf, riskLength);
            final Map<Integer, String> risk = awaitAll(rig,
                    d -> d.contains("{\"marketId\":2,\"riskConfigVersion\":3,\"minQuantity\":5,\"maxQuantity\":1000000,"
                            + "\"minNotional\":10,\"maxNotional\":20000000,\"priceCollarBps\":2000,\"maxOrdersPerSec\":50,"
                            + "\"maxOrdersPerMin\":500,\"maxOpenOrders\":100,"
                            + "\"maxPositionPerMarket\":\"9223372036854775807\",\"marketBuySlippageBps\":500}"),
                    "after RiskConfigSet");
            assertEqualAcrossMembers(risk, "after RiskConfigSet");

            // money traffic writes nothing on any member
            final Map<Integer, Long> before = new TreeMap<>();
            for (final Member m : rig.live()) {
                before.put(m.id, ServiceProbe.configStatusSubmitted(m.service));
            }
            admin.deposits(20);
            rig.pumpMs(300);
            for (final Member m : rig.live()) {
                assertEquals("member " + m.id + " hands nothing over on deposits", before.get(m.id),
                        (Long) ServiceProbe.configStatusSubmitted(m.service));
            }
            assertEquals("the files are unchanged", risk, docs(rig));

            // a follower restarts from a snapshot with its file removed: the load writes the same config again, the
            // applying entry unknown (the snapshot does not carry it)
            rig.snapshotAll();
            assertFalse("precondition: the restarting member holds a snapshot", rig.snapshots(restored).isEmpty());
            rig.kill(restored);
            Files.delete(file(restored));
            rig.restart(restored);
            rig.awaitReady(restored, 120_000);
            rig.await(() -> read(restored) != null && ServiceProbe.configStatusIdle(restored.service), 60_000,
                    () -> "the restored member writes its file");
            final String after = read(restored);
            assertTrue(after, after.contains("\"appliedAt\":null,\"logPosition\":null,"));
            final String reference = risk.get(leader.id);
            assertEquals("the restored member's config equals the leader's",
                    reference.substring(reference.indexOf("\"assets\"")), after.substring(after.indexOf("\"assets\"")));
            assertEquals("the restore hands over exactly one value", 1L, ServiceProbe.configStatusSubmitted(restored.service));

            // negative control: a member-local change in the shared part is caught
            try {
                assertEqualAcrossMembers(risk, "control",
                        (id, d) -> id == host.id ? d.replace("\"minQuantity\":5,", "\"minQuantity\":6,") : d);
                fail("a differing member passed the equality check");
            } catch (final AssertionError expected) {
                assertTrue(expected.getMessage(), expected.getMessage().startsWith("config-status differs between members (control)"));
            }
            for (final Member m : rig.live()) {
                assertTrue("member " + m.id + " halts " + m.halts, m.halts.isEmpty());
            }
        }
    }
}
