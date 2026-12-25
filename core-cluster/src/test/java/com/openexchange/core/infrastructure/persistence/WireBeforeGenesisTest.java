// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.application.engine.config.BehaviourTable;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CoreConfigDecoder;
import com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionDecoder;
import com.openexchange.core.infrastructure.generated.RequestCoreConfigDecoder;
import com.openexchange.core.infrastructure.generated.RequestPendingDispatchDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalDecoder;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder;
import com.openexchange.core.infrastructure.generated.SubscribeDecoder;
import com.openexchange.core.infrastructure.persistence.ApplierParityRig.ApplierArm;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Before a CoreConfig is recorded every build takes the generation's lowest wire version and no other: this build and
 * the next one (money schema 15) apply one log, so the genesis, a registration, a Subscribe, the journal switch or a
 * query that one of them dropped and the other applied would split them.
 */
public class WireBeforeGenesisTest {

    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    private static final int LOWEST = 14;
    private static final int NEXT = 15;
    private static final long NEW_SESSION = 700L;
    private static final long TS = CoreFrameStory.T0 + 5;

    private static ApplierArm member(final int jarTop) {
        final ApplierArm arm = new ApplierArm();
        TestBuilds.install(arm.engine(), TestBuilds.ofWire(jarTop));
        arm.demuxer().setMaxSupportedVersionForTest(jarTop);
        for (final SessionedLog.LogStep s : SessionedLog.from(List.of())) {
            arm.apply(s);
        }
        arm.apply(new SessionedLog.LogStep(SessionedLog.Kind.OPEN, NEW_SESSION, CoreFrameStory.T0,
                ClusterPrincipal.anyUser(CoreSessionClasses.toKit(SessionClass.GATEWAY), 77).encode(), 9_000L, 0L));
        assertFalse(arm.engine().configured());
        return arm;
    }

    /** A well-formed frame of {@code template} that does something, under a {@code version} header. */
    private static byte[] frame(final int template, final int version) {
        final byte[] out;
        if (template == CoreConfigDecoder.TEMPLATE_ID) {
            out = new WireVersionFrames().coreConfig(LOWEST, 5, 1, 5, LOWEST);
        } else if (template == RegisterSessionDecoder.TEMPLATE_ID) {
            out = new CoreFrameEncoders().register(5, SessionClass.GATEWAY);
        } else {
            out = new byte[HEADER + CoreSbeDemuxer.blockLength(template)];
            final UnsafeBuffer b = new UnsafeBuffer(out);
            if (template == SetMoneyJournalDecoder.TEMPLATE_ID) {
                new SetMoneyJournalEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder()).correlationId(5)
                        .enabled(BoolFlag.TRUE);
            } else {
                new MessageHeaderEncoder().wrap(b, 0).blockLength(out.length - HEADER).templateId(template)
                        .schemaId(MessageHeaderEncoder.SCHEMA_ID);
            }
        }
        new UnsafeBuffer(out).putShort(6, (short) version, ByteOrder.LITTLE_ENDIAN);
        return out;
    }

    private static long sender(final int template) {
        return template == RegisterSessionDecoder.TEMPLATE_ID || template == SubscribeDecoder.TEMPLATE_ID ? NEW_SESSION
                : SessionedLog.sessionOf(template == RequestPendingDispatchDecoder.TEMPLATE_ID ? SessionClass.FORWARDER
                        : SessionClass.ADMIN);
    }

    /** @return whether it was an engine frame (a well-formed Subscribe is not) */
    private static boolean send(final ApplierArm arm, final int template, final int version) {
        final byte[] frame = frame(template, version);
        return arm.applier.onSessionMessage(sender(template), 10_000L, TS, new UnsafeBuffer(frame), 0, frame.length);
    }

    /** The egress writers of {@code arm}: the production writer; the next build's one writes the same under 15. */
    private static List<byte[]> egress(final ApplierArm arm) {
        final List<byte[]> frames = new ArrayList<>();
        arm.applier.setEventSinks(version -> new CoreEventPublisher((buffer, offset, length, channel, routing) -> {
            final byte[] frame = new byte[length];
            buffer.getBytes(offset, frame);
            new UnsafeBuffer(frame).putShort(6, (short) version, ByteOrder.LITTLE_ENDIAN);
            frames.add(frame);
        }, () -> false));
        return frames;
    }

    private static List<Integer> versions(final List<byte[]> frames) {
        return frames.stream().map(f -> (int) new UnsafeBuffer(f).getShort(6, ByteOrder.LITTLE_ENDIAN)).distinct().toList();
    }

    private static boolean has(final List<byte[]> frames, final int template) {
        return frames.stream().anyMatch(f -> new UnsafeBuffer(f).getShort(2, ByteOrder.LITTLE_ENDIAN) == template);
    }

    @Test
    public void whatIsWrittenBeforeTheGenesisIsTheSameInEveryBuild() {
        assertEquals("the version every build writes first is the one every build takes", LOWEST,
                BehaviourTable.CURRENT.oldest().moneyEgress());
        final ApplierArm old = member(LOWEST);
        final ApplierArm next = member(NEXT);
        final List<byte[]> oldFrames = egress(old);
        final List<byte[]> nextFrames = egress(next);
        for (final ApplierArm m : List.of(old, next)) {
            send(m, RegisterSessionDecoder.TEMPLATE_ID, LOWEST);
            send(m, RequestCoreConfigDecoder.TEMPLATE_ID, LOWEST);
        }
        assertTrue("the answer to the registration", has(nextFrames, AdminAckDecoder.TEMPLATE_ID));
        assertTrue("the answer to the query", has(nextFrames, CoreConfigReportDecoder.TEMPLATE_ID));
        assertEquals(List.of(LOWEST), versions(nextFrames));
        assertEquals(oldFrames.size(), nextFrames.size());
        for (int i = 0; i < oldFrames.size(); i++) {
            assertArrayEquals("frame " + i, oldFrames.get(i), nextFrames.get(i));
        }
        assertArrayEquals("the image before the genesis", old.image(), next.image());

        nextFrames.clear();
        TestBuilds.term(next.engine().coreConfig(), 1);
        final byte[] genesis = new WireVersionFrames().coreConfig(LOWEST, 5, 1, 6, NEXT);
        next.applier.onSessionMessage(SessionedLog.sessionOf(SessionClass.ADMIN), 10_000L, TS, new UnsafeBuffer(genesis),
                0, genesis.length);
        assertEquals(6L, next.engine().coreConfig().behaviorVersion());
        assertTrue(has(nextFrames, AdminAckDecoder.TEMPLATE_ID));
        assertEquals("from the genesis on, its behaviour's version", List.of(NEXT), versions(nextFrames));
    }

    @Test
    public void everyTemplateServedBeforeTheGenesisIsJudgedByTheLowestVersionInEveryBuild() {
        int templates = 0;
        for (int t = 0; t < 256; t++) {
            if (CoreSbeDemuxer.blockLength(t) < 0 || !CoreSbeDemuxer.servedBeforeConfig(t)) {
                continue;
            }
            templates++;
            final ApplierArm[] members = {member(LOWEST), member(NEXT)};
            for (final ApplierArm m : members) {
                final String what = "template " + t + " on the build of wire " + m.demuxer().maxSupportedVersion();
                final byte[] before = m.image();
                final long[] counters = ApplierParityRig.counters(m);
                assertTrue(what + ": above the ceiling, an engine frame", send(m, t, NEXT));
                assertEquals(what, 1L, m.demuxer().aboveCeilingDropCount());
                assertArrayEquals(what + ": dropped for its version alone", counters, ApplierParityRig.counters(m));
                assertArrayEquals(what + ": no state changed", before, m.image());
                assertFalse(what, m.engine().configured() || m.engine().isMoneyJournalEnabled()
                        || m.engine().sessions().get(NEW_SESSION).isRegistered());

                final boolean engineFrame = send(m, t, LOWEST);
                assertEquals(what, 1L, m.demuxer().aboveCeilingDropCount());
                assertArrayEquals(what + ": taken", counters, ApplierParityRig.counters(m));
                assertEquals(what, t != SubscribeDecoder.TEMPLATE_ID, engineFrame);
                assertEquals(what, t == CoreConfigDecoder.TEMPLATE_ID, m.engine().configured());
                assertEquals(what, t == SetMoneyJournalDecoder.TEMPLATE_ID, m.engine().isMoneyJournalEnabled());
                assertEquals(what, t == RegisterSessionDecoder.TEMPLATE_ID,
                        m.engine().sessions().get(NEW_SESSION).isRegistered());
            }
            assertArrayEquals("template " + t + ": one state", members[0].image(), members[1].image());
            assertEquals("template " + t + ": one answer", members[0].sink().events(), members[1].sink().events());
        }
        assertTrue("CoreConfig, RegisterSession, Subscribe, SetMoneyJournal and the queries: " + templates, templates >= 13);
    }
}
