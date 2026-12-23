// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CoreConfigDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionDecoder;
import com.openexchange.core.infrastructure.generated.RequestPendingDispatchDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalDecoder;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder;
import com.openexchange.core.infrastructure.generated.SubscribeDecoder;
import com.openexchange.core.infrastructure.persistence.ApplierParityRig.ApplierArm;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.nio.ByteOrder;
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
