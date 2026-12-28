// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.log.ClusterLogListener;
import com.openexchange.cluster.log.ClusterLogReaderStoppedException;
import com.openexchange.cluster.shadow.ShadowCatalog;
import com.openexchange.cluster.shadow.ShadowOrigins;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

/** Test access to the package-private parts of the kit's member shadow mode. */
public final class MemberProbe {

    private MemberProbe() {
    }

    public static long skipped(final MemberShadowProducer producer, final MemberShadowProducer.Skip reason) {
        return producer.skipped(reason);
    }

    public static long written(final MemberShadowProducer producer) {
        return producer.written();
    }

    public static long serialized(final MemberShadowProducer producer) {
        return producer.serialized();
    }

    public static long serializedOutsideCallback(final MemberShadowProducer producer) {
        return producer.serializedOutsideCallback();
    }

    public static int designated(final MemberShadowProducer producer) {
        return producer.designated();
    }

    public static long abortedLeader(final MemberShadowProducer producer) {
        return producer.abortedLeader();
    }

    public static long abortLatencyNsLast(final MemberShadowProducer producer) {
        return producer.abortLatencyNsLast();
    }

    public static long deferredWindow(final MemberShadowProducer producer) {
        return producer.deferredWindow();
    }

    public static long receiverWindow(final MemberShadowProducer producer) {
        return producer.receiverWindow();
    }

    public static long[] logTermLeader(final MemberShadowProducer producer) {
        return producer.logTermLeader();
    }

    public static boolean ownsRetention(final MemberShadowHousekeeping housekeeping) {
        return housekeeping.ownsRetention();
    }

    public static boolean armed(final MemberShadowHousekeeping housekeeping) {
        return housekeeping.armedProducer() != null;
    }

    /** The armed writer has a write in flight. */
    public static boolean writeInFlight(final MemberShadowHousekeeping housekeeping) {
        final MemberShadowProducer.Armed armed = housekeeping.armedProducer();
        return armed != null && !armed.thread().isIdle();
    }

    /** The armed writer; null when none is. */
    public static com.openexchange.cluster.shadow.ShadowWriter writer(final MemberShadowHousekeeping housekeeping) {
        final MemberShadowProducer.Armed armed = housekeeping.armedProducer();
        return armed == null ? null : armed.writer();
    }

    /** The room of the armed writer's image buffer. */
    public static int payloadCapacity(final MemberShadowHousekeeping housekeeping) {
        return housekeeping.armedProducer().image().payloadCapacity();
    }

    /** {@code {termId, base, recordingId, nextBase}} of every valid term entry. */
    public static List<long[]> terms(final File clusterDir) {
        final List<long[]> out = new ArrayList<>();
        for (final ShadowRestore.Term t : ShadowRestore.readTerms(clusterDir)) {
            out.add(new long[] {t.termId(), t.base(), t.recordingId(), t.nextBase()});
        }
        return out;
    }

    public static String singleRecording(final File clusterDir, final long lo, final long hi) {
        return ShadowRestore.singleRecording(ShadowRestore.readTerms(clusterDir), lo, hi);
    }

    public static String virtualGenesisPrecondition(final File clusterDir, final long logStart, final long pCm) {
        return ShadowRestore.virtualGenesisPrecondition(ShadowRestore.readTerms(clusterDir), logStart, pCm);
    }

    public static JournalTail.Result readJournalTail(final ShadowRestore restore, final Aeron aeron,
                                                     final AeronArchive archive) {
        return restore.readJournalTail(aeron, archive);
    }

    public static ClusterLogListener tailListener(final ShadowRestore restore, final long[] term, final long[] frames) {
        return restore.tailListener(term, frames);
    }

    public static RuntimeException tailStopped(final ShadowRestore restore, final ClusterLogReaderStoppedException e) {
        return restore.tailStopped(e);
    }

    public static void checkTailVersion(final MemberCompat own, final int appVersion) {
        ShadowRestore.checkTailVersion(own, appVersion);
    }

    public static String images(final String engine, final ShadowCatalog.Scan scan, final long attested,
                                final ShadowOrigins origins) {
        return ShadowImageMetrics.render(engine, scan, attested, origins);
    }
}
