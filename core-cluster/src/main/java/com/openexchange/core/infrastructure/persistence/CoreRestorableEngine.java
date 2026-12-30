// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.member.RestorableEngine;
import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.shadow.ShadowHeader;
import com.openexchange.cluster.shadow.ShadowIdentitySource;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import org.agrona.DirectBuffer;

import java.util.Objects;
import java.util.function.IntFunction;
import java.util.function.Supplier;

/**
 * The member's {@link CoreLogApplier} as the kit's restore sees it. The order journal is the core's second journal: a
 * shadow's header names the money journal's seq only, so the order journal is compared through
 * {@link OrderJournalRestoreRule} with the event seq inside the image.
 */
final class CoreRestorableEngine implements RestorableEngine {

    private final CoreLogApplier applier;
    private final IntFunction<? extends CoreEventSink> liveSink;
    private final OrderJournalRestoreRule orderJournal;
    private final MoneyJournalCheck moneyJournal;
    private final JournalBeyondLogRule beyondLog;
    private final Runnable stateCompared;

    /** What this member's money journal is compared with after a restore ({@link MoneyJournalRestoreRule}). */
    @FunctionalInterface
    interface MoneyJournalCheck {
        /** A member that writes no money journal: there is nothing to compare, and it says so. */
        MoneyJournalCheck NOT_JOURNALED = (tail, restoredSeq, path) -> {
            if (restoredSeq > 0) {
                System.out.println("[money journal] after the " + path + " restore: not compared with journalSeq "
                        + restoredSeq + ", this member writes none");
            }
        };

        /**
         * @param tail null when the restored state has written no money record
         * @throws MoneyJournalRestoreRule.Refused when records up to {@code restoredSeq} are missing
         */
        void check(Supplier<JournalTail.Result> tail, long restoredSeq, String path);

        /** Whether {@link #check} would refuse the state for records that a replay from further back writes again. */
        default boolean endsBelow(final Supplier<JournalTail.Result> tail, final long restoredSeq) {
            return false;
        }
    }

    /**
     * @param liveSink     the event writers the service runs with, by version; put back after the tail
     * @param orderJournal the order-journal rule (SKIP refusal, hole declaration on EQUAL and TAIL)
     * @param moneyJournal the money journal's rule, or {@link MoneyJournalCheck#NOT_JOURNALED}
     * @param beyondLog    whether the journals go with a state above this member's own log
     * @param stateCompared run once the loaded state is compared, before the log behind it is replayed into the journals
     */
    CoreRestorableEngine(final CoreLogApplier applier, final IntFunction<? extends CoreEventSink> liveSink,
                         final OrderJournalRestoreRule orderJournal, final MoneyJournalCheck moneyJournal,
                         final JournalBeyondLogRule beyondLog, final Runnable stateCompared) {
        this.applier = Objects.requireNonNull(applier, "applier");
        this.liveSink = Objects.requireNonNull(liveSink, "liveSink");
        this.orderJournal = Objects.requireNonNull(orderJournal, "orderJournal");
        this.moneyJournal = Objects.requireNonNull(moneyJournal, "moneyJournal");
        this.beyondLog = Objects.requireNonNull(beyondLog, "beyondLog");
        this.stateCompared = Objects.requireNonNull(stateCompared, "stateCompared");
    }

    @Override
    public ShadowEngine applier() {
        return applier;
    }

    @Override
    public ShadowIdentitySource identity() {
        return new CoreShadowIdentity(applier.engine());
    }

    @Override
    public MemberCompat compat() {
        return CoreMemberCompat.own();
    }

    @Override
    public void stampLogPosition(final long logPosition) {
        applier.stampLogPosition(logPosition);
    }

    @Override
    public boolean failed() {
        return applier.failed();
    }

    /** One-directional: the restored engine never ran ahead of the image's cluster time. */
    @Override
    public String postRestoreWitness(final ShadowHeader header) {
        final long lastLogTime = applier.engine().getLastLogTime();
        return lastLogTime > header.clusterTime() ? "shadow P_s witness failed: lastLogTime=" + lastLogTime
                + " > header.clusterTime=" + header.clusterTime() : null;
    }

    @Override
    public String describeState() {
        return "orders=" + applier.engine().orders().orders().size() + " accounts=" + applier.engine().accountCount();
    }

    /** An image of another cluster time unit, and the service's own cluster time halt inside a tail. */
    @Override
    public boolean namesItsOwnHalt(final RuntimeException failure) {
        return failure instanceof ClusterTimeUnitRefused || failure instanceof ClusterTimeHalt;
    }

    @Override
    public DroppedEvents dropEvents() {
        final TailEgressSink sink = new TailEgressSink();
        applier.setEventSinks(CoreEventPublisher.writers(sink));
        return new DroppedEvents() {
            @Override
            public long events() {
                return sink.discarded();
            }

            @Override
            public long bytes() {
                return sink.bytes();
            }

            @Override
            public void close() {
                applier.setEventSinks(liveSink);
            }
        };
    }

    @Override
    public boolean skipSafe(final Aeron aeron, final AeronArchive archive, final long genesisId,
                            final DirectBuffer image, final int length, final long shadowPosition) {
        return orderJournal.skipSafe(aeron, archive, genesisId, imageEventSeq(image, length), shadowPosition);
    }

    /**
     * What {@link JournalBeyondLogRule} finds. The header names the money journal's seq only, so a candidate that is not
     * loaded is asked about that journal alone.
     */
    @Override
    public RuntimeException refusesState(final Candidate state) {
        final String refusal = beyondLog.refusal(state.archive(), state.header().logPosition(),
                state.header().journalSeq(), state.loaded() ? imageEventSeq(state.image(), state.length()) : 0,
                state.genesisId(), "shadow " + state.path());
        return refusal == null ? null : beyondLog.refused(state.archive(), refusal);
    }

    /**
     * Either journal: the money journal by the header's seq, the order journal by the event seq in the image. Unreadable
     * is no evidence.
     */
    @Override
    public boolean journalsEndBelow(final Candidate state, final Supplier<JournalTail.Result> journalTail) {
        final long journalSeq = state.header().journalSeq();
        return journalSeq > 0 && moneyJournal.endsBelow(journalTail, journalSeq)
                || orderJournal.endsBelow(state.aeron(), state.archive(), state.genesisId(),
                imageEventSeq(state.image(), state.length()));
    }

    /**
     * The money journal on every path, an ordinary skip included: {@link #skipSafe} and the header's rule are what makes
     * a skip safe, this is what stops the member when they did not. The order journal where the restore did not already
     * ask it: a skip was only taken because it holds the image's events.
     */
    @Override
    public void stateLoaded(final LoadedState state) {
        final String path = "shadow " + state.path();
        final long journalSeq = applier.engine().getJournalSeq();
        moneyJournal.check(journalSeq > 0 ? state.journalTail() : null, journalSeq, path);
        // the empty state: the log replay writes every record of both journals again
        if (state.path() != ShadowRestore.Path.VIRTUAL_GENESIS
                && (state.path() != ShadowRestore.Path.SKIP || state.overSecondJournal())) {
            orderJournal.afterRestore(state.aeron(), state.archive(), state.genesisId(),
                    applier.engine().getEventSeq(), path);
        }
        stateCompared.run();
    }

    /** The loaded image's eventSeq, read from its payload without decoding the rest. */
    static long imageEventSeq(final DirectBuffer image, final int length) {
        final int at = com.openexchange.cluster.SnapshotEnvelope.payloadOffset();
        return BalanceSnapshotCodec.peekEventSeq(image, at, length - at);
    }
}
