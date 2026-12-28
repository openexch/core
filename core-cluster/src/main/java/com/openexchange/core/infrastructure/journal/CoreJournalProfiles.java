// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.JournalProfile;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalMarketAddedDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalOpeningBalanceDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalSettleDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalWithdrawDecoder;
import com.openexchange.core.infrastructure.orderjournal.generated.OrderJournalEventDecoder;

import java.util.List;
import java.util.Map;

/**
 * The core's two journals as the kit's journal retention reads them: where each is recorded and where its records
 * carry {@code journalSeq}, the epoch and the log position. Every offset comes from the generated decoder of the
 * record, so a schema change moves it here with the codec.
 *
 * <p>The money journal's records carry no epoch: its retention identity is the reader file's genesis id against the
 * member's. A version 1 money record has no log position. The order journal's records carry the recorded genesis id
 * as their epoch.</p>
 */
public final class CoreJournalProfiles {

    /** The money journal's name in settings, reader files and metrics. */
    public static final String MONEY_NAME = "money";
    /** The order journal's name in settings, reader files and metrics. */
    public static final String ORDER_NAME = "order";

    private static final int HEADER = com.openexchange.core.infrastructure.journal.generated.MessageHeaderDecoder
            .ENCODED_LENGTH;
    private static final int ORDER_HEADER = com.openexchange.core.infrastructure.orderjournal.generated
            .MessageHeaderDecoder.ENCODED_LENGTH;

    /**
     * Stream 4101, schema 3: no epoch; the log position in every version 2 block, last in the opening and the settle,
     * before the requestId in the deposit and the withdrawal, before the ids in an added market.
     */
    public static final JournalProfile MONEY = new JournalProfile(MONEY_NAME,
            InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, "aeron:ipc", JournalSettleDecoder.SCHEMA_ID,
            HEADER + JournalSettleDecoder.journalSeqEncodingOffset(), JournalProfile.NO_EPOCH,
            Map.of(JournalOpeningBalanceDecoder.TEMPLATE_ID, HEADER + JournalOpeningBalanceDecoder.logPositionEncodingOffset(),
                    JournalDepositDecoder.TEMPLATE_ID, HEADER + JournalDepositDecoder.logPositionEncodingOffset(),
                    JournalWithdrawDecoder.TEMPLATE_ID, HEADER + JournalWithdrawDecoder.logPositionEncodingOffset(),
                    JournalSettleDecoder.TEMPLATE_ID, HEADER + JournalSettleDecoder.logPositionEncodingOffset(),
                    JournalMarketAddedDecoder.TEMPLATE_ID, HEADER + JournalMarketAddedDecoder.logPositionEncodingOffset()),
            JournalSettleDecoder.logPositionSinceVersion(), MoneyJournalTail.MAX_FRAME_LENGTH);

    /** Stream 4102, schema 5: one 288-byte frame per record, {@code journalSeq}, epoch and log position at its head. */
    public static final JournalProfile ORDER = new JournalProfile(ORDER_NAME,
            InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, "aeron:ipc", OrderJournalEventDecoder.SCHEMA_ID,
            ORDER_HEADER + OrderJournalEventDecoder.journalSeqEncodingOffset(),
            ORDER_HEADER + OrderJournalEventDecoder.epochEncodingOffset(),
            Map.of(OrderJournalEventDecoder.TEMPLATE_ID, ORDER_HEADER + OrderJournalEventDecoder.logPositionEncodingOffset()),
            0, OrderJournalTail.MAX_FRAME_LENGTH);

    /** Both, in the order the retention passes them. */
    public static final List<JournalProfile> ALL = List.of(MONEY, ORDER);

    /** The money projector's reader name (core-projector's {@code ProjectorMain.NAME}). */
    public static final String MONEY_PROJECTOR_READER = "money-projector";
    /** The order projector's reader name (the gateway's {@code oe-projector}). */
    public static final String ORDER_PROJECTOR_READER = "oe-projector";

    /**
     * The readers of each journal whose unapplied records must never be purged on an operator's word, declared in
     * code for every journal (cluster-kit's {@code JournalRetention.Settings.releaseForbidden}; no setting changes it):
     * the money journal's {@value #MONEY_PROJECTOR_READER} and the order journal's {@value #ORDER_PROJECTOR_READER}.
     */
    public static final Map<String, java.util.Set<String>> RELEASE_FORBIDDEN = Map.of(
            MONEY_NAME, java.util.Set.of(MONEY_PROJECTOR_READER),
            ORDER_NAME, java.util.Set.of(ORDER_PROJECTOR_READER));

    /**
     * The journal retention settings of this process for both journals (cluster-kit's
     * {@code JournalRetention.Settings}; every one is required, none has a default), read through
     * {@link #PROCESS}, after the core's own rule (see the method below).
     *
     * @throws IllegalArgumentException naming the setting (exit 78 in the settings phase), or the kit's refusal
     */
    public static com.openexchange.cluster.journal.JournalRetention.Settings retentionSettings() {
        return retentionSettings(PROCESS);
    }

    /**
     * This process's settings with the members' one check of a setting that has an environment name and a {@code -D}
     * property ({@code ClusterMembership.agreed}): both set and different is refused naming both, blank is unset.
     * The kit's own {@code Source.PROCESS} takes the environment over the property without a word.
     */
    public static final com.openexchange.cluster.journal.JournalRetention.Settings.Source PROCESS = (env, prop) ->
            com.openexchange.core.infrastructure.persistence.ClusterMembership.agreed(env, System.getenv(env), prop,
                    System.getProperty(prop));

    /**
     * {@link #retentionSettings()} from a given source, after the core's own rule: the money journal's required
     * readers ({@code JOURNAL_RETENTION_REQUIRED_READERS_MONEY}) name {@value #MONEY_PROJECTOR_READER} and the order
     * journal's ({@code JOURNAL_RETENTION_REQUIRED_READERS_ORDER}) name {@value #ORDER_PROJECTOR_READER}, in every
     * mode. A list without its projector (the kit's {@code none} included) would let retention release records the
     * projector has not applied once the journal is pruned; the rule holds under {@code off} too, so turning a journal
     * on never meets a list that was never checked.
     *
     * <p>Both projectors are also declared release-forbidden ({@link #RELEASE_FORBIDDEN}): an operator's
     * {@code JournalReaderTool release} on one of them never lets retention purge records it has not applied. The
     * file of such a reader that carries a release holds the journal ({@code RELEASE_FORBIDDEN}, state 11) until
     * {@code JournalReaderTool clear-release} drops it; the kit refuses the release itself once the member has passed
     * once. The other readers of a journal may still be released.</p>
     */
    public static com.openexchange.cluster.journal.JournalRetention.Settings retentionSettings(
            final com.openexchange.cluster.journal.JournalRetention.Settings.Source source) {
        final com.openexchange.cluster.journal.JournalRetention.Settings settings =
                com.openexchange.cluster.journal.JournalRetention.Settings.parse(source, MONEY_NAME, ORDER_NAME);
        requireReader(settings, MONEY_NAME, MONEY_PROJECTOR_READER, "the money projector");
        requireReader(settings, ORDER_NAME, ORDER_PROJECTOR_READER, "the order projector");
        com.openexchange.cluster.journal.JournalRetention.Settings declared = settings;
        for (final Map.Entry<String, java.util.Set<String>> e : RELEASE_FORBIDDEN.entrySet()) {
            declared = declared.releaseForbidden(e.getKey(), e.getValue());
        }
        return declared;
    }

    private static void requireReader(final com.openexchange.cluster.journal.JournalRetention.Settings settings,
                                      final String journal, final String reader, final String who) {
        final java.util.Set<String> readers = settings.requiredReaders(journal);
        if (!readers.contains(reader)) {
            throw new IllegalArgumentException(com.openexchange.cluster.journal.JournalRetention.Settings
                    .REQUIRED_ENV_PREFIX + journal.toUpperCase(java.util.Locale.ROOT) + "="
                    + (readers.isEmpty() ? com.openexchange.cluster.journal.JournalRetention.Settings.NO_READERS
                            : String.join(",", readers))
                    + ": the " + journal + " journal's required readers must include " + reader + " (" + who + ")");
        }
    }

    private CoreJournalProfiles() {
    }
}
