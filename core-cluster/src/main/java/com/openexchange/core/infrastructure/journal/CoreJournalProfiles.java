// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.JournalProfile;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder;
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
     * before the requestId in the deposit and the withdrawal.
     */
    public static final JournalProfile MONEY = new JournalProfile(MONEY_NAME,
            InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, "aeron:ipc", JournalSettleDecoder.SCHEMA_ID,
            HEADER + JournalSettleDecoder.journalSeqEncodingOffset(), JournalProfile.NO_EPOCH,
            Map.of(JournalOpeningBalanceDecoder.TEMPLATE_ID, HEADER + JournalOpeningBalanceDecoder.logPositionEncodingOffset(),
                    JournalDepositDecoder.TEMPLATE_ID, HEADER + JournalDepositDecoder.logPositionEncodingOffset(),
                    JournalWithdrawDecoder.TEMPLATE_ID, HEADER + JournalWithdrawDecoder.logPositionEncodingOffset(),
                    JournalSettleDecoder.TEMPLATE_ID, HEADER + JournalSettleDecoder.logPositionEncodingOffset()),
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

    /** The reader list that names no reader, refused for both journals. */
    static final String NO_READERS = "none";

    /**
     * The journal retention settings of this process for both journals (cluster-kit's
     * {@code JournalRetention.Settings}), after the core's own rule: {@code JOURNAL_RETENTION_REQUIRED_READERS_MONEY}
     * and {@code JOURNAL_RETENTION_REQUIRED_READERS_ORDER} may not be {@code none}, and with the journal's mode other
     * than {@code off} they may not be unset or empty either. The money projector reads the money journal and the
     * order projector the order journal; a list that names no reader would let retention release records neither has
     * applied. With the mode {@code off} the list may be unset.
     *
     * @throws IllegalArgumentException naming the setting (exit 78 in the settings phase), or the kit's refusal
     */
    public static com.openexchange.cluster.journal.JournalRetention.Settings retentionSettings() {
        return retentionSettings(com.openexchange.cluster.journal.JournalRetention.Settings.Source.PROCESS);
    }

    /** {@link #retentionSettings()} from a given source (tests). */
    public static com.openexchange.cluster.journal.JournalRetention.Settings retentionSettings(
            final com.openexchange.cluster.journal.JournalRetention.Settings.Source source) {
        for (final String journal : List.of(MONEY_NAME, ORDER_NAME)) {
            final String env = com.openexchange.cluster.journal.JournalRetention.Settings.REQUIRED_ENV_PREFIX
                    + journal.toUpperCase(java.util.Locale.ROOT);
            final String raw = source.get(env,
                    com.openexchange.cluster.journal.JournalRetention.Settings.REQUIRED_PROP_PREFIX + journal);
            if (raw == null) {
                continue;
            }
            for (final String part : raw.split(",", -1)) {
                if (NO_READERS.equalsIgnoreCase(part.trim())) {
                    throw new IllegalArgumentException(env + "=" + raw.trim() + ": the " + journal + " journal's"
                            + " readers must be named (its projector at least); none is refused");
                }
            }
        }
        final com.openexchange.cluster.journal.JournalRetention.Settings settings =
                com.openexchange.cluster.journal.JournalRetention.Settings.parse(source, MONEY_NAME, ORDER_NAME);
        for (final String journal : List.of(MONEY_NAME, ORDER_NAME)) {
            final com.openexchange.cluster.journal.JournalRetention.Mode mode = settings.mode(journal);
            if (mode != com.openexchange.cluster.journal.JournalRetention.Mode.OFF
                    && settings.requiredReaders(journal).isEmpty()) {
                final String upper = journal.toUpperCase(java.util.Locale.ROOT);
                throw new IllegalArgumentException(
                        com.openexchange.cluster.journal.JournalRetention.Settings.REQUIRED_ENV_PREFIX + upper
                                + " is required with "
                                + com.openexchange.cluster.journal.JournalRetention.Settings.MODE_ENV_PREFIX + upper
                                + "=" + mode.text() + ": the " + journal + " journal is pruned only behind its required"
                                + " readers; name them");
            }
        }
        return settings;
    }

    private CoreJournalProfiles() {
    }
}
