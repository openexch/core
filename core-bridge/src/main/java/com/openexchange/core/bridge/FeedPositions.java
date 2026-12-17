// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.LinkedHashSet;
import java.util.StringJoiner;
import java.util.concurrent.ThreadLocalRandom;

/** A read-only round of position queries. TOOL can query a known source but cannot read CoreConfig. */
final class FeedPositions {
    private record Position(long boundEpoch, long consume, long trade, long journal, boolean enabled) { }

    private final long[] epochs;
    private final Position[] replies;
    private final long first;
    private final MessageHeaderDecoder header = new MessageHeaderDecoder();
    private final FeedPositionReportDecoder report = new FeedPositionReportDecoder();
    private final OrderRejectDecoder reject = new OrderRejectDecoder();
    private int received;
    private String failure;

    static long[] parse(String[] args, int start) {
        if (args.length == start) {
            return new long[] {0}; // v12 single feed
        }
        if (args.length != start + 2 || !"--me-epochs".equals(args[start])) {
            throw new IllegalArgumentException("expected --me-epochs followed by comma-separated source epochs");
        }
        var values = new LinkedHashSet<Long>();
        for (String item : args[start + 1].split(",", -1)) {
            long epoch = Long.parseLong(item);
            if (epoch <= 0 || !values.add(epoch) || values.size() > 64) {
                throw new IllegalArgumentException("expected 1 to 64 distinct positive source epochs");
            }
        }
        return values.stream().mapToLong(Long::longValue).toArray();
    }

    FeedPositions(long[] epochs) {
        this.epochs = epochs.clone();
        replies = new Position[epochs.length];
        first = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE - epochs.length);
    }

    int count() {
        return epochs.length;
    }

    long correlation(int index) {
        return first + index;
    }

    int encode(UnsafeBuffer buf, int index) {
        if (epochs[index] == 0) {
            var query = new QueryFeedPositionEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                    .correlationId(correlation(index));
            return MessageHeaderEncoder.ENCODED_LENGTH + query.encodedLength();
        }
        var query = new com.openexchange.core.infrastructure.routed.QueryFeedPositionEncoder()
                .wrapAndApplyHeader(buf, 0, new com.openexchange.core.infrastructure.routed.MessageHeaderEncoder())
                .correlationId(correlation(index)).meEpoch(epochs[index]);
        return MessageHeaderEncoder.ENCODED_LENGTH + query.encodedLength();
    }

    void accept(DirectBuffer buffer, int offset, int length) {
        if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
            return;
        }
        header.wrap(buffer, offset);
        if (header.templateId() == OrderRejectDecoder.TEMPLATE_ID) {
            reject.wrapAndApplyHeader(buffer, offset, header);
            if (reject.refTemplateId() == QueryFeedPositionEncoder.TEMPLATE_ID && index(reject.correlationId()) >= 0) {
                failure = "position query rejected, check --me-epochs against the recorded source list";
            }
            return;
        }
        if (header.templateId() != FeedPositionReportDecoder.TEMPLATE_ID) {
            return;
        }
        report.wrapAndApplyHeader(buffer, offset, header);
        int i = index(report.correlationId());
        if (i < 0 || replies[i] != null) {
            return;
        }
        // An unbound feed reports zero. Its correlation still identifies the requested source.
        if (epochs[i] != 0 && report.meEpoch() != 0 && report.meEpoch() != epochs[i]) {
            failure = "unexpected bound epoch " + report.meEpoch() + " for source " + epochs[i];
            return;
        }
        final BoolFlag enabled = report.journalEnabled();
        if (enabled != BoolFlag.TRUE && enabled != BoolFlag.FALSE) {
            failure = "position report omitted the journal setting";
            return;
        }
        replies[i] = new Position(report.meEpoch(), report.consumePosition(), report.lastAppliedTradeId(),
                report.lastAppliedJournalSeq(), enabled == BoolFlag.TRUE);
        received++;
    }

    private int index(long id) {
        return id >= first && id < first + count() ? (int) (id - first) : -1;
    }

    boolean complete() {
        if (failure != null) {
            throw new IllegalStateException(failure);
        }
        return received == count();
    }

    boolean confirms(boolean enabled) {
        if (!complete()) {
            return false;
        }
        for (Position reply : replies) {
            if (reply.enabled() != enabled) {
                return false;
            }
        }
        return true;
    }

    String jsonFields() {
        if (!complete()) {
            throw new IllegalStateException("incomplete feed positions");
        }
        if (epochs[0] == 0) {
            return "\"consumePosition\":" + replies[0].consume() + ",\"lastAppliedTradeId\":" + replies[0].trade();
        }
        var sources = new StringJoiner(",", "\"sources\":[", "]");
        for (int i = 0; i < count(); i++) {
            Position p = replies[i];
            sources.add("{\"meEpoch\":" + epochs[i] + ",\"boundMeEpoch\":" + p.boundEpoch()
                    + ",\"consumePosition\":" + p.consume() + ",\"lastAppliedTradeId\":" + p.trade()
                    + ",\"lastAppliedJournalSeq\":" + p.journal() + "}");
        }
        return sources.toString();
    }
}
