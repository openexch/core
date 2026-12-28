// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.feedharness;

import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.LedgerPageDecoder;
import com.openexchange.core.infrastructure.generated.LedgerPageEndDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotEndDecoder;
import com.openexchange.core.infrastructure.persistence.CoreApplyRunner;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

/**
 * {@code oracle}: the canonical money dump of a core, read through the core's own queries as ADMIN
 * (RequestLedgerPage, RequestOrderSnapshot paged, QueryFeedPosition), one line per fact, sorted:
 * {@code B user asset available locked}, {@code H order user asset remaining}, {@code O order user market status price
 * qty filled remaining holdAsset hold leg sliceSeq}, one {@code F consume lastTradeId epoch jseq} and one {@code L halted
 * reason} (the latch, reported, not part of the money comparison). No time
 * and no session fact is in it, so a live cluster (real log time, real session ids) and the in-process model of the same
 * story give the same dump. Its sha256 is what the oracle compares.
 */
public final class CanonicalDump {

    public static final int PAGE = 256;

    private CanonicalDump() {
    }

    /**
     * The sha256 of the MONEY lines (B, H, O, F): the latch line {@code L halted reason} is reported but not hashed, so a
     * core halted on a hole at e compares equal to the clean prefix up to e - 1 (the hole class).
     */
    public static String sha256(final List<String> lines) {
        return FeedFiles.sha256Hex(String.join("\n", money(lines)).getBytes(StandardCharsets.US_ASCII));
    }

    public static List<String> money(final List<String> lines) {
        final List<String> out = new ArrayList<>();
        for (final String l : lines) {
            if (!l.startsWith("L ")) {
                out.add(l);
            }
        }
        return out;
    }

    private static String o(final long order, final long user, final int market, final int status, final long price,
                            final long qty, final long filled, final long remaining, final int holdAsset, final long hold,
                            final long leg, final int slice) {
        return "O " + order + " " + user + " " + market + " " + status + " " + price + " " + qty + " " + filled + " " + remaining
                + " " + holdAsset + " " + hold + " " + leg + " " + slice;
    }

    /** The most rows the core gives in one answer; the harness's ledgers are far smaller, so one page is all of it. */
    private static final int LEDGER_ROWS = 262_144;

    private static void onePage(final long nextUserId) {
        if (nextUserId != 0L) {
            throw new IllegalStateException("the ledger is more than one page: next user " + nextUserId);
        }
    }

    // ------------------------------------------------------------------ the in-process model

    public static List<String> of(final CoreApplyRunner r, final long t) {
        final CoreFrames enc = new CoreFrames();
        final TreeSet<String> lines = new TreeSet<>();
        int from = r.sink().events().size();
        r.apply(CoreApplyRunner.ADMIN_SESSION, enc.ledgerPage(0x0BA1L, 0L, 0L, LEDGER_ROWS), t);
        long next = 0;
        while (true) {
            r.apply(CoreApplyRunner.ADMIN_SESSION, enc.orderSnapshot(0x0BA3L, 0, next), t);
            long n = 0;
            for (int i = from; i < r.sink().events().size(); i++) {
                final CoreEngineEvent e = r.sink().events().get(i);
                if (e instanceof CoreEngineEvent.LedgerBalance b) {
                    lines.add("B " + b.userId() + " " + b.assetId() + " " + b.available() + " " + b.locked());
                } else if (e instanceof CoreEngineEvent.LedgerHold h) {
                    lines.add("H " + h.orderId() + " " + h.userId() + " " + h.assetId() + " " + h.remaining());
                } else if (e instanceof CoreEngineEvent.LedgerPageEnd end) {
                    onePage(end.nextUserId());
                } else if (e instanceof CoreEngineEvent.OrderSnapshotEntry s) {
                    lines.add(o(s.orderId(), s.userId(), s.marketId(), s.status() == null ? -1 : s.status().code(), s.price(),
                            s.quantity(), s.filledQty(), s.remainingQty(), s.holdAssetId(), s.holdAmount(), s.meOrderId(),
                            s.sliceSeq()));
                } else if (e instanceof CoreEngineEvent.OrderSnapshotEnd end) {
                    n = end.nextOrderId();
                }
            }
            from = r.sink().events().size();
            if (n == 0 || n <= next) {
                break;
            }
            next = n;
        }
        final CoreApplyRunner.Report f = r.query(CoreApplyRunner.ADMIN_SESSION, 0x0BA4L, t);
        final List<String> out = new ArrayList<>(lines);
        out.add("F " + f.consumePosition() + " " + f.lastAppliedTradeId() + " " + f.meEpoch() + " " + f.lastAppliedJournalSeq());
        out.add("L " + f.feedHalted() + " " + f.haltReason());
        return out;
    }

    // ------------------------------------------------------------------ a live cluster

    public static List<String> of(final T1Session admin) {
        final CoreFrames enc = new CoreFrames();
        final MessageHeaderDecoder h = new MessageHeaderDecoder();
        final TreeSet<String> lines = new TreeSet<>();
        admin.skipToEnd();
        admin.offer(enc.ledgerPage(0x0BA1L, 0L, 0L, LEDGER_ROWS));
        final byte[] ledgerEnd = collect(admin, h, lines, LedgerPageEndDecoder.TEMPLATE_ID, 0x0BA1L);
        onePage(new LedgerPageEndDecoder().wrapAndApplyHeader(new UnsafeBuffer(ledgerEnd), 0, h).nextUserId());
        long next = 0;
        while (true) {
            admin.offer(enc.orderSnapshot(0x0BA3L, 0, next));
            final byte[] end = collect(admin, h, lines, 107, 0x0BA3L);
            final long n = new OrderSnapshotEndDecoder().wrapAndApplyHeader(new UnsafeBuffer(end), 0, h).nextOrderId();
            if (n == 0 || n <= next) {
                break;
            }
            next = n;
        }
        admin.offer(enc.query(0x0BA4L));
        final byte[] rep = admin.next(x -> T1Session.templateOf(x) == 17 && T1Session.correlationOf(x) == 0x0BA4L,
                T1Session.TIMEOUT_MS);
        if (rep == null) {
            throw new IllegalStateException("no FeedPositionReport");
        }
        final FeedPositionReportDecoder f = new FeedPositionReportDecoder().wrapAndApplyHeader(new UnsafeBuffer(rep), 0, h);
        final List<String> out = new ArrayList<>(lines);
        out.add("F " + f.consumePosition() + " " + f.lastAppliedTradeId() + " " + f.meEpoch() + " " + f.lastAppliedJournalSeq());
        out.add("L " + (f.feedHaltedRaw() == 1) + " " + f.haltReasonRaw());
        return out;
    }

    /** Collects the dump frames until the end template {@code endTemplate} with {@code corr}; returns the end frame. */
    private static byte[] collect(final T1Session s, final MessageHeaderDecoder h, final TreeSet<String> lines,
                                  final int endTemplate, final long corr) {
        while (true) {
            final byte[] f = s.next(x -> true, T1Session.TIMEOUT_MS);
            if (f == null) {
                throw new IllegalStateException("the dump stopped before template " + endTemplate);
            }
            final UnsafeBuffer b = new UnsafeBuffer(f);
            switch (T1Session.templateOf(f)) {
                case LedgerPageDecoder.TEMPLATE_ID -> {
                    final LedgerPageDecoder p = new LedgerPageDecoder().wrapAndApplyHeader(b, 0, h);
                    p.users().forEach(u -> { });
                    for (final LedgerPageDecoder.BalancesDecoder d : p.balances()) {
                        lines.add("B " + d.userId() + " " + d.assetId() + " " + d.available() + " " + d.locked());
                    }
                    for (final LedgerPageDecoder.HoldsDecoder d : p.holds()) {
                        lines.add("H " + d.orderId() + " " + d.userId() + " " + d.assetId() + " " + d.remaining());
                    }
                }
                case 106 -> {
                    for (final OrderSnapshotBatchDecoder.OrdersDecoder d
                            : new OrderSnapshotBatchDecoder().wrapAndApplyHeader(b, 0, h).orders()) {
                        lines.add(o(d.orderId(), d.userId(), d.marketId(), d.statusRaw(), d.price(), d.quantity(), d.filledQty(),
                                d.remainingQty(), d.holdAssetId(), d.holdAmount(), d.meOrderId(), d.sliceSeq()));
                    }
                }
                default -> { }
            }
            if (T1Session.templateOf(f) == endTemplate && T1Session.correlationOf(f) == corr) {
                return f;
            }
        }
    }
}
