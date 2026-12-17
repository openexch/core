// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.feed.FeedState;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.MarketRisk;
import com.openexchange.core.application.engine.order.OrderEventRing;
import com.openexchange.core.application.engine.order.RequestTable;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.OrderEventDecoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import uk.co.real_logic.sbe.ir.Ir;
import uk.co.real_logic.sbe.ir.Token;
import uk.co.real_logic.sbe.otf.AbstractTokenListener;
import uk.co.real_logic.sbe.otf.OtfHeaderDecoder;
import uk.co.real_logic.sbe.otf.OtfMessageDecoder;
import uk.co.real_logic.sbe.xml.IrGenerator;
import uk.co.real_logic.sbe.xml.ParserOptions;
import uk.co.real_logic.sbe.xml.SchemaTransformerFactory;
import uk.co.real_logic.sbe.xml.XmlSchemaParser;

import java.io.InputStream;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * The byte comparison of the scaling-invariance test: the same exchange run on milliseconds and on microseconds (every
 * scenario time times 1000) must encode the same bytes, except the fields on a FIXED list, which hold their
 * millisecond value times 1000 (saturating). Any other byte that differs fails, named by its field.
 *
 * <ul>
 *   <li>Wire frames (the egress, the money journal, the order journal): every field is located through the schema's IR
 *       (SBE on-the-fly decoding), so the list is by field name: {@link #WIRE_TIME_FIELDS}, plus the {@code detail} of
 *       an {@code OrderReject} whose reason is {@code EXPIRED} (the client's GTD instant).</li>
 *   <li>The snapshot image (layout v9): the header's {@code lastLogTime} and the time fields of the order records, the
 *       market records, the request rows and the order-event ring records, at the offsets the layout gives them
 *       ({@link #SNAPSHOT_TIME_FIELDS}); the header's cluster time unit byte is MILLISECONDS on one run and
 *       MICROSECONDS on the other; the FEED_STATE digests hash ME records, ME timestamps included, so they are left
 *       out (their count is compared).</li>
 * </ul>
 * A field that is not on the list and differs, even by exactly a factor of 1000, fails: a duration added raw to cluster
 * time, or a value that is not a time scaled by mistake, cannot pass for a time field.
 */
final class TimeFieldsAtScale {

    private static final ClusterTime MICROS = ClusterTime.of(TimeUnit.MICROSECONDS);

    /** The wire fields that carry a cluster instant, in the money, money journal and order journal schemas. */
    static final Set<String> WIRE_TIME_FIELDS = Set.of("acceptedAtUs", "rejectedAtUs", "createdAtUs", "updatedAtUs",
            "expiresAtUs", "atUs", "meTimestampUs", "clusterTimeUs");

    /** The snapshot fields that carry a cluster instant (layout v9), by record. */
    static final Map<String, List<String>> SNAPSHOT_TIME_FIELDS = Map.of(
            "header", List.of("lastLogTime"),
            "order", List.of("expiresAtUs", "createdAtUs", "updatedAtUs", "replaceDeadlineUs"),
            "market", List.of("lastTickTs"),
            "request", List.of("expiresAtUs"),
            "orderEventRing", List.of("createdAtUs", "updatedAtUs"));

    static final Ir MONEY = ir("/sbe/money-schema.xml");
    // The OTF listener visits appended fields even on a shorter, earlier frame.
    // Select the complete layout for the recorded version, including nested groups.
    private static final Ir MONEY_V12 = ir("/sbe/money-schema.xml", "2:12");
    static final Ir MONEY_JOURNAL = ir("/sbe/money-journal-schema.xml");
    static final Ir ORDER_JOURNAL = ir("/sbe/order-journal-schema.xml");

    private TimeFieldsAtScale() {
    }

    private static Ir ir(final String resource) {
        return ir(resource, "");
    }

    private static Ir ir(final String resource, final String transform) {
        try (InputStream in = TimeFieldsAtScale.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException(resource + " is not on the classpath");
            }
            return new IrGenerator().generate(new SchemaTransformerFactory(transform)
                    .transform(XmlSchemaParser.parse(in, ParserOptions.DEFAULT)));
        } catch (final Exception e) {
            throw new IllegalStateException("cannot read " + resource, e);
        }
    }

    // ------------------------------------------------------------------------------------------- wire frames

    /** One located field of a decoded frame. */
    private record Field(String name, int offset, int length, boolean time) {
    }

    /** Every frame of {@code us} is the frame of {@code ms} with each time field times 1000; nothing else differs. */
    static void assertFrames(final String what, final Ir ir, final List<byte[]> ms, final List<byte[]> us) {
        if (ms.size() != us.size()) {
            throw new AssertionError(what + ": " + ms.size() + " frames on ms, " + us.size() + " on us");
        }
        for (int i = 0; i < ms.size(); i++) {
            assertFrame(what + " frame " + i, ir, ms.get(i), us.get(i));
        }
    }

    /** One frame pair; throws an AssertionError naming the first field that is not explained. */
    static void assertFrame(final String what, final Ir ir, final byte[] ms, final byte[] us) {
        if (ms.length != us.length) {
            throw new AssertionError(what + ": length " + ms.length + " on ms, " + us.length + " on us");
        }
        final List<Field> fields = fields(ir, ms);
        final String message = messageName(ir, ms);
        final boolean[] covered = new boolean[ms.length];
        final UnsafeBuffer a = new UnsafeBuffer(ms);
        final UnsafeBuffer b = new UnsafeBuffer(us);
        for (final Field f : fields) {
            Arrays.fill(covered, f.offset, f.offset + f.length, true);
            final String where = what + " " + message + "." + f.name;
            if (f.time) {
                if (f.length != 8) {
                    throw new AssertionError(where + ": a time field of " + f.length + " bytes");
                }
                final long x = a.getLong(f.offset, ByteOrder.LITTLE_ENDIAN);
                final long y = b.getLong(f.offset, ByteOrder.LITTLE_ENDIAN);
                if (MICROS.fromEpochMillis(x) != y) {
                    throw new AssertionError(where + " (time field): us " + y + " is not ms " + x + " x 1000");
                }
            } else if (!Arrays.equals(ms, f.offset, f.offset + f.length, us, f.offset, f.offset + f.length)) {
                throw new AssertionError(where + " (not a time field) differs: ms " + hex(ms, f.offset, f.length)
                        + ", us " + hex(us, f.offset, f.length));
            }
        }
        for (int i = 0; i < ms.length; i++) {
            if (!covered[i] && ms[i] != us[i]) {
                throw new AssertionError(what + " " + message + ": byte " + i + " (header, group or padding) differs");
            }
        }
    }

    private static String messageName(final Ir ir, final byte[] frame) {
        final OtfHeaderDecoder header = new OtfHeaderDecoder(ir.headerStructure());
        final List<Token> tokens = ir.getMessage(header.getTemplateId(new UnsafeBuffer(frame), 0));
        return tokens == null ? "template " + header.getTemplateId(new UnsafeBuffer(frame), 0) : tokens.get(0).name();
    }

    /** The fields of {@code frame}, located by the IR; an unknown template is refused. */
    private static List<Field> fields(final Ir ir, final byte[] frame) {
        final UnsafeBuffer buffer = new UnsafeBuffer(frame);
        final OtfHeaderDecoder header = new OtfHeaderDecoder(ir.headerStructure());
        final int templateId = header.getTemplateId(buffer, 0);
        final int version = header.getSchemaVersion(buffer, 0);
        final Ir layout = ir == MONEY && version == 12 ? MONEY_V12 : ir;
        final List<Token> tokens = layout.getMessage(templateId);
        if (tokens == null) {
            throw new AssertionError("template " + templateId + " is not in the schema");
        }
        final List<Field> out = new ArrayList<>();
        final boolean reject = templateId == OrderRejectDecoder.TEMPLATE_ID;
        final long[] reason = {-1};
        OtfMessageDecoder.decode(buffer, header.encodedLength(), version,
                header.getBlockLength(buffer, 0), tokens, new AbstractTokenListener() {
                    @Override
                    public void onEncoding(final Token fieldToken, final DirectBuffer b, final int index,
                                           final Token typeToken, final int actingVersion) {
                        out.add(new Field(fieldToken.name(), index, typeToken.encodedLength(),
                                WIRE_TIME_FIELDS.contains(fieldToken.name())));
                    }

                    @Override
                    public void onEnum(final Token fieldToken, final DirectBuffer b, final int index,
                                       final List<Token> t, final int from, final int to, final int actingVersion) {
                        final int length = t.get(from).encodedLength();
                        out.add(new Field(fieldToken.name(), index, length, false));
                        if (reject && "reason".equals(fieldToken.name())) {
                            reason[0] = b.getByte(index) & 0xFF;
                        }
                    }

                    @Override
                    public void onBitSet(final Token fieldToken, final DirectBuffer b, final int index,
                                         final List<Token> t, final int from, final int to, final int actingVersion) {
                        out.add(new Field(fieldToken.name(), index, t.get(from).encodedLength(), false));
                    }
                });
        if (reject && reason[0] == CoreRejectReason.EXPIRED.code()) {
            // the client's GTD instant, named as sent (epoch microseconds of cluster time)
            for (int i = 0; i < out.size(); i++) {
                if ("detail".equals(out.get(i).name)) {
                    final Field f = out.get(i);
                    out.set(i, new Field("detail(EXPIRED: the client's expiresAtUs)", f.offset, f.length, true));
                }
            }
        }
        return out;
    }

    // ------------------------------------------------------------------------------------------- the snapshot

    /** What one byte of the payload is: compared equal, a time field, the unit byte, or a digest left out. */
    private enum Kind { EQUAL, TIME, UNIT, DIGEST, FINGERPRINT }

    /** As below, for images whose request rows carry no GTD create (every fingerprint as written). */
    static void assertSnapshot(final String name, final byte[] ms, final byte[] us) {
        assertSnapshot(name, ms, us, f -> f, f -> f);
    }

    /**
     * The two sealed images: equal length, and every payload byte explained by the fixed list. A request row's
     * fingerprint hashes a create's GTD instant (a time): it is compared as the scenario wrote the command, through
     * each run's {@code written} mapping.
     */
    static void assertSnapshot(final String name, final byte[] ms, final byte[] us,
                               final java.util.function.LongUnaryOperator msWritten,
                               final java.util.function.LongUnaryOperator usWritten) {
        if (ms.length != us.length) {
            throw new AssertionError(name + " snapshot length " + ms.length + " on ms, " + us.length + " on us");
        }
        final int from = SnapshotEnvelope.payloadOffset();
        final int to = ms.length - SnapshotEnvelope.TRAILER_LENGTH;
        final Kind[] kind = new Kind[to];
        final String[] label = new String[to];
        Arrays.fill(kind, Kind.EQUAL);
        layout(name, new UnsafeBuffer(ms), from, to, kind, label);
        final UnsafeBuffer a = new UnsafeBuffer(ms);
        final UnsafeBuffer b = new UnsafeBuffer(us);
        int i = from;
        while (i < to) {
            switch (kind[i]) {
                case TIME -> {
                    final long x = a.getLong(i);
                    final long y = b.getLong(i);
                    if (MICROS.fromEpochMillis(x) != y) {
                        throw new AssertionError(name + " snapshot " + label[i] + " (time field): us " + y
                                + " is not ms " + x + " x 1000");
                    }
                    i += 8;
                }
                case UNIT -> {
                    if (ms[i] != BalanceSnapshotCodec.UNIT_MILLISECONDS || us[i] != BalanceSnapshotCodec.UNIT_MICROSECONDS) {
                        throw new AssertionError(name + " snapshot cluster time unit byte: ms " + ms[i] + ", us " + us[i]);
                    }
                    i++;
                }
                case DIGEST -> i++;
                case FINGERPRINT -> {
                    if (msWritten.applyAsLong(a.getLong(i)) != usWritten.applyAsLong(b.getLong(i))) {
                        throw new AssertionError(name + " snapshot " + label[i] + " differs as written: ms "
                                + a.getLong(i) + ", us " + b.getLong(i));
                    }
                    i += 8;
                }
                default -> {
                    if (ms[i] != us[i]) {
                        throw new AssertionError(name + " snapshot payload differs at offset " + (i - from) + " ("
                                + (label[i] == null ? "not a time field" : label[i] + ", not a time field") + ")\n  ms "
                                + hex(ms, i - 8, 24) + "\n  us " + hex(us, i - 8, 24));
                    }
                    i++;
                }
            }
        }
    }

    /** Marks the fixed-list fields of a v9 payload; any structure it does not know is refused. */
    private static void layout(final String name, final UnsafeBuffer p, final int from, final int to, final Kind[] kind,
                               final String[] label) {
        if (p.getLong(from) != BalanceSnapshotCodec.LAYOUT_V9_TAG) {
            throw new AssertionError(name + " snapshot layout tag " + p.getLong(from));
        }
        final String[] header = {"layoutTag", "lastAppliedTradeId", "consumePosition", "journalSeq", "lastLogTime",
                "nextOrderId", "eventSeq", "dispatchSeq"};
        for (int h = 0; h < header.length; h++) {
            mark(kind, label, from + 8 * h, 8, Kind.EQUAL, "header." + header[h]);
        }
        time(kind, label, from + 32, "header.lastLogTime");
        final int unit = from + BalanceSnapshotCodec.UNIT_OFFSET;
        mark(kind, label, unit, 1, Kind.UNIT, "header.clusterTimeUnit");
        int pos = unit + 1;
        final int sections = p.getInt(pos);
        pos += 4;
        for (int s = 0; s < sections; s++) {
            final short id = p.getShort(pos);
            final int length = p.getInt(pos + 2);
            final int body = pos + 6;
            final int end = body + length;
            switch (id) {
                case BalanceSnapshotCodec.SECTION_ORDERS -> records(name, p, body, end, 4, CoreOrder.SNAPSHOT_BYTES, "order",
                        Map.of("expiresAtUs", 15 * 8, "createdAtUs", 22 * 8, "updatedAtUs", 23 * 8,
                                "replaceDeadlineUs", 32 * 8), kind, label);
                case BalanceSnapshotCodec.SECTION_MARKET_STATE -> records(name, p, body, end, 4, MarketRisk.SNAPSHOT_BYTES,
                        "market", Map.of("lastTickTs", 11 * 8), kind, label);
                case BalanceSnapshotCodec.SECTION_REQUEST_IDS -> {
                    records(name, p, body, end, 8 + 4, RequestTable.ENTRY_BYTES, "request",
                            Map.of("expiresAtUs", 5 * 8), kind, label);
                    for (int r = 0; r < p.getInt(body + 8); r++) {
                        mark(kind, label, body + 12 + r * RequestTable.ENTRY_BYTES + 4 * 8, 8, Kind.FINGERPRINT,
                                "request[" + r + "].fingerprint");
                    }
                }
                case BalanceSnapshotCodec.SECTION_ORDER_EVENT_RING -> records(name, p, body, end,
                        BalanceSnapshotCodec.ORDER_EVENT_RING_HEAD_BYTES, OrderEventRing.RECORD_BYTES, "orderEventRing",
                        Map.of("createdAtUs", OrderEventDecoder.createdAtUsEncodingOffset(),
                                "updatedAtUs", OrderEventDecoder.updatedAtUsEncodingOffset()), kind, label);
                case BalanceSnapshotCodec.SECTION_FEED_STATE -> {
                    mark(kind, label, body + 92, 8, Kind.DIGEST, "feedState.freshDigest");
                    mark(kind, label, body + FeedState.DIGEST_HEAD_BYTES, end - body - FeedState.DIGEST_HEAD_BYTES,
                            Kind.DIGEST, "feedState.digestWindow");
                }
                default -> mark(kind, label, body, length, Kind.EQUAL, "section " + id);
            }
            pos = end;
        }
        if (pos != to) {
            throw new AssertionError(name + " snapshot sections end at " + pos + ", the payload at " + to);
        }
    }

    /** {@code count} records of {@code size} bytes after a head whose first int is the count. */
    private static void records(final String name, final UnsafeBuffer p, final int body, final int end, final int head,
                                final int size, final String record, final Map<String, Integer> times, final Kind[] kind,
                                final String[] label) {
        if (!SNAPSHOT_TIME_FIELDS.get(record).containsAll(times.keySet())
                || !times.keySet().containsAll(SNAPSHOT_TIME_FIELDS.get(record))) {
            throw new AssertionError("the " + record + " time fields " + times.keySet() + " are not the fixed list");
        }
        final int count = record.equals("request") ? p.getInt(body + 8)
                : record.equals("orderEventRing") ? p.getInt(body + 12) : p.getInt(body);
        if (head + (long) count * size != end - body) {
            throw new AssertionError(name + " snapshot " + record + " section: " + count + " records of " + size
                    + " bytes after a " + head + " byte head do not fill " + (end - body) + " bytes");
        }
        mark(kind, label, body, head, Kind.EQUAL, record + " head");
        for (int r = 0; r < count; r++) {
            final int at = body + head + r * size;
            mark(kind, label, at, size, Kind.EQUAL, record + "[" + r + "]");
            for (final Map.Entry<String, Integer> t : times.entrySet()) {
                time(kind, label, at + t.getValue(), record + "[" + r + "]." + t.getKey());
            }
        }
    }

    private static void time(final Kind[] kind, final String[] label, final int at, final String what) {
        mark(kind, label, at, 8, Kind.TIME, what);
    }

    private static void mark(final Kind[] kind, final String[] label, final int at, final int length, final Kind k,
                             final String what) {
        for (int i = at; i < at + length && i < kind.length; i++) {
            kind[i] = k;
            label[i] = what;
        }
    }

    private static String hex(final byte[] b, final int from, final int length) {
        final StringBuilder sb = new StringBuilder();
        for (int i = Math.max(0, from); i < Math.min(b.length, from + length); i++) {
            sb.append(String.format("%02x", b[i] & 0xff));
        }
        return sb.toString();
    }
}
