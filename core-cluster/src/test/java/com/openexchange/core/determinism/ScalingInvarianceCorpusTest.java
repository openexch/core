// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.MarketRisk;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.ReferencePrice;
import com.openexchange.core.application.engine.order.RequestTable;
import com.openexchange.core.application.engine.order.UserRisk;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Scaling invariance: every determinism corpus scenario runs twice, once on {@code MILLISECONDS} with each scenario
 * time as written, once on {@code MICROSECONDS} with each scenario time times 1000 (the {@code CLOCK} and {@code TICK}
 * values and a client's {@code CREATE exp=} GTD instant; durations such as {@code LIMITS orderTtlMs=} are named in ms on
 * the wire and stay as written). The two runs must be the same exchange: the same event stream (every decision,
 * balance, hold and dispatch), the same order, request, rate and market state, the same egress frames, money journal
 * records and order journal records byte for byte, and the same snapshot bytes, except that each field on a fixed
 * time-field list holds its value times 1000 ({@link TimeFieldsAtScale}). A field outside the list that differs fails,
 * named; {@code ScalingInvarianceControlTest} shows that a non-time field scaled by 1000 fails.
 *
 * <p>What it proves: every duration that meets cluster time goes through the bound {@code ClusterTime}. A raw
 * {@code 1_000L} bucket, an unconverted ms TTL or replace window (order_amend_window_slow ticks across an open one),
 * or a client GTD instant compared in another unit diverges here (the rate window, the request TTL, the replace
 * deadline, an EXPIRED reject).</p>
 */
@RunWith(Parameterized.class)
public class ScalingInvarianceCorpusTest {

    private static final Path DIR = Path.of("src", "test", "resources", "determinism");
    private static final ClusterTime MICROS = ClusterTime.of(TimeUnit.MICROSECONDS);
    private static final long SCALE = 1_000L;

    /**
     * The time fields of the replicated state (snapshot fields F17): cluster instants, times 1000 at microseconds.
     * {@code orderRequestTtlMs} and {@code moneyRequestTtlMs} are durations named in ms and stay as written; the rate buckets ({@code secBucket},
     * {@code minBucket}) are bucket numbers, equal on both runs.
     */
    static final Set<String> TIME_FIELDS = Set.of("expiresAtUs", "createdAtUs", "updatedAtUs", "replaceDeadlineUs",
            "lastTickTs", "lastLogTime", "lastTradeTime", "maxAge", "maxSkew", "priceTime", "validUntil", "candidateTime");

    @Parameters(name = "{0}")
    public static Collection<Object[]> scenarios() throws IOException {
        try (Stream<Path> s = Files.list(DIR)) {
            final List<Object[]> out = s.filter(p -> p.toString().endsWith(".scenario")).sorted()
                    .map(p -> new Object[]{p.getFileName().toString().replace(".scenario", ""), p})
                    .collect(Collectors.toList());
            if (out.isEmpty()) {
                throw new IllegalStateException("vacuous: no scenario in " + DIR);
            }
            return out;
        }
    }

    private final String name;
    private final Path scenario;

    public ScalingInvarianceCorpusTest(final String name, final Path scenario) {
        this.name = name;
        this.scenario = scenario;
    }

    @Test
    public void microsecondsTimesAThousandIsTheSameExchange() throws IOException {
        final List<String> lines = Files.readAllLines(scenario, StandardCharsets.UTF_8);
        final CoreScenarioRunner ms = CoreScenarioRunner.newRunner(ClusterTime.of(TimeUnit.MILLISECONDS), 1L);
        final WireCapture msWire = ms.captureWire();
        ms.execAll(lines);
        final CoreScenarioRunner us = CoreScenarioRunner.newRunner(MICROS, SCALE);
        final WireCapture usWire = us.captureWire();
        us.execAll(lines);
        COVERAGE[0] += msWire.egress.size();
        COVERAGE[1] += msWire.moneyJournal.size();
        COVERAGE[2] += msWire.orderJournal.size();
        assertSameExchange(name, ms, us);
        assertSameWire(name, msWire, usWire);
    }

    /** Frames, money journal records and order journal records seen over the whole corpus (non-vacuity). */
    private static final long[] COVERAGE = new long[3];

    @org.junit.AfterClass
    public static void theCorpusEncodedEveryKindOfRecord() {
        assertTrue("vacuous: no egress frame compared", COVERAGE[0] > 0);
        assertTrue("vacuous: no money journal record compared", COVERAGE[1] > 0);
        assertTrue("vacuous: no order journal record compared", COVERAGE[2] > 0);
    }

    /** The production encodings, byte for byte, with the wire time fields times 1000. */
    static void assertSameWire(final String name, final WireCapture ms, final WireCapture us) {
        TimeFieldsAtScale.assertFrames(name + " egress", TimeFieldsAtScale.MONEY, ms.egress, us.egress);
        TimeFieldsAtScale.assertFrames(name + " money journal", TimeFieldsAtScale.MONEY_JOURNAL, ms.moneyJournal,
                us.moneyJournal);
        TimeFieldsAtScale.assertFrames(name + " order journal", TimeFieldsAtScale.ORDER_JOURNAL, ms.orderJournal,
                us.orderJournal);
    }

    /** The comparison: events, then state by name, then the snapshot bytes. */
    static void assertSameExchange(final String name, final CoreScenarioRunner ms, final CoreScenarioRunner us) {
        assertEvents(name, ms.renderedEvents(), us.renderedEvents());
        final CoreEngine a = ms.engine();
        final CoreEngine b = us.engine();
        ConservationInvariantTest.assertStructural(a, name + " (ms)");
        ConservationInvariantTest.assertStructural(b, name + " (us)");
        assertTime(name + " lastLogTime", a.getLastLogTime(), b.getLastLogTime());
        assertOrders(name, a.orders(), b.orders());
        assertRequests(name, ms, us);
        assertUsers(name, a.orders(), b.orders());
        assertEquals(name + " replace windows that ran past their deadline (a count, not a time)",
                a.orders().replaceSlowCount(), b.orders().replaceSlowCount());
        for (int m = 1; m < UserRisk.MARKET_SLOTS; m++) {
            assertFields(name + " market " + m, a.orders().market(m), b.orders().market(m), MarketRisk.class);
        }
        TimeFieldsAtScale.assertSnapshot(name, ms.snapshotBytes(), us.snapshotBytes(), ms::writtenFingerprint,
                us::writtenFingerprint);
    }

    /**
     * The rendered streams: equal line for line. The one rendered time is the {@code detail} of an EXPIRED order
     * reject (the client's GTD instant): times 1000. The first difference names its field.
     */
    static void assertEvents(final String name, final List<String> a, final List<String> b) {
        final int n = Math.min(a.size(), b.size());
        for (int i = 0; i < n; i++) {
            if (!a.get(i).equals(scaleExpiredDetailDown(a.get(i), b.get(i)))) {
                fail("decision mismatch at " + name + " event " + i + " " + firstDifferingField(a.get(i), b.get(i))
                        + "\n  ms: " + a.get(i) + "\n  us: " + b.get(i));
            }
        }
        if (a.size() != b.size()) {
            fail("decision mismatch at " + name + ": " + a.size() + " events on ms, " + b.size() + " on us; first extra: "
                    + (a.size() > n ? "ms " + a.get(n) : "us " + b.get(n)));
        }
    }

    /**
     * {@code us} with the detail of an EXPIRED reject divided by 1000, when {@code ms} is an EXPIRED reject whose detail
     * is exactly that; otherwise {@code us} unchanged (and the comparison names the field).
     */
    private static String scaleExpiredDetailDown(final String ms, final String us) {
        final String prefix = "ORDERREJECT ";
        if (!ms.startsWith(prefix) || !ms.contains(" reason=EXPIRED detail=") || !us.contains(" reason=EXPIRED detail=")) {
            return us;
        }
        final int at = us.lastIndexOf(" detail=") + " detail=".length();
        final long detail = Long.parseLong(us.substring(at));
        final long msDetail = Long.parseLong(ms.substring(ms.lastIndexOf(" detail=") + " detail=".length()));
        return MICROS.fromEpochMillis(msDetail) == detail ? us.substring(0, at) + msDetail : us;
    }

    private static String firstDifferingField(final String a, final String b) {
        final String[] x = a.split(" ");
        final String[] y = b.split(" ");
        if (!x[0].equals(y[0])) {
            return "event kind " + x[0] + " != " + y[0];
        }
        for (int i = 1; i < Math.min(x.length, y.length); i++) {
            if (!x[i].equals(y[i])) {
                return x[0] + " field " + x[i].split("=")[0] + ": " + x[i] + " != " + y[i];
            }
        }
        return x[0] + " field count " + x.length + " != " + y.length;
    }

    private static void assertTime(final String what, final long ms, final long us) {
        final long expected = MICROS.fromEpochMillis(ms); // saturating: "never" stays "never"
        assertEquals(what + " (time field: us must be ms x 1000)", expected, us);
    }

    private static void assertOrders(final String name, final OrderEngine a, final OrderEngine b) {
        assertEquals(name + " order count", a.orders().size(), b.orders().size());
        a.orders().forEachByOrderId(o -> {
            final CoreOrder other = b.orders().get(o.orderId);
            if (other == null) {
                fail(name + " order " + o.orderId + " exists on ms only");
            }
            assertFields(name + " order " + o.orderId, o, other, CoreOrder.class);
        });
    }

    /**
     * The request rows: every field as {@link #assertFields}, except the fingerprint, which hashes a create's GTD
     * instant (a time): compared as the scenario wrote the command.
     */
    private static void assertRequests(final String name, final CoreScenarioRunner ms, final CoreScenarioRunner us) {
        final List<RequestTable.Entry> x = new ArrayList<>();
        final List<RequestTable.Entry> y = new ArrayList<>();
        ms.engine().orders().requests().forEachOrdered(x::add);
        us.engine().orders().requests().forEachOrdered(y::add);
        assertEquals(name + " request count", x.size(), y.size());
        for (int i = 0; i < x.size(); i++) {
            final RequestTable.Entry a = copy(x.get(i));
            final RequestTable.Entry b = copy(y.get(i));
            assertEquals(name + " request " + i + " fingerprint (as written)", ms.writtenFingerprint(a.fingerprint),
                    us.writtenFingerprint(b.fingerprint));
            a.fingerprint = 0;
            b.fingerprint = 0;
            assertFields(name + " request " + i, a, b, RequestTable.Entry.class);
        }
    }

    private static RequestTable.Entry copy(final RequestTable.Entry e) {
        final RequestTable.Entry c = new RequestTable.Entry();
        for (final Field f : RequestTable.Entry.class.getFields()) {
            if (!Modifier.isStatic(f.getModifiers()) && !Modifier.isFinal(f.getModifiers())) {
                try {
                    f.set(c, f.get(e));
                } catch (final IllegalAccessException impossible) {
                    throw new AssertionError(impossible);
                }
            }
        }
        return c;
    }

    private static void assertUsers(final String name, final OrderEngine a, final OrderEngine b) {
        final List<UserRisk> x = new ArrayList<>();
        final List<UserRisk> y = new ArrayList<>();
        a.forEachUserByUserId(x::add);
        b.forEachUserByUserId(y::add);
        assertEquals(name + " user count", x.size(), y.size());
        for (int i = 0; i < x.size(); i++) {
            final UserRisk u = x.get(i);
            final UserRisk v = y.get(i);
            final String what = name + " user " + u.userId;
            assertEquals(what + " userId", u.userId, v.userId);
            assertEquals(what + " secBucket (a bucket number, not a time)", u.secBucket, v.secBucket);
            assertEquals(what + " secCount", u.secCount, v.secCount);
            assertEquals(what + " minBucket (a bucket number, not a time)", u.minBucket, v.minBucket);
            assertEquals(what + " minCount", u.minCount, v.minCount);
            for (int m = 0; m < UserRisk.MARKET_SLOTS; m++) {
                assertEquals(what + " position " + m, u.position(m), v.position(m));
            }
        }
    }

    /** Every public instance field of {@code type}: a time field is times 1000, any other field is equal. */
    private static <T> void assertFields(final String what, final T a, final T b, final Class<T> type) {
        try {
            for (final Field f : type.getFields()) {
                if (Modifier.isStatic(f.getModifiers())) {
                    continue;
                }
                final Object x = f.get(a);
                final Object y = f.get(b);
                if (TIME_FIELDS.contains(f.getName())) {
                    assertTime(what + " " + f.getName(), (Long) x, (Long) y);
                } else if (x instanceof ReferencePrice p) {
                    assertFields(what + " reference", p, (ReferencePrice) y, ReferencePrice.class);
                } else if (x instanceof long[] xs) {
                    assertEquals(what + " " + f.getName(), Arrays.toString(xs), Arrays.toString((long[]) y));
                } else {
                    assertEquals(what + " " + f.getName() + " (not a time field)", x, y);
                }
            }
        } catch (final IllegalAccessException e) {
            throw new AssertionError(e);
        }
    }
}
