// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.TestClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.MarketRisk;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.RequestTable;
import com.openexchange.core.application.engine.order.UserRisk;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.ByteOrder;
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
import static org.junit.Assert.fail;

/**
 * Scaling invariance: every determinism corpus scenario runs twice, once as written at {@code MILLISECONDS}, once
 * with every {@code CLOCK} and {@code TICK} value times 1000 at {@code MICROSECONDS} (durations such as
 * {@code LIMITS ttlMs=} and a client's {@code CREATE exp=} epoch ms stay as written). The two runs must be the same
 * exchange: the same event stream (every decision, balance, hold and dispatch), the same order, request, rate and
 * market state, and the same snapshot bytes, except that each field on the fixed time-field list holds its value times
 * 1000. A field outside the list that differs fails, named.
 *
 * <p>What it proves before microseconds exist: every duration that meets cluster time goes through the bound
 * {@code ClusterTime}. A raw {@code 1_000L} bucket, an unconverted ms TTL or replace window, or a client epoch-ms GTD
 * compared with cluster time diverges here (the rate window, the request TTL, the replace deadline, an EXPIRED
 * reject).</p>
 */
@RunWith(Parameterized.class)
public class ScalingInvarianceCorpusTest {

    private static final Path DIR = Path.of("src", "test", "resources", "determinism");
    private static final ClusterTime MICROS = ClusterTime.of(TimeUnit.MICROSECONDS);
    private static final long SCALE = 1_000L;

    /**
     * The time fields of the replicated state (snapshot fields F17): cluster instants, times 1000 at microseconds.
     * {@code requestTtlMs} is a duration named in ms and stays as written; the rate buckets ({@code secBucket},
     * {@code minBucket}) are bucket numbers, equal on both runs.
     */
    static final Set<String> TIME_FIELDS = Set.of("expiresAtMs", "createdAtMs", "updatedAtMs", "replaceDeadlineMs",
            "lastTickTs", "lastLogTime");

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
        final CoreScenarioRunner ms = CoreScenarioRunner.newRunner(TestClusterTime.MS, 1L);
        ms.execAll(lines);
        final CoreScenarioRunner us = CoreScenarioRunner.newRunner(MICROS, SCALE);
        us.execAll(lines);
        assertSameExchange(name, ms, us);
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
        assertRequests(name, a.orders().requests(), b.orders().requests());
        assertUsers(name, a.orders(), b.orders());
        for (int m = 1; m < UserRisk.MARKET_SLOTS; m++) {
            assertFields(name + " market " + m, a.orders().market(m), b.orders().market(m), MarketRisk.class);
        }
        assertSnapshot(name, ms.snapshotBytes(), us.snapshotBytes());
    }

    /** The rendered streams carry no time field: equal line for line; the first difference names its field. */
    static void assertEvents(final String name, final List<String> a, final List<String> b) {
        final int n = Math.min(a.size(), b.size());
        for (int i = 0; i < n; i++) {
            if (!a.get(i).equals(b.get(i))) {
                fail("decision mismatch at " + name + " event " + i + " " + firstDifferingField(a.get(i), b.get(i))
                        + "\n  ms: " + a.get(i) + "\n  us: " + b.get(i));
            }
        }
        if (a.size() != b.size()) {
            fail("decision mismatch at " + name + ": " + a.size() + " events on ms, " + b.size() + " on us; first extra: "
                    + (a.size() > n ? "ms " + a.get(n) : "us " + b.get(n)));
        }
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

    private static void assertRequests(final String name, final RequestTable a, final RequestTable b) {
        final List<RequestTable.Entry> x = new ArrayList<>();
        final List<RequestTable.Entry> y = new ArrayList<>();
        a.forEachOrdered(x::add);
        b.forEachOrdered(y::add);
        assertEquals(name + " request count", x.size(), y.size());
        for (int i = 0; i < x.size(); i++) {
            assertFields(name + " request " + i, x.get(i), y.get(i), RequestTable.Entry.class);
        }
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
            assertEquals(what + " position", Arrays.toString(u.position), Arrays.toString(v.position));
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

    /**
     * The sealed payloads: equal length, and every byte that differs lies in an 8-byte little-endian long whose value
     * on microseconds is its value on milliseconds times 1000 (the int64 time fields). Anything else is named by its
     * payload offset.
     */
    static void assertSnapshot(final String name, final byte[] ms, final byte[] us) {
        assertEquals(name + " snapshot length", ms.length, us.length);
        final int from = SnapshotEnvelope.payloadOffset(); // the envelope header carries the CRC of the payload
        final UnsafeBuffer a = new UnsafeBuffer(ms);
        final UnsafeBuffer b = new UnsafeBuffer(us);
        int i = from;
        while (i < ms.length) {
            if (ms[i] == us[i]) {
                i++;
                continue;
            }
            int explained = -1;
            for (int o = Math.max(from, i - 7); o <= i && o + 8 <= ms.length; o++) {
                final long x = a.getLong(o, ByteOrder.LITTLE_ENDIAN);
                final long y = b.getLong(o, ByteOrder.LITTLE_ENDIAN);
                if (x != y && MICROS.fromEpochMillis(x) == y) {
                    explained = o;
                    break;
                }
            }
            if (explained < 0) {
                fail(name + " snapshot payload differs at offset " + (i - from) + " (ms byte " + ms[i] + ", us byte "
                        + us[i] + "): not a time field times 1000");
            }
            i = explained + 8;
        }
    }
}
