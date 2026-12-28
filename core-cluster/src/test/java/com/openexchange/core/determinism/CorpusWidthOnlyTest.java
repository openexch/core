// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Money schema 11 widens the order frames and adds no event: every golden of the determinism corpus, with the fields
 * appended since money schema 10 removed from its lines, is the money schema 10 golden line for line (same line count,
 * same SHA-256). A changed sequence, a dropped or an added line, or a changed value of an old field fails here, while
 * a golden that only gained the appended fields passes. The money schema 10 digests are committed in
 * {@code corpus-width/determinism-v10.sha256}, which holds the money schema 10 content only. A scenario added since
 * (one that exercises a money schema 11 command field and so has no money schema 10 form) is named in
 * {@link #ADDED_SINCE_V10}: it has no pin, and its golden is pinned by {@code DeterminismCorpusTest} alone.
 *
 * <p>Behaviour 5 only: the scenarios in {@link #RE_RECORDED_UNDER_BEHAVIOUR_5} were behaviour-1 order lifecycle runs;
 * their setup and feed lines were rewritten for behaviour 5 and their goldens re-recorded, so they are not money schema
 * 10 content and have no {@code v10} pin. Those whose story is unchanged ({@link #BEHAVIOUR_5_SAME_STORY}) carry a
 * {@code b1} pin instead: their golden, with the appended fields and then the behaviour-5 additions removed
 * ({@link #withoutBehaviour5Additions}), is the behaviour-1 golden of commit e73590e through the same two functions,
 * line for line. The other two ({@code order_ioc_rest_cancel}: behaviour 5 ends an IOC at the ME, not with a core
 * cancel; {@code core_lifecycle_production_shape}: a regenerated stream) are pinned by {@code DeterminismCorpusTest}
 * alone.</p>
 */
public class CorpusWidthOnlyTest {

    private static final Path DIR = Path.of("src", "test", "resources", "determinism");
    private static final Path PINS = Path.of("src", "test", "resources", "corpus-width", "determinism-v10.sha256");
    /**
     * The fields appended since money schema 10, as a golden line renders them ({@code " name=value"}): on order event
     * and replay lines {@code liquidity}, {@code cumQuoteQty} and {@code replaceClientOrderId}; on ORDERACK lines
     * {@code filledQty}, {@code remainingQty} and {@code cumQuoteQty}; on ORDERSNAP lines {@code cumQuoteQty}. None of
     * these names is a money schema 10 field name in a golden (the old fields render as {@code filled=} and
     * {@code remaining=}).
     */
    private static final Pattern APPENDED = Pattern.compile(
            " (liquidity|cumQuoteQty|replaceClientOrderId|filledQty|remainingQty)=\\S+");

    /**
     * {@code golden} without the money schema 11 appended fields: what a money schema 10 build rendered. Cluster time is
     * microseconds since money schema 11 and the corpus runs at microseconds (every scenario time times 1000): the one
     * time a golden renders, the client's GTD instant in an EXPIRED reject's detail, is put back in milliseconds.
     */
    static String withoutAppendedFields(final String golden) {
        final java.util.regex.Matcher m = EXPIRED_DETAIL.matcher(APPENDED.matcher(golden).replaceAll(""));
        final StringBuilder out = new StringBuilder();
        while (m.find()) {
            final long us = Long.parseLong(m.group(2));
            if (us % 1_000L != 0) {
                throw new IllegalStateException("an EXPIRED detail that is not a whole millisecond: " + m.group());
            }
            m.appendReplacement(out, m.group(1) + (us / 1_000L));
        }
        m.appendTail(out);
        return out.toString();
    }

    /** The detail of an EXPIRED order reject: the client's GTD instant, in cluster time units. */
    private static final Pattern EXPIRED_DETAIL = Pattern.compile("(reason=EXPIRED detail=)(\\d+)");

    /**
     * The goldens added since cluster time is microseconds: no money schema 10 form (a replace window crossed while open,
     * the armed money journal, the worst price and the wait of a halted market, the two request times), pinned by {@code DeterminismCorpusTest} alone.
     */
    static final Set<String> ADDED_IN_MICROSECONDS = Set.of("core_limits_set", "money_journal_times",
            "order_amend_window_slow", "market_halt_and_reopen", "services_gone_and_back");

    /** The goldens added since money schema 10 (AmendOrder newClientOrderId has no money schema 10 form). */
    static final Set<String> ADDED_SINCE_V10 =
            Set.of("order_amend_new_client_id_aborted", "order_amend_new_client_id_resolved");

    /** The behaviour-1 order lifecycle scenarios whose setup and feed lines were rewritten for behaviour 5. */
    static final Set<String> RE_RECORDED_UNDER_BEHAVIOUR_5 = Set.of("core_lifecycle_production_shape",
            "order_amend_aborted", "order_amend_new_client_id_aborted", "order_amend_new_client_id_resolved",
            "order_amend_resolved", "order_cancel_terminal_release", "order_fill_partial_then_filled",
            "order_gtd_expiry_cancel_once", "order_ioc_rest_cancel", "synth_iceberg_three_slices",
            "synth_stop_buy_budget_child", "synth_stop_sell_trigger_fill", "synth_trailing_buy_arm_trigger");

    /** The re-recorded scenarios whose golden tells the behaviour-1 story once the behaviour-5 additions are removed. */
    static final Set<String> BEHAVIOUR_5_SAME_STORY = Set.of(
            "order_amend_aborted", "order_amend_new_client_id_aborted", "order_amend_new_client_id_resolved",
            "order_amend_resolved", "order_cancel_terminal_release", "order_fill_partial_then_filled",
            "order_gtd_expiry_cancel_once", "synth_iceberg_three_slices",
            "synth_stop_buy_budget_child", "synth_stop_sell_trigger_fill", "synth_trailing_buy_arm_trigger");

    /** The genesis lines of {@code V3GENESIS}: the ADOPT at behaviour 5 and its CONFIGAPPLIED. */
    private static final Set<String> GENESIS_LINES = Set.of("ADMINACK corr=7004 ref=70 result=ADOPTED reason=0 cfg=4",
            "CONFIGAPPLIED kind=CORE market=0 version=4");
    /** Fields only behaviour 5 renders: the AMEND's expectedOldRemaining and a terminal's ME reason. */
    private static final Pattern BEHAVIOUR_5_FIELDS = Pattern.compile(" (eor|meReason)=\\S+");
    /** The worst price a MARKET create carries: behaviour 1 sent 0. */
    private static final Pattern MARKET_CREATE_PRICE =
            Pattern.compile("^((?:MEDISPATCH|DISPATCHREPLY) .* kind=CREATE .* type=1 side=[01] )px=\\d+ ");
    private static final Pattern TIF = Pattern.compile(" tif=\\S+");
    private static final Pattern SEQ = Pattern.compile(" seq=(\\d+)");

    /**
     * {@code golden} as behaviour 1 rendered the same story: without the genesis lines, the {@code RELEASE_ID} mints and
     * their resync replies, {@code RELEASEFX} and {@code FEEDPOS} lines, and the {@code eor} and {@code meReason} fields;
     * with {@code px=0} on every MARKET create (its worst price is newer);
     * without {@code tif} on dispatch lines (the behaviour-5 wire timeInForce sends GTD and every non-CREATE kind as 0);
     * every {@code MEDISPATCH} / {@code DISPATCHREPLY} {@code seq} renumbered to the rank of that dispatch among the
     * trading dispatches (CREATE, CANCEL, AMEND), each {@code PENDINGEND} {@code head} to the rank of the highest trading
     * dispatch at or below it and its {@code n} to the trading replies of its page. On a behaviour-1 golden (no genesis,
     * no release mints) it only drops the dispatch {@code tif}.
     */
    static String withoutBehaviour5Additions(final String golden) {
        final String[] lines = golden.split("\n", -1);
        final TreeMap<Long, Integer> rank = new TreeMap<>();
        for (final String l : lines) {
            if (l.startsWith("MEDISPATCH ") && !l.contains(" kind=RELEASE_ID ")) {
                rank.putIfAbsent(seqOf(l), rank.size() + 1);
            }
        }
        final List<String> out = new ArrayList<>();
        int tradingReplies = 0;
        for (String l : lines) {
            if (GENESIS_LINES.contains(l) || l.contains(" kind=RELEASE_ID ") || l.startsWith("RELEASEFX ")
                    || l.startsWith("FEEDPOS ")) {
                continue;
            }
            l = MARKET_CREATE_PRICE.matcher(BEHAVIOUR_5_FIELDS.matcher(l).replaceAll("")).replaceFirst("$1px=0 ");
            if (l.startsWith("MEDISPATCH ") || l.startsWith("DISPATCHREPLY ")) {
                final Integer r = rank.get(seqOf(l));
                if (r == null) {
                    throw new IllegalStateException("a resync reply of no minted trading dispatch: " + l);
                }
                l = SEQ.matcher(TIF.matcher(l).replaceAll("")).replaceFirst(" seq=" + r);
                if (l.startsWith("DISPATCHREPLY ")) {
                    tradingReplies++;
                }
            } else if (l.startsWith("PENDINGEND ")) {
                final long head = Long.parseLong(field(l, "head"));
                final java.util.Map.Entry<Long, Integer> h = rank.floorEntry(head);
                l = l.replaceFirst(" n=\\d+", " n=" + tradingReplies).replaceFirst(" head=\\d+", " head=" + (h == null ? 0 : h.getValue()));
                tradingReplies = 0;
            }
            out.add(l);
        }
        return String.join("\n", out);
    }

    private static long seqOf(final String line) {
        final java.util.regex.Matcher m = SEQ.matcher(line);
        if (!m.find()) {
            throw new IllegalStateException("no seq= on " + line);
        }
        return Long.parseLong(m.group(1));
    }

    private static String field(final String line, final String name) {
        for (final String t : line.split(" ")) {
            if (t.startsWith(name + "=")) {
                return t.substring(name.length() + 1);
            }
        }
        throw new IllegalStateException("no " + name + "= on " + line);
    }

    private record Pin(int lines, String sha256) {
    }

    /** The {@code v10} pins (rows without a prefix). */
    private static TreeMap<String, Pin> pins() throws IOException {
        return pins(false);
    }

    /** The {@code b1} pins (rows prefixed {@code b1}). */
    private static TreeMap<String, Pin> behaviour1Pins() throws IOException {
        return pins(true);
    }

    private static TreeMap<String, Pin> pins(final boolean behaviour1) throws IOException {
        final TreeMap<String, Pin> out = new TreeMap<>();
        for (final String line : Files.readAllLines(PINS, StandardCharsets.UTF_8)) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            final String[] f = line.split(" ");
            final boolean b1 = f[0].equals("b1");
            if (b1 == behaviour1) {
                final int o = b1 ? 1 : 0;
                out.put(f[o], new Pin(Integer.parseInt(f[o + 1]), f[o + 2]));
            }
        }
        return out;
    }

    private static String sha256(final String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The violations of one golden's text against its money schema 10 pin, empty when it is a width-only change. */
    static List<String> violations(final String name, final String golden, final Pin pin) {
        return violations(name, withoutAppendedFields(golden), pin, "money schema 10");
    }

    /** The violations of one re-recorded golden against its behaviour-1 pin, empty when only behaviour-5 additions differ. */
    static List<String> behaviour1Violations(final String name, final String golden, final Pin pin) {
        return violations(name, withoutBehaviour5Additions(withoutAppendedFields(golden)), pin, "behaviour 1");
    }

    private static List<String> violations(final String name, final String stripped, final Pin pin, final String against) {
        final List<String> out = new ArrayList<>();
        final int lines = (int) stripped.chars().filter(c -> c == '\n').count();
        if (pin == null) {
            out.add(name + ": a golden with no " + against + " pin (a scenario added since is named in ADDED_SINCE_V10, a"
                    + " re-recorded one in RE_RECORDED_UNDER_BEHAVIOUR_5)");
        } else if (lines != pin.lines()) {
            out.add(name + ": " + lines + " lines, " + against + " had " + pin.lines() + " (an event was added or removed)");
        } else if (!sha256(stripped).equals(pin.sha256())) {
            out.add(name + ": the golden without the appended fields differs from " + against + " (a sequence or an old"
                    + " field changed)");
        }
        return out;
    }

    @Test
    public void everyGoldenWithoutTheAppendedFieldsIsTheMoneySchema10Golden() throws IOException {
        final TreeMap<String, Pin> pins = pins();
        final int pinned = pins.size();
        final List<String> failures = new ArrayList<>();
        int checked = 0;
        int added = 0;
        int reRecorded = 0;
        try (Stream<Path> files = Files.list(DIR)) {
            for (final Path p : files.filter(f -> f.toString().endsWith(".golden")).sorted().toList()) {
                final String name = p.getFileName().toString().replace(".golden", "");
                if (RE_RECORDED_UNDER_BEHAVIOUR_5.contains(name)) {
                    if (pins.containsKey(name)) {
                        failures.add(name + ": re-recorded under behaviour 5 but pinned as money schema 10 content");
                    }
                    reRecorded++;
                }
                if (ADDED_SINCE_V10.contains(name) || ADDED_IN_MICROSECONDS.contains(name)) {
                    if (pins.containsKey(name)) {
                        failures.add(name + ": added since money schema 10 but pinned as money schema 10 content");
                    }
                    added++;
                    continue;
                }
                if (RE_RECORDED_UNDER_BEHAVIOUR_5.contains(name)) {
                    continue;
                }
                failures.addAll(violations(name, Files.readString(p, StandardCharsets.UTF_8), pins.remove(name)));
                checked++;
            }
        }
        pins.keySet().forEach(n -> failures.add(n + ": pinned but no longer in the corpus"));
        assertEquals(String.join("\n", failures), List.of(), failures);
        assertEquals("every pinned golden was read", pinned, checked);
        assertTrue("the corpus was read", checked > 0);
        assertEquals("every scenario added since money schema 10 is in the corpus",
                ADDED_SINCE_V10.size() + ADDED_IN_MICROSECONDS.size(), added);
        assertEquals("every re-recorded scenario is in the corpus", RE_RECORDED_UNDER_BEHAVIOUR_5.size(), reRecorded);
        assertEquals("the five behaviour-5 goldens that kept their stories keep a v10 pin", 5, checked);
    }

    /**
     * A re-recorded golden whose story is unchanged is the behaviour-1 golden once the behaviour-5 additions are removed:
     * same events, same order, same old fields; only the genesis, the release mints and the listed renderings differ.
     */
    @Test
    public void everySameStoryGoldenWithoutTheBehaviour5AdditionsIsTheBehaviour1Golden() throws IOException {
        final TreeMap<String, Pin> pins = behaviour1Pins();
        assertEquals("exactly the same-story scenarios carry a b1 pin", new java.util.TreeSet<>(BEHAVIOUR_5_SAME_STORY), pins.keySet());
        assertTrue("same-story scenarios are re-recorded ones", RE_RECORDED_UNDER_BEHAVIOUR_5.containsAll(BEHAVIOUR_5_SAME_STORY));
        final List<String> failures = new ArrayList<>();
        for (final String name : new java.util.TreeSet<>(BEHAVIOUR_5_SAME_STORY)) {
            final String golden = Files.readString(DIR.resolve(name + ".golden"), StandardCharsets.UTF_8);
            assertTrue(name + ": a behaviour-5 golden (the genesis ADOPT)", golden.startsWith("ADMINACK corr=7004 ref=70 result=ADOPTED"));
            assertTrue(name + ": a behaviour-5 golden (the release mints)", golden.contains(" kind=RELEASE_ID "));
            failures.addAll(behaviour1Violations(name, golden, pins.get(name)));
        }
        assertEquals(String.join("\n", failures), List.of(), failures);
    }

    /** Negative control: a release mint rendered as a trading command is not a behaviour-5 addition; it fails. */
    @Test
    public void negativeControlAReleaseMintTurnedIntoACancelFails() throws IOException {
        final String golden = Files.readString(DIR.resolve("order_amend_aborted.golden"), StandardCharsets.UTF_8);
        final String forged = golden.replaceFirst(" kind=RELEASE_ID u=0 order=0 old=0 market=0", " kind=CANCEL u=1 order=1 old=101 market=1");
        assertTrue("fixture: the golden changed", !forged.equals(golden));
        assertEquals(List.of(), behaviour1Violations("order_amend_aborted", golden, behaviour1Pins().get("order_amend_aborted")));
        assertEquals(List.of("order_amend_aborted: 21 lines, behaviour 1 had 20 (an event was added or removed)"),
                behaviour1Violations("order_amend_aborted", forged, behaviour1Pins().get("order_amend_aborted")));
    }

    /** The added scenarios exist to carry the v11 replace fields: their goldens do, so they cannot be v10 content. */
    @Test
    public void theScenariosAddedSinceMoneySchema10CarryReplaceClientOrderId() throws IOException {
        for (final String name : ADDED_SINCE_V10) {
            final String golden = Files.readString(DIR.resolve(name + ".golden"), StandardCharsets.UTF_8);
            assertTrue(name, golden.contains(" replaceClientOrderId="));
            assertFalse(name + ": not money schema 10 content", pins().containsKey(name));
        }
    }

    /** An appended field on a line is a width-only change; it passes. */
    @Test
    public void anAppendedFieldIsAWidthOnlyChange() throws IOException {
        final String golden = Files.readString(DIR.resolve("order_event_ring_wrap.golden"), StandardCharsets.UTF_8);
        final String widened = golden.replace("\n", " cumQuoteQty=0 liquidity=NONE\n");
        assertEquals(List.of(), violations("order_event_ring_wrap", widened, pins().get("order_event_ring_wrap")));
    }

    /** Negative control: two swapped lines fail, naming the golden. */
    @Test
    public void negativeControlASwappedLineFails() throws IOException {
        final String golden = Files.readString(DIR.resolve("order_event_ring_wrap.golden"), StandardCharsets.UTF_8);
        final List<String> lines = new ArrayList<>(List.of(golden.split("\n", -1)));
        final String first = lines.get(0);
        lines.set(0, lines.get(1));
        lines.set(1, first);
        assertTrue("fixture: the first two lines differ", !lines.get(0).equals(lines.get(1)));
        assertEquals(List.of("order_event_ring_wrap: the golden without the appended fields differs from money schema 10"
                        + " (a sequence or an old field changed)"),
                violations("order_event_ring_wrap", String.join("\n", lines), pins().get("order_event_ring_wrap")));
    }
}
