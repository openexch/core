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

    /** {@code golden} without the money schema 11 appended fields: what a money schema 10 build rendered. */
    static String withoutAppendedFields(final String golden) {
        return APPENDED.matcher(golden).replaceAll("");
    }

    /** The goldens added since money schema 10 (AmendOrder newClientOrderId has no money schema 10 form). */
    static final Set<String> ADDED_SINCE_V10 =
            Set.of("order_amend_new_client_id_aborted", "order_amend_new_client_id_resolved");

    private record Pin(int lines, String sha256) {
    }

    private static TreeMap<String, Pin> pins() throws IOException {
        final TreeMap<String, Pin> out = new TreeMap<>();
        for (final String line : Files.readAllLines(PINS, StandardCharsets.UTF_8)) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            final String[] f = line.split(" ");
            out.put(f[0], new Pin(Integer.parseInt(f[1]), f[2]));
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
        final List<String> out = new ArrayList<>();
        final String stripped = withoutAppendedFields(golden);
        final int lines = (int) stripped.chars().filter(c -> c == '\n').count();
        if (pin == null) {
            out.add(name + ": a golden with no money schema 10 pin (a scenario added since is named in ADDED_SINCE_V10)");
        } else if (lines != pin.lines()) {
            out.add(name + ": " + lines + " lines, money schema 10 had " + pin.lines() + " (an event was added or removed)");
        } else if (!sha256(stripped).equals(pin.sha256())) {
            out.add(name + ": the golden without the appended fields differs from money schema 10 (a sequence or an old"
                    + " field changed)");
        }
        return out;
    }

    @Test
    public void everyGoldenWithoutTheAppendedFieldsIsTheMoneySchema10Golden() throws IOException {
        final TreeMap<String, Pin> pins = pins();
        final List<String> failures = new ArrayList<>();
        int checked = 0;
        int added = 0;
        try (Stream<Path> files = Files.list(DIR)) {
            for (final Path p : files.filter(f -> f.toString().endsWith(".golden")).sorted().toList()) {
                final String name = p.getFileName().toString().replace(".golden", "");
                if (ADDED_SINCE_V10.contains(name)) {
                    if (pins.containsKey(name)) {
                        failures.add(name + ": added since money schema 10 but pinned as money schema 10 content");
                    }
                    added++;
                    continue;
                }
                failures.addAll(violations(name, Files.readString(p, StandardCharsets.UTF_8), pins.remove(name)));
                checked++;
            }
        }
        pins.keySet().forEach(n -> failures.add(n + ": pinned but no longer in the corpus"));
        assertEquals(String.join("\n", failures), List.of(), failures);
        assertTrue("the corpus was read", checked >= 40);
        assertEquals("every scenario added since money schema 10 is in the corpus", ADDED_SINCE_V10.size(), added);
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
