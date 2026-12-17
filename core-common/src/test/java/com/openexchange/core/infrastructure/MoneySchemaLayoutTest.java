// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

import com.openexchange.core.infrastructure.routed.MessageHeaderDecoder;
import org.junit.Test;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import javax.xml.parsers.DocumentBuilderFactory;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@link MoneySchemaLayout} against its two sources of truth: the schema XML (every template, every group, every
 * version from 0 to this schema's version, plus the versions just around it) and the generated codecs (each field's
 * {@code *SinceVersion()}, {@code *EncodingOffset()} and {@code *EncodingLength()}, and the compiled
 * {@code BLOCK_LENGTH} / {@code sbeBlockLength()} at this version).
 */
public class MoneySchemaLayoutTest {

    private static final Path SCHEMA = Path.of("src", "main", "resources", "sbe", "money-schema.xml");
    private static final String GENERATED = "com.openexchange.core.infrastructure.routed.";
    private static final Map<String, Integer> PRIMITIVE = Map.of("char", 1, "int8", 1, "uint8", 1, "int16", 2,
            "uint16", 2, "int32", 4, "uint32", 4, "int64", 8, "uint64", 8, "double", 8);

    /** One root or one group of one template, as the XML defines it. */
    private record Block(int templateId, String message, int groupId, String group, int since, List<Element> fields) {
        String where() {
            return message + " (" + templateId + ")" + (group == null ? " root" : "." + group + " entry");
        }
    }

    /** A lookup under test: the table's answer for a block at a version. */
    @FunctionalInterface
    interface Lookup {
        int length(Block b, int version);
    }

    private static final Lookup TABLE = (b, v) -> b.group() == null ? MoneySchemaLayout.blockLength(b.templateId(), v)
            : MoneySchemaLayout.entryLength(b.templateId(), b.groupId(), v);

    // ---------------------------------------------------------------------------------------------- the schema

    private static Element schema() throws Exception {
        return schema(SCHEMA);
    }

    private static Element schema(Path path) throws Exception {
        final DocumentBuilderFactory f = DocumentBuilderFactory.newInstance();
        f.setNamespaceAware(true);
        f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        return f.newDocumentBuilder().parse(path.toFile()).getDocumentElement();
    }

    private static List<Element> children(final Element parent, final String localName) {
        final List<Element> out = new ArrayList<>();
        final NodeList nodes = parent.getChildNodes();
        for (int i = 0; i < nodes.getLength(); i++) {
            final Node n = nodes.item(i);
            if (n instanceof Element e && localName.equals(e.getLocalName() == null ? e.getTagName() : e.getLocalName())) {
                out.add(e);
            }
        }
        return out;
    }

    private static Map<String, Integer> typeSizes(final Element schema) {
        final Map<String, Integer> out = new HashMap<>(PRIMITIVE);
        for (final Element types : children(schema, "types")) {
            final NodeList nodes = types.getChildNodes();
            for (int i = 0; i < nodes.getLength(); i++) {
                if (!(nodes.item(i) instanceof Element t)) {
                    continue;
                }
                switch (t.getTagName()) {
                    case "type" -> out.put(t.getAttribute("name"), PRIMITIVE.get(t.getAttribute("primitiveType"))
                            * (t.getAttribute("length").isEmpty() ? 1 : Integer.parseInt(t.getAttribute("length"))));
                    case "enum", "set" -> out.put(t.getAttribute("name"), PRIMITIVE.get(t.getAttribute("encodingType")));
                    default -> { }
                }
            }
        }
        return out;
    }

    private static int since(final Element e) {
        return e.getAttribute("sinceVersion").isEmpty() ? 0 : Integer.parseInt(e.getAttribute("sinceVersion"));
    }

    private static List<Block> blocks(final Element schema) {
        final List<Block> out = new ArrayList<>();
        for (final Element m : children(schema, "message")) {
            final int id = Integer.parseInt(m.getAttribute("id"));
            final String name = m.getAttribute("name");
            final int since = since(m);
            out.add(new Block(id, name, -1, null, since, children(m, "field")));
            for (final Element g : children(m, "group")) {
                out.add(new Block(id, name, Integer.parseInt(g.getAttribute("id")), g.getAttribute("name"),
                        Math.max(since, since(g)), children(g, "field")));
            }
        }
        return out;
    }

    /** The XML's length of {@code b} at {@code version}: fields laid out in order, those not yet defined left out. */
    private static int xmlLength(final Block b, final int version, final Map<String, Integer> sizes) {
        if (version < b.since()) {
            return -1;
        }
        int offset = 0;
        int end = 0;
        for (final Element f : b.fields()) {
            assertTrue(b.where() + ": no explicit offsets", f.getAttribute("offset").isEmpty());
            offset += sizes.get(f.getAttribute("type"));
            if (Math.max(b.since(), since(f)) <= version) {
                end = offset;
            }
        }
        return end;
    }

    /** The violations of {@code lookup} against the XML, empty when every block at every version agrees. */
    static List<String> xmlViolations(final Lookup lookup) throws Exception {
        final Element s = schema();
        final Map<String, Integer> sizes = typeSizes(s);
        final int top = Integer.parseInt(s.getAttribute("version"));
        final List<String> out = new ArrayList<>();
        for (final Block b : blocks(s)) {
            for (int v = 0; v <= top + 2; v++) {
                final int expected = xmlLength(b, Math.min(v, top), sizes);
                final int got = lookup.length(b, v);
                if (got != expected) {
                    out.add(b.where() + " at v" + v + ": table " + got + ", schema " + expected);
                }
            }
        }
        return out;
    }

    // ---------------------------------------------------------------------------------------------- the codecs

    private static String capitalised(final String s) {
        return Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }

    private static int call(final Class<?> c, final String method) throws Exception {
        final Method m = c.getMethod(method);
        return ((Number) m.invoke(null)).intValue();
    }

    /** The violations of {@code lookup} against the generated codecs' static field constants. */
    static List<String> codecViolations(final Lookup lookup) throws Exception {
        return codecViolations(lookup, schema(), GENERATED, MessageHeaderDecoder.SCHEMA_VERSION);
    }

    private static List<String> codecViolations(Lookup lookup, Element schema, String prefix, int top) throws Exception {
        final List<String> out = new ArrayList<>();
        for (final Block b : blocks(schema)) {
            Class<?> c = Class.forName(prefix + b.message() + "Decoder");
            if (b.group() != null) {
                c = Class.forName(prefix + b.message() + "Decoder$" + capitalised(b.group()) + "Decoder");
            }
            final int compiled = b.group() == null ? c.getField("BLOCK_LENGTH").getInt(null) : call(c, "sbeBlockLength");
            if (lookup.length(b, top) != compiled) {
                out.add(b.where() + " at v" + top + ": table " + lookup.length(b, top) + ", compiled " + compiled);
            }
            for (int v = b.since(); v <= top; v++) {
                int end = 0;
                for (final Element f : b.fields()) {
                    final String n = f.getAttribute("name");
                    final int fieldSince = Math.max(b.since(), call(c, n + "SinceVersion"));
                    if (fieldSince <= v) {
                        end = Math.max(end, call(c, n + "EncodingOffset") + call(c, n + "EncodingLength"));
                    }
                }
                if (lookup.length(b, v) != end) {
                    out.add(b.where() + " at v" + v + ": table " + lookup.length(b, v) + ", generated " + end);
                }
            }
        }
        return out;
    }

    // ---------------------------------------------------------------------------------------------- tests

    @Test
    public void theTableEqualsTheSchemaXmlForEveryTemplateAndVersion() throws Exception {
        final List<String> v = xmlViolations(TABLE);
        assertEquals(String.join("\n", v), List.of(), v);
    }

    @Test
    public void theTableEqualsTheGeneratedConstants() throws Exception {
        final List<String> v = codecViolations(TABLE);
        assertEquals(String.join("\n", v), List.of(), v);
    }

    @Test
    public void theFrozenV12CodecsStillMatchEveryReleasedBlock() throws Exception {
        var v = codecViolations(TABLE, schema(MoneySchemaAppendOnlyTest.V12),
                "com.openexchange.core.infrastructure.generated.",
                com.openexchange.core.infrastructure.generated.MessageHeaderDecoder.SCHEMA_VERSION);
        assertEquals(String.join("\n", v), List.of(), v);
    }

    @Test
    public void theTemplatesThisVersionGrowsAreNamed() {
        assertEquals(16, MoneySchemaLayout.blockLength(7, 13));
        assertEquals(68, MoneySchemaLayout.entryLength(70, 10, 13));
        assertEquals(25, MoneySchemaLayout.blockLength(76, 13));
        assertEquals(97, MoneySchemaLayout.blockLength(104, 13));
        assertEquals(97, MoneySchemaLayout.entryLength(105, 20, 13));
        assertEquals(110, MoneySchemaLayout.entryLength(118, 20, 13));
        // the roots and entries that differ between versions 10 and 11
        assertEquals(56, MoneySchemaLayout.blockLength(52, 10));
        assertEquals(72, MoneySchemaLayout.blockLength(52, 11));
        assertEquals(74, MoneySchemaLayout.blockLength(100, 10));
        assertEquals(98, MoneySchemaLayout.blockLength(100, 11));
        assertEquals(167, MoneySchemaLayout.blockLength(102, 10));
        assertEquals(192, MoneySchemaLayout.blockLength(102, 11));
        assertEquals(167, MoneySchemaLayout.entryLength(103, 20, 10));
        assertEquals(192, MoneySchemaLayout.entryLength(103, 20, 11));
        assertEquals(167, MoneySchemaLayout.entryLength(115, 20, 10));
        assertEquals(192, MoneySchemaLayout.entryLength(115, 20, 11));
        assertEquals(0, MoneySchemaLayout.blockLength(106, 10));
        assertEquals(8, MoneySchemaLayout.blockLength(106, 11));
        assertEquals(160, MoneySchemaLayout.entryLength(106, 20, 10));
        assertEquals(168, MoneySchemaLayout.entryLength(106, 20, 11));
        // unknown, or newer than the version asked
        assertEquals(-1, MoneySchemaLayout.blockLength(999, 11));
        assertEquals(-1, MoneySchemaLayout.blockLength(115, 7));
        assertEquals(-1, MoneySchemaLayout.entryLength(103, 21, 11));
        assertEquals(-1, MoneySchemaLayout.entryLength(103, -1, 11));
    }

    @Test
    public void theTemplatesVersion12RemovedAreUnknownAtEveryVersion() {
        // Hold 3, Release 4, Settle 5, TerminalRelease 6, HoldAck 10, HoldReject 11, HoldAckBatch 23,
        // InitTradeHighWater 30, SettleBatch 33
        for (final int t : new int[] {3, 4, 5, 6, 10, 11, 23, 30, 33}) {
            for (int v = 0; v <= MessageHeaderDecoder.SCHEMA_VERSION; v++) {
                assertEquals("template " + t + " at v" + v, -1, MoneySchemaLayout.blockLength(t, v));
            }
        }
        assertEquals(-1, MoneySchemaLayout.entryLength(23, 10, 11));
        assertEquals(-1, MoneySchemaLayout.entryLength(33, 10, 11));
    }

    /** Negative control: one table entry off by one fails naming the template, against both sources. */
    @Test
    public void negativeControlAnEntryOffByOneIsNamed() throws Exception {
        final Lookup off = (b, v) -> TABLE.length(b, v) + (b.templateId() == 52 && b.group() == null && v == 12 ? 1 : 0);
        final List<String> xml = xmlViolations(off);
        assertEquals(List.of("AmendOrder (52) root at v12: table 73, schema 72"), xml);
        final List<String> codec = codecViolations(off);
        assertEquals(List.of("AmendOrder (52) root at v12: table 73, generated 72"), codec);
    }
}
