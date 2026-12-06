/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.compiler;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.CharSpecificParsingInfo;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.SubstringView;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.Schema;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Checks that the exported compiled schema is a faithful description of the compiled schema: the exported data must be enough for
 * another parser to behave exactly like this one. The sub-token bitmask generators are the part that is easiest to get wrong, so
 * each exported generator is evaluated by a small evaluator that knows only the exported data, and compared with the real generator.
 */
public class CompiledSchemaExporterTests extends ESTestCase {

    private static CompiledSchema compiledSchema;
    private static Map<String, Object> exported;

    @BeforeClass
    public static void export() throws IOException {
        compiledSchema = SchemaCompiler.compile(Schema.getInstance());
        exported = XContentHelper.convertToMap(XContentType.JSON.xContent(), CompiledSchemaExporter.toJson(compiledSchema), true);
    }

    @AfterClass
    public static void cleanUp() {
        compiledSchema = null;
        exported = null;
    }

    public void testTablesAreExportedAsNumbers() {
        assertIntArray(compiledSchema.charToSubTokenBitmask, exported.get("charToSubTokenBitmask"));
        assertIntArray(compiledSchema.integerSubTokenBitmasks, exported.get("integerSubTokenBitmasks"));
        assertIntArray(compiledSchema.subTokenCountToTokenBitmask, exported.get("subTokenCountToTokenBitmask"));
        List<Object> charTypes = asList(exported.get("charToCharType"));
        assertEquals(compiledSchema.charToCharType.length, charTypes.size());
        for (int i = 0; i < charTypes.size(); i++) {
            assertEquals(compiledSchema.charToCharType[i], ((Number) charTypes.get(i)).byteValue());
        }
        List<Object> specialDelimiters = asList(exported.get("isSpecialSubTokenDelimiter"));
        for (int i = 0; i < specialDelimiters.size(); i++) {
            assertEquals(compiledSchema.isSpecialSubTokenDelimiter[i], specialDelimiters.get(i));
        }
        assertEquals(compiledSchema.maxSubTokensPerToken, exported.get("maxSubTokensPerToken"));
        assertEquals(compiledSchema.genericSubTokenTypesBitmask, exported.get("genericSubTokenTypesBitmask"));
    }

    public void testNumericValueRepresentation() {
        Map<String, Object> values = asMap(exported.get("subTokenNumericValueRepresentation"));
        assertFalse(values.isEmpty());
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            assertEquals(
                compiledSchema.subTokenNumericValueRepresentation.applyAsInt(new SubstringView(entry.getKey())),
                ((Number) entry.getValue()).intValue()
            );
        }
    }

    public void testRegistriesListEveryTypeByBit() {
        for (String name : List.of("subTokenRegistry", "tokenRegistry", "multiTokenRegistry")) {
            Map<String, Object> registry = asMap(exported.get(name));
            List<Object> types = asList(registry.get("types"));
            assertEquals(registry.get("size"), types.size());
            for (int bit = 0; bit < types.size(); bit++) {
                assertEquals(bit, asMap(types.get(bit)).get("bit"));
            }
        }
        Map<String, Object> tokenRegistry = asMap(exported.get("tokenRegistry"));
        boolean hasLocalTime = asList(tokenRegistry.get("types")).stream()
            .map(CompiledSchemaExporterTests::asMap)
            .anyMatch(type -> "LOCAL_TIME".equals(type.get("encodingType")) && type.get("timestampFormat") != null);
        assertTrue("time-of-day tokens must be exported with their format", hasLocalTime);
    }

    public void testSeverityIsExported() {
        Map<String, Object> severity = asMap(exported.get("severity"));
        assertEquals(Set.of("detect", "words", "letters", "rules", "pattern"), severity.keySet());
        List<Object> letters = asList(severity.get("letters"));
        assertEquals(7, letters.size());
        assertEquals(Map.of("letter", "A", "number", 21), asMap(letters.getFirst()));
        assertEquals(Map.of("letter", "W", "number", 13), asMap(letters.getLast()));
        assertEquals("first", severity.get("detect"));
        // the words, sorted, with their SeverityNumber
        List<Object> words = asList(severity.get("words"));
        assertEquals(18, words.size());
        assertEquals(Map.of("word", "alert", "number", 19), asMap(words.getFirst()));
        assertEquals(Map.of("word", "warning", "number", 13), asMap(words.getLast()));
        // the raw rules and their expansion
        List<Object> rules = asList(severity.get("rules"));
        assertEquals(compiledSchema.severity.rules(), rules);
        assertEquals(6, rules.size());
        assertEquals(compiledSchema.severity.pattern(), severity.get("pattern"));
        String pattern = (String) severity.get("pattern");
        assertTrue(pattern, pattern.startsWith("(?:(?:^|[^A-Za-z0-9._=])(INFORMATIONAL|"));
        assertTrue(pattern, pattern.contains("([ADEFIVW])"));
        String previous = "";
        for (Object word : words) {
            String w = (String) asMap(word).get("word");
            assertTrue(w, w.compareTo(previous) > 0);
            previous = w;
        }
    }

    public void testGeneratorsEvaluateLikeTheCompiledOnes() {
        List<Object> infos = asList(exported.get("charSpecificParsingInfos"));
        assertEquals(compiledSchema.charSpecificParsingInfos.length, infos.size());
        int generators = 0;
        for (int c = 0; c < infos.size(); c++) {
            CharSpecificParsingInfo info = compiledSchema.charSpecificParsingInfos[c];
            if (info == null) {
                assertNull(infos.get(c));
                continue;
            }
            Map<String, Object> exportedInfo = asMap(infos.get(c));
            assertEquals((int) info.character, exportedInfo.get("char"));
            if (info.bitmaskGeneratorPerPosition == null) {
                assertNull(exportedInfo.get("bitmaskGeneratorPerPosition"));
                continue;
            }
            List<Object> exportedGenerators = asList(exportedInfo.get("bitmaskGeneratorPerPosition"));
            assertEquals(info.bitmaskGeneratorPerPosition.length, exportedGenerators.size());
            for (int position = 0; position < exportedGenerators.size(); position++) {
                BitmaskGenerator generator = info.bitmaskGeneratorPerPosition[position];
                if (generator == null) {
                    assertNull(exportedGenerators.get(position));
                    continue;
                }
                Map<String, Object> tree = asMap(exportedGenerators.get(position));
                for (String probe : probes(tree)) {
                    assertEquals(
                        "char [" + info.character + "] position [" + position + "] probe [" + probe + "]",
                        generator.applyAsInt(new SubstringView(probe)),
                        evaluate(tree, probe)
                    );
                }
                generators++;
            }
        }
        assertTrue(generators > 0);
    }

    /**
     * Every key and target in the tree, so that each map entry and each equality is exercised, plus strings of all lengths up to
     * 40 so that each length constraint is.
     */
    private static TreeSet<String> probes(Map<String, Object> tree) {
        TreeSet<String> probes = new TreeSet<>();
        collectProbes(tree, probes);
        probes.add("");
        for (int length = 1; length <= 40; length++) {
            probes.add("a".repeat(length));
            probes.add("0".repeat(length));
            probes.add("F".repeat(length));
        }
        probes.add(randomAlphanumericOfLength(between(1, 12)));
        return probes;
    }

    private static void collectProbes(Map<String, Object> node, TreeSet<String> probes) {
        switch ((String) node.get("k")) {
            case "map" -> probes.addAll(asMap(node.get("m")).keySet());
            case "chain" -> {
                if (node.get("map") != null) {
                    probes.addAll(asMap(node.get("map")).keySet());
                }
                asList(node.get("chain")).forEach(child -> collectProbes(asMap(child), probes));
            }
            case "eq", "neq" -> probes.add((String) node.get("target"));
            case "and" -> {
                collectProbes(asMap(node.get("a")), probes);
                collectProbes(asMap(node.get("b")), probes);
            }
            case "len", "any" -> {
            }
            default -> throw new AssertionError("unknown generator kind " + node.get("k"));
        }
    }

    /** Evaluates an exported generator using only the exported data, as a port would. */
    private static int evaluate(Map<String, Object> node, String input) {
        return switch ((String) node.get("k")) {
            case "map" -> lookup(asMap(node.get("m")), input);
            case "chain" -> {
                int result = node.get("map") == null ? 0 : lookup(asMap(node.get("map")), input);
                for (Object child : asList(node.get("chain"))) {
                    result |= evaluate(asMap(child), input);
                }
                yield result | (int) node.get("any");
            }
            case "eq" -> input.equals(node.get("target")) ? (int) node.get("bm") : 0;
            case "neq" -> input.equals(node.get("target")) ? 0 : (int) node.get("bm");
            case "len" -> input.length() == (int) node.get("n") ? (int) node.get("bm") : 0;
            case "and" -> evaluate(asMap(node.get("a")), input) & evaluate(asMap(node.get("b")), input);
            case "any" -> (int) node.get("bm");
            default -> throw new AssertionError("unknown generator kind " + node.get("k"));
        };
    }

    private static int lookup(Map<String, Object> map, String input) {
        Object value = map.get(input);
        return value == null ? 0 : ((Number) value).intValue();
    }

    private static void assertIntArray(int[] expected, Object actual) {
        List<Object> values = asList(actual);
        assertEquals(expected.length, values.size());
        for (int i = 0; i < expected.length; i++) {
            assertEquals(expected[i], ((Number) values.get(i)).intValue());
        }
    }

    // the exported JSON is parsed into plain maps and lists, whose element types are only known by the export format
    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return (Map<String, Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<Object> asList(Object value) {
        return (List<Object>) value;
    }

    public void testExportIsStable() throws IOException {
        assertEquals(
            CompiledSchemaExporter.toJson(compiledSchema),
            CompiledSchemaExporter.toJson(SchemaCompiler.compile(Schema.getInstance()))
        );
    }
}
