/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.AbstractColumnarMapperCompatibilityTestCase;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.logsdb.LogsDBPlugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M1;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M2;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M3;
import static org.hamcrest.Matchers.containsString;

public class PatternTextFieldMapperColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final String FIELD = "f";

    @Override
    protected Collection<Plugin> getPlugins() {
        return List.of(new LogsDBPlugin(Settings.EMPTY));
    }

    private static Settings columnarSettings() {
        return Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
    }

    public void testSingleValueWithArgs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch("single value with args", 1L, doc("d1", 1L, "{\"f\":\"Error 123 at line 456\"}"))
        );
    }

    public void testSingleValueNoArgs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch("single value no args", 1L, doc("d1", 1L, "{\"f\":\"No numbers here\"}"))
        );
    }

    public void testSingleValueAllArgs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch("all args", 1L, doc("d1", 1L, "{\"f\":\"123 456 789\"}"))
        );
    }

    public void testMultiDocBatch() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch(
                "multi-doc batch",
                1L,
                doc("d1", 1L, "{\"f\":\"Error 123 occurred\"}"),
                doc("d2", 2L, "{\"f\":\"Warning 456 at line 789\"}"),
                doc("d3", 3L, "{\"f\":\"No numbers here\"}")
            )
        );
    }

    public void testDocsWithSharedTemplate() throws IOException {
        // Multiple docs sharing the same template — common for log data sorted by template_id.
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch(
                "shared template",
                1L,
                doc("d1", 1L, "{\"f\":\"Connection refused: 127.0.0.1:8080\"}"),
                doc("d2", 2L, "{\"f\":\"Connection refused: 10.0.0.1:443\"}"),
                doc("d3", 3L, "{\"f\":\"Connection refused: 192.168.1.1:22\"}")
            )
        );
    }

    public void testFieldAbsentInSomeDocs() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch(
                "sparse docs",
                1L,
                doc("d1", 1L, "{\"f\":\"Error 123\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"Warning 456\"}"),
                doc("d4", 4L, "{}"),
                doc("d5", 5L, "{\"f\":\"Info 789\"}")
            )
        );
    }

    public void testExplicitNull() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch("explicit null", 1L, doc("d1", 1L, "{\"f\":null}"), doc("d2", 2L, "{\"f\":\"Value 42\"}"), doc("d3", 3L, "{\"f\":null}"))
        );
    }

    public void testLeadingTrailingDelimiters() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch(
                "leading trailing delimiters",
                1L,
                doc("d1", 1L, "{\"f\":\"  leading 123\"}"),
                doc("d2", 2L, "{\"f\":\"trailing 456  \"}"),
                doc("d3", 3L, "{\"f\":\"[bracket 789]\"}")
            )
        );
    }

    public void testConsecutiveDelimiters() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch("consecutive delimiters", 1L, doc("d1", 1L, "{\"f\":\"a  b  c 42\"}"), doc("d2", 2L, "{\"f\":\"x\\ty\\n99\"}"))
        );
    }

    public void testNonAsciiValues() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch(
                "non-ascii",
                1L,
                doc("d1", 1L, "{\"f\":\"Ошибка 123 в строке 456\"}"),  // Cyrillic with digits
                doc("d2", 2L, "{\"f\":\"错误 789\"}"),                    // CJK with digits
                doc("d3", 3L, "{\"f\":\"café au lait\"}")               // Latin extended, no digits
            )
        );
    }

    public void testIndexOptionsPositions() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").field("index_options", "positions").endObject()),
            columnarSettings(),
            batch(
                "positions",
                1L,
                doc("d1", 1L, "{\"f\":\"Error 123 at line 456\"}"),
                doc("d2", 2L, "{\"f\":\"Warning: no numbers here\"}")
            )
        );
    }

    public void testDisableTemplating() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").field("disable_templating", true).endObject()),
            columnarSettings(),
            batch(
                "disable templating",
                1L,
                doc("d1", 1L, "{\"f\":\"Error 123 occurred\"}"),
                doc("d2", 2L, "{\"f\":\"No numbers here\"}"),
                doc("d3", 3L, "{\"f\":null}"),
                doc("d4", 4L, "{}")
            )
        );
    }

    public void testStandardAnalyzer() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").field("analyzer", "standard").endObject()),
            columnarSettings(),
            batch(
                "standard analyzer",
                1L,
                doc("d1", 1L, "{\"f\":\"Error 123 occurred\"}"),
                doc("d2", 2L, "{\"f\":\"Warning at line 456\"}")
            )
        );
    }

    /**
     * Verifies the LENGTH_EXCEEDED path for values over 8 192 UTF-16 chars. These docs must emit
     * {@code template_id} and raw text ({@code .stored}), but no template/args columns.
     * A batch that mixes normal and over-limit docs exercises the sparse column layout.
     */
    public void testMixedNormalAndLengthExceeded() throws IOException {
        // Build a value that exceeds the 8192-char limit.
        String longValue = "token ".repeat(1500); // ~9000 chars, no args, prefix "token " is non-arg
        // Also build a longer value with digits to test the args path for exceeded values.
        String longValueWithDigit = "x 42 " + "token ".repeat(1500);

        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch(
                "mixed normal and length exceeded",
                1L,
                doc("d1", 1L, "{\"f\":\"Error 123 at line 456\"}"),            // TEMPLATED
                doc("d2", 2L, "{\"f\":\"" + longValue.trim() + "\"}"),          // LENGTH_EXCEEDED
                doc("d3", 3L, "{\"f\":\"Warning 789\"}"),                       // TEMPLATED
                doc("d4", 4L, "{\"f\":\"" + longValueWithDigit.trim() + "\"}"), // LENGTH_EXCEEDED
                doc("d5", 5L, "{\"f\":\"Info 0 at startup\"}")                  // TEMPLATED
            )
        );
    }

    public void testAllLengthExceeded() throws IOException {
        String longValue = "word ".repeat(2000); // ~10000 chars
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch(
                "all length exceeded",
                1L,
                doc("d1", 1L, "{\"f\":\"" + longValue.trim() + "\"}"),
                doc("d2", 2L, "{\"f\":\"" + longValue.trim() + "  extra\"}")
            )
        );
    }

    public void testManyArgs() throws IOException {
        // A log line with many numeric tokens exercises the arg-offset buffer growth.
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch("many args", 1L, doc("d1", 1L, "{\"f\":\"a 1 b 2 c 3 d 4 e 5 f 6 g 7 h 8 i 9 j 10\"}"))
        );
    }

    public void testFullMix() throws IOException {
        // A batch that exercises many code paths at once.
        String longValue = "word ".repeat(2000);
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject()),
            columnarSettings(),
            batch(
                "full mix",
                2L, // non-trivial primary term
                doc("d1", 1L, "{\"f\":\"Error 123 at line 456\"}"),
                doc("d2", 2L, "{\"f\":\"No numbers here\"}"),
                doc("d3", 3L, "{}"),
                doc("d4", 4L, "{\"f\":null}"),
                doc("d5", 5L, "{\"f\":\"  leading 789  \"}"),
                doc("d6", 6L, "{\"f\":\"" + longValue.trim() + "\"}"),
                doc("d7", 7L, "{\"f\":\"Ошибка 42\"}")
            )
        );
    }

    /**
     * A {@code pattern_text} field carrying a keyword multi-field. Parity here covers the removal of this mapper's multi-field
     * gate: the sub-mapper is driven from the parent's own source column, alongside pattern_text's own template/args columns.
     */
    public void testKeywordSubField() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "pattern_text");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "pattern_text parent, keyword sub-field",
                1L,
                doc("d1", 1L, "{\"f\":\"Error 123 at line 456\"}"),
                doc("d2", 2L, "{\"f\":\"No numbers here\"}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    private static XContentBuilder patternTextMapping() throws IOException {
        return mapping(b -> b.startObject(FIELD).field("type", "pattern_text").endObject());
    }

    private static String json(Object value) throws IOException {
        return Strings.toString(JsonXContent.contentBuilder().startObject().field(FIELD, value).endObject());
    }

    private static Doc objectDoc(int i, Object value) throws IOException {
        return doc("d" + i, i, json(value));
    }

    private static Map<String, Object> m1() {
        return PreParsedTestUtils.object(M1, PreParsedTestUtils.randomTemplateId(), "BgFJFQhB");
    }

    public void testPreParsedObjects() throws IOException {
        Doc[] docs = new Doc[randomIntBetween(1, 8)];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = objectDoc(i + 1, PreParsedTestUtils.randomObject(PatternTextIntegrationTests.randomMessage(), false));
        }
        assertColumnarMatchesXContent(patternTextMapping(), columnarSettings(), batch("pre-parsed objects", 1L, docs));
    }

    public void testPreParsedMessageOnlyObjects() throws IOException {
        Doc[] docs = new Doc[randomIntBetween(1, 5)];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = objectDoc(i + 1, PreParsedTestUtils.messageOnly(PatternTextIntegrationTests.randomMessage()));
        }
        assertColumnarMatchesXContent(patternTextMapping(), columnarSettings(), batch("message-only objects", 1L, docs));
    }

    public void testPreParsedSparseObjects() throws IOException {
        assertColumnarMatchesXContent(
            patternTextMapping(),
            columnarSettings(),
            batch(
                "sparse objects",
                1L,
                objectDoc(1, m1()),
                doc("d2", 2L, "{}"),
                objectDoc(3, PreParsedTestUtils.messageOnly("Warning 456")),
                doc("d4", 4L, "{}"),
                objectDoc(5, PreParsedTestUtils.object(M2, PreParsedTestUtils.randomTemplateId(), "DAJJEAg0"))
            )
        );
    }

    public void testPreParsedObjectsWithExplicitNull() throws IOException {
        assertColumnarMatchesXContent(
            patternTextMapping(),
            columnarSettings(),
            batch("explicit null", 1L, doc("d1", 1L, "{\"f\":null}"), objectDoc(2, m1()), doc("d3", 3L, "{\"f\":null}"))
        );
    }

    public void testPreParsedDisableTemplating() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "pattern_text").field("disable_templating", true).endObject()),
            columnarSettings(),
            batch("disable templating", 1L, objectDoc(1, m1()), objectDoc(2, PreParsedTestUtils.messageOnly("No numbers here")))
        );
    }

    public void testPreParsedLengthExceeded() throws IOException {
        String longMessage = "x1 " + "word ".repeat(2000);
        assertColumnarMatchesXContent(
            patternTextMapping(),
            columnarSettings(),
            batch(
                "length exceeded",
                1L,
                objectDoc(
                    1,
                    PreParsedTestUtils.object(
                        longMessage,
                        PreParsedTestUtils.randomTemplateId(),
                        PreParsedTestUtils.encodeSpans(new int[][] { { 0, 2, 'A' } })
                    )
                ),
                objectDoc(2, m1())
            )
        );
    }

    public void testPreParsedSpansWithSpaces() throws IOException {
        assertColumnarMatchesXContent(
            patternTextMapping(),
            columnarSettings(),
            batch("spans with spaces", 1L, objectDoc(1, PreParsedTestUtils.object(M3, PreParsedTestUtils.randomTemplateId(), "AxdU")))
        );
    }

    public void testPreParsedNonAscii() throws IOException {
        assertColumnarMatchesXContent(
            patternTextMapping(),
            columnarSettings(),
            batch("non-ascii", 1L, objectDoc(1, PreParsedTestUtils.object(M2, PreParsedTestUtils.randomTemplateId(), "DAJJEAg0")))
        );
    }

    public void testPreParsedSharedTemplate() throws IOException {
        String id = PreParsedTestUtils.randomTemplateId();
        Doc[] docs = new Doc[5];
        for (int i = 0; i < docs.length; i++) {
            String message = "Connection refused: 10.0.0." + i + ":" + (8000 + i);
            docs[i] = objectDoc(
                i + 1,
                PreParsedTestUtils.object(message, id, PreParsedTestUtils.encodeSpans(new int[][] { { 20, message.length() - 20, 'A' } }))
            );
        }
        assertColumnarMatchesXContent(patternTextMapping(), columnarSettings(), batch("shared template", 1L, docs));
    }

    public void testMixedStringAndObjectBatchFallsBack() throws IOException {
        assertRefusedAndRowPathIndexes(patternTextMapping(), "{\"f\":\"Error 123\"}", json(m1()));
    }

    public void testInvalidSpansBatchFallsBack() throws IOException {
        String invalid = json(PreParsedTestUtils.object(M1, PreParsedTestUtils.randomTemplateId(), "HghB"));
        MapperService mapperService = createMapperService(columnarSettings(), patternTextMapping());
        assertBatchPathRefuses(mapperService, SourceEncoder.SIMD, json(m1()), invalid);
        assertRowPathRejects(mapperService, invalid, "beyond the message length");
    }

    public void testIdWithoutSpansFallsBack() throws IOException {
        String invalid = json(Map.of("message", M1, "id", PreParsedTestUtils.randomTemplateId()));
        MapperService mapperService = createMapperService(columnarSettings(), patternTextMapping());
        assertBatchPathRefuses(mapperService, SourceEncoder.SIMD, json(m1()), invalid);
        assertRowPathRejects(mapperService, invalid, "takes [id] and [spans] together");
    }

    public void testNonStringIdFallsBack() throws IOException {
        String invalid = json(Map.of("message", M1, "id", 42, "spans", "BgFJFQhB"));
        MapperService mapperService = createMapperService(columnarSettings(), patternTextMapping());
        assertBatchPathRefuses(mapperService, SourceEncoder.SIMD, json(m1()), invalid);
        assertRowPathRejects(mapperService, invalid, "[id] must be a string");
    }

    public void testUnknownKeyFallsBack() throws IOException {
        String invalid = json(Map.of("message", M1, "foo", "bar"));
        MapperService mapperService = createMapperService(columnarSettings(), patternTextMapping());
        assertBatchPathRefuses(mapperService, SourceEncoder.SIMD, invalid);
        assertRowPathRejects(mapperService, invalid, "unknown key [foo]");
    }

    /**
     * A {@code template_id} key binds to the {@code .template_id} keyword sub-mapper on the batch path. That sub-mapper's
     * doc values are SORTED_SET, which {@code KeywordFieldMapper#supportsColumnarDocValues} asserts never happens outside TSDB, so
     * with assertions enabled the batch path cannot be exercised here; only the row-path rejection is checked.
     */
    public void testTemplateIdKeyFallsBack() throws IOException {
        String invalid = json(Map.of("message", M1, "template_id", PreParsedTestUtils.randomTemplateId()));
        MapperService mapperService = createMapperService(columnarSettings(), patternTextMapping());
        assertRowPathRejects(mapperService, invalid, "unknown key [template_id]");
    }

    public void testDottedSpellingFallsBack() throws IOException {
        String dotted = "{\"f.message\":\"" + M1 + "\",\"f.id\":\"mOVsnxlxdac\",\"f.spans\":\"BgFJFQhB\"}";
        assertBatchPathRefuses(createMapperService(columnarSettings(), patternTextMapping()), SourceEncoder.SIMD, dotted);
    }

    public void testObjectWithMultiFieldFallsBack() throws IOException {
        XContentBuilder mapping = mapping(b -> {
            b.startObject(FIELD).field("type", "pattern_text");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
        });
        assertRefusedAndRowPathIndexes(mapping, json(m1()));
    }

    public void testEmptyObjectFallsBack() throws IOException {
        MapperService mapperService = createMapperService(columnarSettings(), patternTextMapping());
        assertBatchPathRefuses(mapperService, SourceEncoder.SIMD, json(m1()), "{\"f\":{}}");
        assertRowPathRejects(mapperService, "{\"f\":{}}", "requires [message]");
    }

    public void testResolvesColumnGroup() throws IOException {
        assertEquals(FieldMapper.ColumnGroup.SINGLE_OBJECT, fieldMapper(createMapperService(patternTextMapping())).resolvesColumnGroup());
        XContentBuilder withMultiField = mapping(b -> {
            b.startObject(FIELD).field("type", "pattern_text");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
        });
        assertEquals(FieldMapper.ColumnGroup.NONE, fieldMapper(createMapperService(withMultiField)).resolvesColumnGroup());
    }

    private static FieldMapper fieldMapper(MapperService mapperService) {
        return (FieldMapper) mapperService.mappingLookup().getMapper(FIELD);
    }

    /** The batch path refuses the documents, and the row path indexes each of them. */
    private void assertRefusedAndRowPathIndexes(XContentBuilder mapping, String... sources) throws IOException {
        MapperService mapperService = createMapperService(columnarSettings(), mapping);
        assertBatchPathRefuses(mapperService, SourceEncoder.SIMD, sources);
        for (String source : sources) {
            assertNotNull(mapperService.documentMapper().parse(source(source)).rootDoc().getField(FIELD));
        }
    }

    private void assertRowPathRejects(MapperService mapperService, String source, String reason) {
        Exception e = expectThrows(DocumentParsingException.class, () -> mapperService.documentMapper().parse(source(source)));
        assertThat(e.getCause().getMessage(), containsString(reason));
    }
}
