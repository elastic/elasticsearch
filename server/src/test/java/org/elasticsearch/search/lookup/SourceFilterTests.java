/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.lookup;

import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

public class SourceFilterTests extends ESTestCase {

    public void testEmptyFiltering() {
        Source s = Source.fromMap(Map.of("field", "value"), XContentType.JSON);
        Source filtered = s.filter(new SourceFilter(new String[] {}, new String[] {}));
        assertSame(s, filtered);
    }

    public void testSimpleInclude() {
        Source s = Source.fromBytes(new BytesArray("""
            { "field1" : "value1", "field2" : "value2" }"""));
        Source filtered = s.filter(new SourceFilter(new String[] { "field2" }, new String[] {}));
        assertTrue(filtered.source().containsKey("field2"));
        assertEquals("value2", filtered.source().get("field2"));
        assertFalse(filtered.source().containsKey("field1"));
    }

    public void testFilterBytesOfMarkerlessYamlSource() {
        // YAML stored without its leading "---" is still detected, via Source's own fallback: no change needed here.
        BytesReference bytes = new BytesArray("a: 1\nb: 2\n");
        Source s = Source.fromBytes(bytes);
        SourceFilter filter = new SourceFilter(new String[] { "a" }, new String[] {});
        Source filtered = filter.filterBytes(s);
        assertEquals(Map.of("a", 1), filtered.source());
    }

    public void testIncludeNestedFieldUnderBackslashNamedParent() {
        SourceFilter filter = new SourceFilter(new String[] { "\\.nested_value" }, new String[] {});
        Map<String, Object> expected = Map.of("\\", Map.of("nested_value", "value"));

        Source fromMap = Source.fromMap(Map.of("\\", Map.of("nested_value", "value", "other", "ignored")), XContentType.JSON);
        assertEquals(expected, fromMap.filter(filter).source());

        Source fromBytes = Source.fromBytes(new BytesArray("{\"\\\\\": { \"nested_value\": \"value\", \"other\": \"ignored\" }}"));
        assertEquals(expected, fromBytes.filter(filter).source());
    }

    public void testExcludeNestedFieldUnderBackslashNamedParent() {
        SourceFilter filter = new SourceFilter(new String[] {}, new String[] { "\\.excluded" });
        Map<String, Object> expected = Map.of("\\", Map.of("included", "value"), "other", "value");

        Source fromMap = Source.fromMap(
            Map.of("\\", Map.of("included", "value", "excluded", "value"), "other", "value"),
            XContentType.JSON
        );
        assertEquals(expected, fromMap.filter(filter).source());

        Source fromBytes = Source.fromBytes(
            new BytesArray("{\"\\\\\": { \"included\": \"value\", \"excluded\": \"value\" }, \"other\": \"value\"}")
        );
        assertEquals(expected, fromBytes.filter(filter).source());
    }

    public void testEscapedDotsStillMatchFlatField() {
        SourceFilter filter = new SourceFilter(new String[] { "w\\.0.0\\.t" }, new String[] {});
        assertFilteringPathsAgree(filter, Map.of("w.0.0.t", "flat", "other", "ignored"), Map.of("w.0.0.t", "flat"));
        assertTrue(filter.isExplicitlyIncluded("w.0.0.t"));
        assertFalse(filter.isPathFiltered("w.0.0.t", false));
        assertTrue(filter.isPathFiltered("other", false));
    }

    public void testExcludeEscapedDots() {
        SourceFilter filter = new SourceFilter(null, new String[] { "w\\.0.0\\.t" });
        assertFilteringPathsAgree(filter, Map.of("w.0.0.t", "excluded", "other", "kept"), Map.of("other", "kept"));
        assertTrue(filter.isPathFiltered("w.0.0.t", false));
        assertFalse(filter.isPathFiltered("other", false));
    }

    public void testEscapedDotsWithWildcardExclude() {
        SourceFilter filter = new SourceFilter(new String[] { "w\\.0.*" }, new String[] { "w\\.0.secret*" });
        assertFilteringPathsAgree(
            filter,
            Map.of("w.0.public", "kept", "w.0.secret", "excluded", "other", "ignored"),
            Map.of("w.0.public", "kept")
        );
    }

    public void testEscapedDotsWithBackslashParentInclude() {
        SourceFilter filter = new SourceFilter(new String[] { "\\.nested_value", "w\\.0.0\\.t" }, null);
        assertFilteringPathsAgree(
            filter,
            Map.of("\\", Map.of("nested_value", "kept", "other", "ignored"), "w.0.0.t", "flat", "other", "ignored"),
            Map.of("\\", Map.of("nested_value", "kept"), "w.0.0.t", "flat")
        );
        assertTrue(filter.isExplicitlyIncluded("\\.nested_value"));
        assertTrue(filter.isExplicitlyIncluded("w.0.0.t"));
    }

    public void testEscapedDotsWithBackslashParentExclude() {
        SourceFilter filter = new SourceFilter(null, new String[] { "\\.excluded", "w\\.0.0\\.t" });
        assertFilteringPathsAgree(
            filter,
            Map.of("\\", Map.of("excluded", "value", "included", "kept"), "w.0.0.t", "excluded", "other", "kept"),
            Map.of("\\", Map.of("included", "kept"), "other", "kept")
        );
    }

    public void testEscapedDotsMatchNestedFields() {
        SourceFilter filter = new SourceFilter(new String[] { "w\\.0.*" }, new String[] { "w\\.0.secret" });
        assertFilteringPathsAgree(
            filter,
            Map.of("w", Map.of("0", Map.of("public", "kept", "secret", "excluded")), "other", "ignored"),
            Map.of("w", Map.of("0", Map.of("public", "kept")))
        );
    }

    public void testEscapedDotsBelowBackslashParent() {
        SourceFilter filter = new SourceFilter(new String[] { "\\.w\\.0.*" }, new String[] { "\\.w\\.0.secret" });
        assertFilteringPathsAgree(
            filter,
            Map.of("\\", Map.of("w.0.public", "kept", "w.0.secret", "excluded")),
            Map.of("\\", Map.of("w.0.public", "kept"))
        );
    }

    public void testLiteralBackslashRunBeforePathSeparator() {
        Map<String, Object> document = Map.of("foo\\\\", Map.of("field", "kept", "other", "ignored"));
        Map<String, Object> expected = Map.of("foo\\\\", Map.of("field", "kept"));
        SourceFilter filter = new SourceFilter(new String[] { "foo\\\\.field" }, null);
        assertFilteringPathsAgree(filter, document, expected);
        assertFilteringPathsAgree(new SourceFilter(filter.getIncludes(), filter.getExcludes()), document, expected);
        assertFilteringPathsAgree(new SourceFilter(null, new String[] { "foo\\\\.other" }), document, expected);
    }

    public void testIncludeUnderParentEndingInSingleBackslash() {
        assertFilteringPathsAgree(
            new SourceFilter(new String[] { "foo\\.bar" }, null),
            Map.of("foo\\", Map.of("bar", 1, "other", 2)),
            Map.of("foo\\", Map.of("bar", 1))
        );
    }

    public void testExcludeUnderParentEndingInSingleBackslash() {
        assertFilteringPathsAgree(
            new SourceFilter(null, new String[] { "foo\\.secret" }),
            Map.of("foo\\", Map.of("secret", 1, "public", 2)),
            Map.of("foo\\", Map.of("public", 2))
        );
    }

    public void testAmbiguousEscapedDotIncludesMatchBothReadings() {
        SourceFilter filter = new SourceFilter(new String[] { "foo\\.bar" }, null);
        Map<String, Object> document = Map.of("foo\\", Map.of("bar", 1, "other", 0), "foo.bar", 2, "foo", Map.of("bar", 3, "other", 0));
        Map<String, Object> expected = Map.of("foo\\", Map.of("bar", 1), "foo.bar", 2, "foo", Map.of("bar", 3));
        assertFilteringPathsAgree(filter, document, expected);
        assertFilteringPathsAgree(new SourceFilter(filter.getIncludes(), filter.getExcludes()), document, expected);
        assertTrue(filter.isExplicitlyIncluded("foo\\.bar"));
        assertTrue(filter.isExplicitlyIncluded("foo.bar"));
        assertFalse(filter.isPathFiltered("foo\\.bar", false));
        assertFalse(filter.isPathFiltered("foo.bar", false));
    }

    public void testAmbiguousEscapedDotExcludesMatchBothReadings() {
        SourceFilter filter = new SourceFilter(null, new String[] { "foo\\.secret" });
        Map<String, Object> document = Map.of(
            "foo\\",
            Map.of("secret", 1, "public", 2),
            "foo.secret",
            3,
            "foo",
            Map.of("secret", 4, "public", 5)
        );
        Map<String, Object> expected = Map.of("foo\\", Map.of("public", 2), "foo", Map.of("public", 5));
        assertFilteringPathsAgree(filter, document, expected);
        assertFilteringPathsAgree(new SourceFilter(filter.getIncludes(), filter.getExcludes()), document, expected);
        assertTrue(filter.isPathFiltered("foo\\.secret", false));
        assertTrue(filter.isPathFiltered("foo.secret", false));
        assertFalse(filter.isPathFiltered("foo\\.public", false));
    }

    public void testTrailingBackslashParentWithWildcardExclude() {
        assertFilteringPathsAgree(
            new SourceFilter(null, new String[] { "foo\\.secret", "ignored*" }),
            Map.of("foo\\", Map.of("secret", 1, "public", 2), "foo.secret", 3, "ignored_field", 4),
            Map.of("foo\\", Map.of("public", 2))
        );
    }

    public void testTrailingBackslashParentWithArray() {
        assertFilteringPathsAgree(
            new SourceFilter(new String[] { "foo\\.bar" }, null),
            Map.of("foo\\", List.of(Map.of("bar", 1, "other", 0), Map.of("bar", 2)), "foo.bar", List.of(3, 4)),
            Map.of("foo\\", List.of(Map.of("bar", 1), Map.of("bar", 2)), "foo.bar", List.of(3, 4))
        );
    }

    private void assertFilteringPathsAgree(SourceFilter filter, Map<String, Object> document, Map<String, Object> expected) {
        for (XContentType type : List.of(XContentType.JSON, XContentType.SMILE, XContentType.YAML, XContentType.CBOR)) {
            Source fromMap = Source.fromMap(document, type);
            BytesReference bytes = fromMap.internalSourceRef();
            assertEquals(expected, filter.filterMap(fromMap).source());
            assertEquals(expected, filter.filterBytes(Source.fromBytes(bytes, type)).source());
            assertEquals(expected, fromMap.filter(filter).source());
            assertEquals(expected, Source.fromBytes(bytes, type).filter(filter).source());

            Source parsedSource = Source.fromBytes(bytes, type);
            parsedSource.source();
            assertEquals(expected, parsedSource.filter(filter).source());
        }
    }

    public void testIncludeBackslashBeforeWildcard() {
        SourceFilter filter = new SourceFilter(new String[] { "foo\\*bar" }, new String[] {});
        Source source = Source.fromBytes(
            new BytesArray("{\"foo\\\\middlebar\": \"match\", \"foomiddlebar\": \"ignored\", \"other\": \"ignored\"}")
        );

        assertEquals(Map.of("foo\\middlebar", "match"), filter.filterBytes(source).source());
    }

    public void testIncludePlainBackslash() {
        SourceFilter filter = new SourceFilter(new String[] { "foo\\bar" }, new String[] {});
        Source source = Source.fromBytes(new BytesArray("{\"foo\\\\bar\": \"match\", \"foobar\": \"ignored\"}"));

        assertEquals(Map.of("foo\\bar", "match"), filter.filterBytes(source).source());
    }

    public void testSimpleExclude() {
        Source s = Source.fromBytes(new BytesArray("""
            { "field1" : "value1", "field2" : "value2" }"""));
        Source filtered = s.filter(new SourceFilter(new String[] {}, new String[] { "field1" }));
        assertTrue(filtered.source().containsKey("field2"));
        assertEquals("value2", filtered.source().get("field2"));
        assertFalse(filtered.source().containsKey("field1"));
    }

    public void testCombinedIncludesAndExcludes() {
        Source s = Source.fromBytes(new BytesArray("""
            {
              "requests": {
                "count": 10,
                "foo": "bar"
              },
              "meta": {
                "name": "Some metric",
                "description": "Some metric description",
                "other": {
                  "foo": "one",
                  "baz": "two"
                }
              }
            }
            """));
        SourceFilter sourceFilter = new SourceFilter(
            new String[] { "*.count", "meta.*" },
            new String[] { "meta.description", "meta.other.*" }
        );

        s = s.filter(sourceFilter);
        Map<String, Object> expected = Map.of("requests", Map.of("count", 10), "meta", Map.of("name", "Some metric", "other", Map.of()));
        assertEquals(expected, s.source());
    }

    public void testExcludeWithWildcards() {
        Source s = Source.fromBytes(new BytesArray("""
            { "field1" : "value1", "array_field" : [ "value2" ] }"""));
        Source filtered = s.filter(new SourceFilter(new String[] {}, new String[] { "array*" }));
        assertTrue(filtered.source().containsKey("field1"));
        assertEquals("value1", filtered.source().get("field1"));
        assertFalse(filtered.source().containsKey("array_field"));
    }

    public void testExcludeWithWildcardsUsesMap() {

        Source s = new Source() {
            @Override
            public XContentType sourceContentType() {
                return XContentType.JSON;
            }

            @Override
            public Map<String, Object> source() {
                return Map.of("field", "value", "array_field", List.of("value1", "value2"));
            }

            @Override
            public BytesReference internalSourceRef() {
                throw new AssertionError("SourceFilter with '*' in excludes list should filter on map");
            }

            @Override
            public Source filter(SourceFilter sourceFilter) {
                // We call filterBytes explicitly here but the filter should re-route to
                // using filterMap because it contains an exclude filter with a wildcard
                return sourceFilter.filterBytes(this);
            }
        };

        Source filtered = s.filter(new SourceFilter(new String[] {}, new String[] { "array*" }));
        assertTrue(filtered.source().containsKey("field"));
        assertEquals("value", filtered.source().get("field"));
        assertFalse(filtered.source().containsKey("array_field"));

    }

    // Verification for issue #109668
    public void testIncludeParentAndExcludeChildEmptyArray() {
        Source fromMap = Source.fromMap(Map.of("myArray", List.of()), XContentType.JSON);
        Source filteredMap = fromMap.filter(new SourceFilter(new String[] { "myArray" }, new String[] { "myArray.myField" }));
        assertEquals(filteredMap.source(), Map.of("myArray", List.of()));
        Source fromBytes = Source.fromBytes(new BytesArray("{\"myArray\": []}"), XContentType.JSON);
        Source filteredBytes = fromBytes.filter(new SourceFilter(new String[] { "myArray" }, new String[] { "myArray.myField" }));
        assertEquals(filteredBytes.source(), Map.of("myArray", List.of()));
    }

    public void testIncludeParentAndExcludeChildEmptyObject() {
        Source fromMap = Source.fromMap(Map.of("myObject", Map.of()), XContentType.JSON);
        Source filteredMap = fromMap.filter(new SourceFilter(new String[] { "myObject" }, new String[] { "myObject.myField" }));
        assertEquals(filteredMap.source(), Map.of("myObject", Map.of()));
        Source fromBytes = Source.fromBytes(new BytesArray("{\"myObject\": {}}"), XContentType.JSON);
        Source filteredBytes = fromBytes.filter(new SourceFilter(new String[] { "myObject" }, new String[] { "myObject.myField" }));
        assertEquals(filteredBytes.source(), Map.of("myObject", Map.of()));
    }

    public void testIncludeParentAndExcludeChildSubFieldsArrays() {
        Source fromMap = Source.fromMap(
            Map.of("myArray", List.of(Map.<String, Object>of("myField", "myValue", "other", "otherValue"))),
            XContentType.JSON
        );
        Source filteredMap = fromMap.filter(new SourceFilter(new String[] { "myArray" }, new String[] { "myArray.myField" }));
        assertEquals(filteredMap.source(), Map.of("myArray", List.of(Map.of("other", "otherValue"))));
        Source fromBytes = Source.fromBytes(new BytesArray("""
            { "myArray": [ { "myField": "myValue", "other": "otherValue" } ] }"""), XContentType.JSON);
        Source filteredBytes = fromBytes.filter(new SourceFilter(new String[] { "myArray" }, new String[] { "myArray.myField" }));
        assertEquals(filteredBytes.source(), Map.of("myArray", List.of(Map.of("other", "otherValue"))));
    }

    public void testIncludeParentAndExcludeChildSubFieldsObjects() {
        Source fromMap = Source.fromMap(
            Map.of("myObject", Map.<String, Object>of("myField", "myValue", "other", "otherValue")),
            XContentType.JSON
        );
        Source filteredMap = fromMap.filter(new SourceFilter(new String[] { "myObject" }, new String[] { "myObject.myField" }));
        assertEquals(filteredMap.source(), Map.of("myObject", Map.of("other", "otherValue")));
        Source fromBytes = Source.fromBytes(new BytesArray("""
            { "myObject": { "myField": "myValue", "other": "otherValue" } }"""), XContentType.JSON);
        Source filteredBytes = fromBytes.filter(new SourceFilter(new String[] { "myObject" }, new String[] { "myObject.myField" }));
        assertEquals(filteredBytes.source(), Map.of("myObject", Map.of("other", "otherValue")));
    }

    public void testIsExplicitlyIncluded() {
        var filter = new SourceFilter(null, null);
        assertFalse(filter.isExplicitlyIncluded("foo"));

        filter = new SourceFilter(new String[] {}, null);
        assertFalse(filter.isExplicitlyIncluded("foo"));

        filter = new SourceFilter(new String[] { "foo", "bar.*" }, null);
        assertTrue(filter.isExplicitlyIncluded("foo"));
        assertTrue(filter.isExplicitlyIncluded("bar.field"));
        assertFalse(filter.isExplicitlyIncluded("baz"));
        assertFalse(filter.isExplicitlyIncluded("bar"));
    }

    public void testIsPathFilteredWithExcludes() {
        var filter = new SourceFilter(null, new String[] { "foo", "bar.field" });
        assertTrue(filter.isPathFiltered("foo", true));
        assertTrue(filter.isPathFiltered("foo", false));

        assertTrue(filter.isPathFiltered("bar.field", false));
        assertFalse(filter.isPathFiltered("baz", false));
        assertFalse(filter.isPathFiltered("bar", false));
        assertFalse(filter.isPathFiltered("bar", true));
    }

    public void testIsPathFilteredWithIncludes() {
        var filter = new SourceFilter(new String[] { "foo", "bar.field" }, null);
        assertFalse(filter.isPathFiltered("foo", true));
        assertFalse(filter.isPathFiltered("foo", false));

        assertFalse(filter.isPathFiltered("bar.field", false));
        assertTrue(filter.isPathFiltered("baz", false));
        assertTrue(filter.isPathFiltered("bar", false));
        assertFalse(filter.isPathFiltered("bar", true));
    }

    public void testIsPathFilteredWithIncludesAndExcludes() {
        var filter = new SourceFilter(new String[] { "foo", "bar.*", "nested.field" }, new String[] { "foo", "bar.field" });
        assertTrue(filter.isPathFiltered("foo", true));
        assertTrue(filter.isPathFiltered("foo", false));

        assertTrue(filter.isPathFiltered("bar.field", false));
        assertTrue(filter.isPathFiltered("baz", false));
        assertTrue(filter.isPathFiltered("bar", false));
        assertFalse(filter.isPathFiltered("bar", true));

        assertFalse(filter.isPathFiltered("nested.field", false));
        assertTrue(filter.isPathFiltered("nested.another", false));
    }

    public void testNonBmpFieldNames() {
        final String x = "\uD835\uDD4F"; // U+1D54F MATHEMATICAL DOUBLE-STRUCK CAPITAL X (a surrogate pair)
        final String y = "\uD835\uDD50"; // U+1D550 MATHEMATICAL DOUBLE-STRUCK CAPITAL Y

        // map filter path: include keeps only the requested supplementary-character field
        Source included = Source.fromMap(Map.of(x, 1, y, 2), XContentType.JSON)
            .filter(new SourceFilter(new String[] { x }, new String[] {}));
        assertEquals(Map.of(x, 1), included.source());

        // map filter path: exclude drops the excluded supplementary-character field
        Source excluded = Source.fromMap(Map.of(x, 1, y, 2), XContentType.JSON)
            .filter(new SourceFilter(new String[] {}, new String[] { x }));
        assertEquals(Map.of(y, 2), excluded.source());

        // path-level checks used by synthetic source / field selection (drive SourceFilter#step directly)
        assertTrue(new SourceFilter(new String[] { x }, null).isExplicitlyIncluded(x));
        assertFalse(new SourceFilter(new String[] { x }, null).isExplicitlyIncluded(y));
        assertTrue(new SourceFilter(null, new String[] { x }).isPathFiltered(x, false));
        assertFalse(new SourceFilter(null, new String[] { x }).isPathFiltered(y, false));
    }

    public void testTooComplexPatternThrowsIllegalArgument() {
        // Generate patterns of the form *<10 random chars>* — unions of many such patterns
        // overwhelm Lucene's determinization work limit (DEFAULT_DETERMINIZE_WORK_LIMIT = 10_000)
        String[] complexPatterns = new String[50];
        for (int i = 0; i < complexPatterns.length; i++) {
            complexPatterns[i] = "*" + randomAlphaOfLength(10) + "*";
        }
        IllegalArgumentException include = expectThrows(
            IllegalArgumentException.class,
            () -> new SourceFilter(complexPatterns, null).isPathFiltered("foo", false)
        );
        assertThat(include.getMessage(), containsString("Unable to filter _source"));
        assertThat(include.getMessage(), containsString("include field patterns"));
        assertThat(include.getCause(), instanceOf(TooComplexToDeterminizeException.class));

        IllegalArgumentException exclude = expectThrows(
            IllegalArgumentException.class,
            () -> new SourceFilter(null, complexPatterns).isPathFiltered("foo", false)
        );
        assertThat(exclude.getMessage(), containsString("Unable to filter _source"));
        assertThat(exclude.getMessage(), containsString("exclude field patterns"));
        assertThat(exclude.getCause(), instanceOf(TooComplexToDeterminizeException.class));
    }
}
