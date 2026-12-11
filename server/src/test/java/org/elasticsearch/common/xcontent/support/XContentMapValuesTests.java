/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.xcontent.support;

import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

import static org.elasticsearch.common.xcontent.XContentHelper.convertToMap;
import static org.elasticsearch.common.xcontent.XContentHelper.toXContent;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.core.IsEqual.equalTo;

public class XContentMapValuesTests extends AbstractFilteringTestCase {

    @Override
    protected void testFilter(Builder expected, Builder actual, Collection<String> includes, Collection<String> excludes)
        throws IOException {
        final XContentType xContentType = randomFrom(XContentType.values());
        final boolean humanReadable = randomBoolean();

        String[] sourceIncludes;
        if (includes == null) {
            sourceIncludes = randomBoolean() ? Strings.EMPTY_ARRAY : null;
        } else {
            sourceIncludes = includes.toArray(String[]::new);
        }
        String[] sourceExcludes;
        if (excludes == null) {
            sourceExcludes = randomBoolean() ? Strings.EMPTY_ARRAY : null;
        } else {
            sourceExcludes = excludes.toArray(String[]::new);
        }

        assertMap(
            XContentMapValues.filter(toMap(actual, xContentType, humanReadable), sourceIncludes, sourceExcludes),
            matchesMap(toMap(expected, xContentType, humanReadable))
        );
    }

    @SuppressWarnings({ "unchecked" })
    public void testExtractValue() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().field("test", "value").endObject();

        Map<String, Object> map = toSourceMap(Strings.toString(builder));
        assertThat(XContentMapValues.extractValue("test", map).toString(), equalTo("value"));
        assertThat(XContentMapValues.extractValue("test.me", map), nullValue());
        assertThat(XContentMapValues.extractValue("something.else.2", map), nullValue());

        builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("path1").startObject("path2").field("test", "value").endObject().endObject();
        builder.endObject();

        map = toSourceMap(Strings.toString(builder));
        assertThat(XContentMapValues.extractValue("path1.path2.test", map).toString(), equalTo("value"));
        assertThat(XContentMapValues.extractValue("path1.path2.test_me", map), nullValue());
        assertThat(XContentMapValues.extractValue("path1.non_path2.test", map), nullValue());

        Object extValue = XContentMapValues.extractValue("path1.path2", map);
        assertThat(extValue, instanceOf(Map.class));
        Map<String, Object> extMapValue = (Map<String, Object>) extValue;
        assertThat(extMapValue, hasEntry("test", (Object) "value"));

        extValue = XContentMapValues.extractValue("path1", map);
        assertThat(extValue, instanceOf(Map.class));
        extMapValue = (Map<String, Object>) extValue;
        assertThat(extMapValue.containsKey("path2"), equalTo(true));

        // lists
        builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("path1").array("test", "value1", "value2").endObject();
        builder.endObject();
        map = toSourceMap(Strings.toString(builder));

        extValue = XContentMapValues.extractValue("path1.test", map);
        assertThat(extValue, instanceOf(List.class));

        List<?> extListValue = (List<?>) extValue;
        assertThat(extListValue, hasSize(2));

        builder = XContentFactory.jsonBuilder().startObject();
        {
            builder.startObject("path1");
            {
                builder.startArray("path2");
                builder.startObject().field("test", "value1").endObject();
                builder.startObject().field("test", "value2").endObject();
                builder.endArray();
            }
            builder.endObject();
        }
        builder.endObject();
        map = toSourceMap(Strings.toString(builder));

        extValue = XContentMapValues.extractValue("path1.path2.test", map);
        assertThat(extValue, instanceOf(List.class));

        extListValue = (List<?>) extValue;
        assertThat(extListValue, hasSize(2));
        assertThat(extListValue.get(0).toString(), equalTo("value1"));
        assertThat(extListValue.get(1).toString(), equalTo("value2"));

        // fields with . in them
        builder = XContentFactory.jsonBuilder().startObject().field("xxx.yyy", "value").endObject();
        map = toSourceMap(Strings.toString(builder));
        assertThat(XContentMapValues.extractValue("xxx.yyy", map).toString(), equalTo("value"));

        builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("path1.xxx").startObject("path2.yyy").field("test", "value").endObject().endObject();
        builder.endObject();

        map = toSourceMap(Strings.toString(builder));
        assertThat(XContentMapValues.extractValue("path1.xxx.path2.yyy.test", map).toString(), equalTo("value"));

        String source = """
            {
                "object" : [
                    {
                        "object2" : [
                            {
                                "foo" : [1,2,3],
                                "bar" : "baz"
                            },
                            {
                                "bar" : ["buzz", "bees"]
                            }
                         ],
                        "geo_point_in_obj" : [
                            {"lat" : 42.0, "lon" : 27.1},
                            [2.1, 41.0]
                        ]
                    }
                ]
            }
            """;

        assertThat(
            XContentMapValues.extractValue("object.geo_point_in_obj", toSourceMap(source)).toString(),
            equalTo("[{lon=27.1, lat=42.0}, [2.1, 41.0]]")
        );
        assertThat(XContentMapValues.extractValue("object.object2.foo", toSourceMap(source)).toString(), equalTo("[1, 2, 3]"));
        assertThat(XContentMapValues.extractValue("object.object2.bar", toSourceMap(source)).toString(), equalTo("[baz, buzz, bees]"));

        // same with the root object not being an array
        source = """
            {
                "object" : {
                    "object2" : [
                        {
                            "foo" : [1,2,3],
                            "bar" : "baz"
                        },
                        {
                            "bar" : ["buzz", "bees"]
                        }
                     ],
                    "geo_point_in_obj" : [
                        {"lat" : 42.0, "lon" : 27.1},
                        [2.1, 41.0]
                    ]
                }
            }
            """;

        assertThat(
            XContentMapValues.extractValue("object.geo_point_in_obj", toSourceMap(source)).toString(),
            equalTo("[{lon=27.1, lat=42.0}, [2.1, 41.0]]")
        );
        assertThat(XContentMapValues.extractValue("object.object2.foo", toSourceMap(source)).toString(), equalTo("[1, 2, 3]"));
        assertThat(XContentMapValues.extractValue("object.object2.bar", toSourceMap(source)).toString(), equalTo("[baz, buzz, bees]"));
    }

    private Map<String, Object> toSourceMap(String source) throws IOException {
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, source)) {
            return parser.map();
        }
    }

    public void testExtractValueWithNullValue() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        builder.field("field", "value");
        builder.nullField("other_field");
        builder.array("array", "value1", null, "value2");
        builder.startObject("object1").startObject("object2").nullField("field").endObject().endObject();
        builder.startArray("object_array");
        {
            builder.startObject().nullField("field").endObject();
            builder.startObject().field("field", "value").endObject();
        }
        builder.endArray();
        builder.endObject();

        Map<String, Object> map;
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            map = parser.map();
        }
        assertEquals("value", XContentMapValues.extractValue("field", map, "NULL"));
        assertNull(XContentMapValues.extractValue("missing", map, "NULL"));
        assertNull(XContentMapValues.extractValue("field.missing", map, "NULL"));
        assertNull(XContentMapValues.extractValue("object1.missing", map, "NULL"));

        assertEquals("NULL", XContentMapValues.extractValue("other_field", map, "NULL"));
        assertEquals(List.of("value1", "NULL", "value2"), XContentMapValues.extractValue("array", map, "NULL"));
        assertEquals(List.of("NULL", "value"), XContentMapValues.extractValue("object_array.field", map, "NULL"));
        assertEquals("NULL", XContentMapValues.extractValue("object1.object2.field", map, "NULL"));
    }

    public void testExtractValueMixedObjects() throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("foo").field("cat", "meow").endObject();
        builder.field("foo.bar", "baz");
        builder.endObject();
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            Map<String, Object> map = parser.map();
            assertThat(XContentMapValues.extractValue("foo.bar", map), equalTo("baz"));
        }
    }

    public void testExtractValueMixedDottedObjectNotation() throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("foo").field("cat", "meow").endObject();
        builder.field("foo.cat", "miau");
        builder.endObject();
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            Map<String, Object> map = parser.map();
            assertThat((List<?>) XContentMapValues.extractValue("foo.cat", map), containsInAnyOrder("meow", "miau"));
        }
    }

    public void testExtractRawValue() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().field("test", "value").endObject();
        Map<String, Object> map;
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            map = parser.map();
        }
        assertThat(XContentMapValues.extractRawValues("test", map).get(0).toString(), equalTo("value"));

        builder = XContentFactory.jsonBuilder().startObject().field("test.me", "value").endObject();
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            map = parser.map();
        }
        assertThat(XContentMapValues.extractRawValues("test.me", map).get(0).toString(), equalTo("value"));

        builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("path1").startObject("path2").field("test", "value").endObject().endObject();
        builder.endObject();
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            map = parser.map();
        }
        assertThat(XContentMapValues.extractRawValues("path1.path2.test", map).get(0).toString(), equalTo("value"));

        builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("path1.xxx").startObject("path2.yyy").field("test", "value").endObject().endObject();
        builder.endObject();
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            map = parser.map();
        }
        assertThat(XContentMapValues.extractRawValues("path1.xxx.path2.yyy.test", map).get(0).toString(), equalTo("value"));

        builder = XContentFactory.jsonBuilder().startObject().startObject("path1").startArray("path2");
        builder.startArray();
        builder.startObject().startObject("path3").field("field", "value1").endObject().endObject();
        builder.startObject().startObject("path3").field("field", "value2").endObject().endObject();
        builder.endArray();
        builder.endArray().endObject().endObject();
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            map = parser.map();
        }
        assertThat(XContentMapValues.extractRawValues("path1.path2.path3.field", map), contains("value1", "value2"));

        builder = XContentFactory.jsonBuilder().startObject().startObject("path1");
        builder.array("path2", 9, true, "manglewurzle");
        builder.endObject().endObject();
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            map = parser.map();
        }
        assertThat(XContentMapValues.extractRawValues("path1.path2", map), contains(9, true, "manglewurzle"));
        assertThat(XContentMapValues.extractRawValues("path1.path2.path3", map), hasSize(0));
    }

    public void testExtractRawValueLeafOnly() throws IOException {
        Map<String, Object> map;
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        builder.startArray("path1").value(9).startObject().field("path2", "value").endObject().value(7).endArray();
        builder.endObject();
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
            map = parser.map();
        }
        assertThat(XContentMapValues.extractRawValues("path1", map), contains(9, 7));
        assertThat(XContentMapValues.extractRawValues("path1.path2", map), Matchers.contains("value"));
    }

    public void testExtractRawValueMixedObjects() throws IOException {
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            builder.startObject("foo").field("cat", "meow").endObject();
            builder.field("foo.bar", "baz");
            builder.endObject();
            try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
                Map<String, Object> map = parser.map();
                assertThat(XContentMapValues.extractRawValues("foo.bar", map), Matchers.contains("baz"));
            }
        }
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            builder.startObject("foo").field("bar", "meow").endObject();
            builder.field("foo.bar", "baz");
            builder.endObject();
            try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
                Map<String, Object> map = parser.map();
                assertThat(XContentMapValues.extractRawValues("foo.bar", map), Matchers.containsInAnyOrder("meow", "baz"));
            }
        }
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            builder.field("foo", "bar");
            builder.field("foo.subfoo", "baz");
            builder.endObject();
            try (XContentParser parser = createParser(JsonXContent.jsonXContent, Strings.toString(builder))) {
                assertThat(XContentMapValues.extractRawValues("foo.subfoo", parser.map()), containsInAnyOrder("baz"));
            }
        }
    }

    public void testPrefixedNamesFilteringTest() {
        Map<String, Object> map = new HashMap<>();
        map.put("obj", "value");
        map.put("obj_name", "value_name");
        Map<String, Object> filteredMap = XContentMapValues.filter(map, new String[] { "obj_name" }, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(1));
        assertThat((String) filteredMap.get("obj_name"), equalTo("value_name"));
    }

    @SuppressWarnings("unchecked")
    public void testNestedFiltering() {
        Map<String, Object> map = new HashMap<>();
        map.put("field", "value");
        map.put("array", Arrays.asList(1, Map.of("nested", 2, "nested_2", 3)));
        Map<String, Object> filteredMap = XContentMapValues.filter(map, new String[] { "array.nested" }, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(1));

        assertThat(((List<?>) filteredMap.get("array")), hasSize(1));
        assertThat(((Map<String, Object>) ((List<?>) filteredMap.get("array")).get(0)).size(), equalTo(1));
        assertThat((Integer) ((Map<String, Object>) ((List<?>) filteredMap.get("array")).get(0)).get("nested"), equalTo(2));

        filteredMap = XContentMapValues.filter(map, new String[] { "array.*" }, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(((List<?>) filteredMap.get("array")), hasSize(1));
        assertThat(((Map<String, Object>) ((List<?>) filteredMap.get("array")).get(0)).size(), equalTo(2));

        map.clear();
        map.put("field", "value");
        map.put("obj", Map.of("field", "value", "field2", "value2"));
        filteredMap = XContentMapValues.filter(map, new String[] { "obj.field" }, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).size(), equalTo(1));
        assertThat((String) ((Map<String, Object>) filteredMap.get("obj")).get("field"), equalTo("value"));

        filteredMap = XContentMapValues.filter(map, new String[] { "obj.*" }, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).size(), equalTo(2));
        assertThat((String) ((Map<String, Object>) filteredMap.get("obj")).get("field"), equalTo("value"));
        assertThat((String) ((Map<String, Object>) filteredMap.get("obj")).get("field2"), equalTo("value2"));

    }

    @SuppressWarnings("unchecked")
    public void testCompleteObjectFiltering() {
        Map<String, Object> map = new HashMap<>();
        map.put("field", "value");
        map.put("obj", Map.of("field", "value", "field2", "value2"));
        map.put("array", Arrays.asList(1, Map.of("field", "value", "field2", "value2")));

        Map<String, Object> filteredMap = XContentMapValues.filter(map, new String[] { "obj" }, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).size(), equalTo(2));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).get("field").toString(), equalTo("value"));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).get("field2").toString(), equalTo("value2"));

        filteredMap = XContentMapValues.filter(map, new String[] { "obj" }, new String[] { "*.field2" });
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).get("field").toString(), equalTo("value"));

        filteredMap = XContentMapValues.filter(map, new String[] { "array" }, new String[] {});
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(((List<?>) filteredMap.get("array")).size(), equalTo(2));
        assertThat((Integer) ((List<?>) filteredMap.get("array")).get(0), equalTo(1));
        assertThat(((Map<String, Object>) ((List<?>) filteredMap.get("array")).get(1)).size(), equalTo(2));

        filteredMap = XContentMapValues.filter(map, new String[] { "array" }, new String[] { "*.field2" });
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(((List<?>) filteredMap.get("array")), hasSize(2));
        assertThat((Integer) ((List<?>) filteredMap.get("array")).get(0), equalTo(1));
        assertThat(((Map<String, Object>) ((List<?>) filteredMap.get("array")).get(1)).size(), equalTo(1));
        assertThat(((Map<String, Object>) ((List<?>) filteredMap.get("array")).get(1)).get("field").toString(), equalTo("value"));
    }

    @SuppressWarnings("unchecked")
    public void testFilterIncludesUsingStarPrefix() {
        Map<String, Object> map = new HashMap<>();
        map.put("field", "value");
        map.put("obj", Map.of("field", "value", "field2", "value2"));
        map.put("n_obj", Map.of("n_field", "value", "n_field2", "value2"));

        Map<String, Object> filteredMap = XContentMapValues.filter(map, new String[] { "*.field2" }, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(filteredMap, hasKey("obj"));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredMap.get("obj")), hasKey("field2"));

        // only objects
        filteredMap = XContentMapValues.filter(map, new String[] { "*.*" }, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(2));
        assertThat(filteredMap, hasKey("obj"));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).size(), equalTo(2));
        assertThat(filteredMap, hasKey("n_obj"));
        assertThat(((Map<String, Object>) filteredMap.get("n_obj")).size(), equalTo(2));

        filteredMap = XContentMapValues.filter(map, new String[] { "*" }, new String[] { "*.*2" });
        assertThat(filteredMap.size(), equalTo(3));
        assertThat(filteredMap, hasKey("field"));
        assertThat(filteredMap, hasKey("obj"));
        assertThat(((Map<String, Object>) filteredMap.get("obj")).size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredMap.get("obj")), hasKey("field"));
        assertThat(filteredMap, hasKey("n_obj"));
        assertThat(((Map<String, Object>) filteredMap.get("n_obj")).size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredMap.get("n_obj")), hasKey("n_field"));
    }

    public void testFilterWithEmptyIncludesExcludes() {
        Map<String, Object> map = new HashMap<>();
        map.put("field", "value");
        Map<String, Object> filteredMap = XContentMapValues.filter(map, Strings.EMPTY_ARRAY, Strings.EMPTY_ARRAY);
        assertThat(filteredMap.size(), equalTo(1));
        assertThat(filteredMap.get("field").toString(), equalTo("value"));
    }

    public void testThatFilterIncludesEmptyObjectWhenUsingIncludes() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("obj").endObject().endObject();

        Tuple<XContentType, Map<String, Object>> mapTuple = convertToMap(BytesReference.bytes(builder), true, builder.contentType());
        Map<String, Object> filteredSource = XContentMapValues.filter(mapTuple.v2(), new String[] { "obj" }, Strings.EMPTY_ARRAY);

        assertThat(mapTuple.v2(), equalTo(filteredSource));
    }

    public void testThatFilterIncludesEmptyObjectWhenUsingExcludes() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("obj").endObject().endObject();

        Tuple<XContentType, Map<String, Object>> mapTuple = convertToMap(BytesReference.bytes(builder), true, builder.contentType());
        Map<String, Object> filteredSource = XContentMapValues.filter(
            mapTuple.v2(),
            Strings.EMPTY_ARRAY,
            new String[] { "nonExistingField" }
        );

        assertThat(mapTuple.v2(), equalTo(filteredSource));
    }

    @SuppressWarnings("unchecked")
    public void testNotOmittingObjectsWithExcludedProperties() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("obj").field("f1", "v1").endObject().endObject();

        Tuple<XContentType, Map<String, Object>> mapTuple = convertToMap(BytesReference.bytes(builder), true, builder.contentType());
        Map<String, Object> filteredSource = XContentMapValues.filter(mapTuple.v2(), Strings.EMPTY_ARRAY, new String[] { "obj.f1" });

        assertThat(filteredSource.size(), equalTo(1));
        assertThat(filteredSource, hasKey("obj"));
        assertThat(((Map<String, Object>) filteredSource.get("obj")).size(), equalTo(0));
    }

    @SuppressWarnings({ "unchecked" })
    public void testNotOmittingObjectWithNestedExcludedObject() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("obj1").startObject("obj2").startObject("obj3");
        builder.endObject().endObject().endObject().endObject();

        // implicit include
        Tuple<XContentType, Map<String, Object>> mapTuple = convertToMap(BytesReference.bytes(builder), true, builder.contentType());
        Map<String, Object> filteredSource = XContentMapValues.filter(mapTuple.v2(), Strings.EMPTY_ARRAY, new String[] { "*.obj2" });

        assertThat(filteredSource.size(), equalTo(1));
        assertThat(filteredSource, hasKey("obj1"));
        assertThat(((Map<String, Object>) filteredSource.get("obj1")).size(), equalTo(0));

        // explicit include
        filteredSource = XContentMapValues.filter(mapTuple.v2(), new String[] { "obj1" }, new String[] { "*.obj2" });
        assertThat(filteredSource.size(), equalTo(1));
        assertThat(filteredSource, hasKey("obj1"));
        assertThat(((Map<String, Object>) filteredSource.get("obj1")).size(), equalTo(0));

        // wild card include
        filteredSource = XContentMapValues.filter(mapTuple.v2(), new String[] { "*.obj2" }, new String[] { "*.obj3" });
        assertThat(filteredSource.size(), equalTo(1));
        assertThat(filteredSource, hasKey("obj1"));
        assertThat(((Map<String, Object>) filteredSource.get("obj1")), hasKey("obj2"));
        assertThat(((Map<String, Object>) ((Map<String, Object>) filteredSource.get("obj1")).get("obj2")).size(), equalTo(0));
    }

    @SuppressWarnings({ "unchecked" })
    public void testIncludingObjectWithNestedIncludedObject() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        builder.startObject("obj1").startObject("obj2");
        builder.endObject().endObject().endObject();

        Tuple<XContentType, Map<String, Object>> mapTuple = convertToMap(BytesReference.bytes(builder), true, builder.contentType());
        Map<String, Object> filteredSource = XContentMapValues.filter(mapTuple.v2(), new String[] { "*.obj2" }, Strings.EMPTY_ARRAY);

        assertThat(filteredSource.size(), equalTo(1));
        assertThat(filteredSource, hasKey("obj1"));
        assertThat(((Map<String, Object>) filteredSource.get("obj1")).size(), equalTo(1));
        assertThat(((Map<String, Object>) filteredSource.get("obj1")), hasKey("obj2"));
        assertThat(((Map<String, Object>) ((Map<String, Object>) filteredSource.get("obj1")).get("obj2")).size(), equalTo(0));
    }

    public void testDotsInFieldNames() {
        Map<String, Object> map = new HashMap<>();
        map.put("foo.bar", 2);
        Map<String, Object> sub = new HashMap<>();
        sub.put("baz", 3);
        map.put("foo", sub);
        map.put("quux", 5);

        // dots in field names in includes
        Map<String, Object> filtered = XContentMapValues.filter(map, new String[] { "foo" }, new String[0]);
        Map<String, Object> expected = new HashMap<>(map);
        expected.remove("quux");
        assertEquals(expected, filtered);

        // dots in field names in excludes
        filtered = XContentMapValues.filter(map, new String[0], new String[] { "foo" });
        expected = new HashMap<>(map);
        expected.keySet().retainAll(Collections.singleton("quux"));
        assertEquals(expected, filtered);
    }

    /**
     * Tests that we can extract paths containing non-ascii characters.
     * See {@link AbstractFilteringTestCase#testFilterSupplementaryCharactersInPaths()}
     * for a similar test but for XContent.
     */
    public void testSupplementaryCharactersInPaths() {
        Map<String, Object> map = new HashMap<>();
        map.put("搜索", 2);
        map.put("指数", 3);

        assertEquals(Collections.singletonMap("搜索", 2), XContentMapValues.filter(map, new String[] { "搜索" }, new String[0]));
        assertEquals(Collections.singletonMap("指数", 3), XContentMapValues.filter(map, new String[0], new String[] { "搜索" }));
    }

    public void testNonBmpCharactersInPaths() {
        // Unlike the BMP CJK chars in testSupplementaryCharactersInPaths above, these are above U+FFFF (surrogate pairs).
        final String x = "\uD835\uDD4F"; // U+1D54F MATHEMATICAL DOUBLE-STRUCK CAPITAL X
        final String y = "\uD835\uDD50"; // U+1D550 MATHEMATICAL DOUBLE-STRUCK CAPITAL Y

        Map<String, Object> map = new HashMap<>();
        map.put(x, 2);
        map.put(y, 3);

        // include: only the requested non-BMP field is retained
        assertEquals(Map.of(x, 2), XContentMapValues.filter(map, new String[] { x }, new String[0]));
        // exclude: the excluded non-BMP field is dropped, the other is retained
        assertEquals(Map.of(y, 3), XContentMapValues.filter(map, new String[0], new String[] { x }));
    }

    /**
     * Tests that we can extract paths which share a prefix with other paths.
     * See {@link AbstractFilteringTestCase#testFilterSharedPrefixes()}
     * for a similar test but for XContent.
     */
    public void testSharedPrefixes() {
        Map<String, Object> map = new HashMap<>();
        map.put("foobar", 2);
        map.put("foobaz", 3);

        assertEquals(Collections.singletonMap("foobar", 2), XContentMapValues.filter(map, new String[] { "foobar" }, new String[0]));
        assertEquals(Collections.singletonMap("foobaz", 3), XContentMapValues.filter(map, new String[0], new String[] { "foobar" }));
    }

    @Override
    protected boolean removesEmptyArrays() {
        return false;
    }

    public void testArraySubFieldExclusion() {
        Map<String, Object> map = new HashMap<>();
        map.put("field", "value");
        List<Map<String, String>> array = new ArrayList<>();
        Map<String, String> object = new HashMap<>();
        object.put("exclude", "bar");
        array.add(object);
        map.put("array", array);
        Map<String, Object> filtered = XContentMapValues.filter(map, new String[0], new String[] { "array.exclude" });
        assertTrue(filtered.containsKey("field"));
        assertTrue(filtered.containsKey("array"));
        List<?> filteredArray = (List<?>) filtered.get("array");
        assertThat(filteredArray, hasSize(0));
    }

    public void testEmptyArraySubFieldsExclusion() {
        Map<String, Object> map = new HashMap<>();
        map.put("field", "value");
        List<Map<String, String>> array = new ArrayList<>();
        map.put("array", array);
        Map<String, Object> filtered = XContentMapValues.filter(map, new String[0], new String[] { "array.exclude" });
        assertTrue(filtered.containsKey("field"));
        assertTrue(filtered.containsKey("array"));
        List<?> filteredArray = (List<?>) filtered.get("array");
        assertEquals(0, filteredArray.size());
    }

    public void testEmptyArraySubFieldsInclusion() {
        Map<String, Object> map = new HashMap<>();
        map.put("field", "value");
        List<Map<String, String>> array = new ArrayList<>();
        map.put("array", array);
        {
            Map<String, Object> filtered = XContentMapValues.filter(map, new String[] { "array.include" }, new String[0]);
            assertFalse(filtered.containsKey("field"));
            assertFalse(filtered.containsKey("array"));
        }
        {
            Map<String, Object> filtered = XContentMapValues.filter(map, new String[] { "array", "array.include" }, new String[0]);
            assertFalse(filtered.containsKey("field"));
            assertTrue(filtered.containsKey("array"));
            List<?> filteredArray = (List<?>) filtered.get("array");
            assertEquals(0, filteredArray.size());
        }
    }

    public void testEmptyObjectsSubFieldsInclusion() {
        Map<String, Object> map = new HashMap<>();
        map.put("field", "value");
        map.put("object", new HashMap<>());
        {
            Map<String, Object> filtered = XContentMapValues.filter(map, new String[] { "object.include" }, new String[0]);
            assertFalse(filtered.containsKey("field"));
            assertFalse(filtered.containsKey("object"));
        }
        {
            Map<String, Object> filtered = XContentMapValues.filter(map, new String[] { "object", "object.include" }, new String[0]);
            assertFalse(filtered.containsKey("field"));
            assertTrue(filtered.containsKey("object"));
            Map<?, ?> filteredMap = (Map<?, ?>) filtered.get("object");
            assertEquals(0, filteredMap.size());
        }
    }

    /**
     * Tests that we can extract paths which have another path as a prefix.
     * See {@link AbstractFilteringTestCase#testFilterPrefix()}
     * for a similar test but for XContent.
     */
    public void testPrefix() {
        Map<String, Object> map = new HashMap<>();
        map.put("photos", Arrays.asList(new String[] { "foo", "bar" }));
        map.put("photosCount", 2);

        Map<String, Object> filtered = XContentMapValues.filter(map, new String[] { "photosCount" }, new String[0]);
        Map<String, Object> expected = new HashMap<>();
        expected.put("photosCount", 2);
        assertEquals(expected, filtered);
    }

    private static Map<String, Object> toMap(Builder test, XContentType xContentType, boolean humanReadable) throws IOException {
        ToXContentObject toXContent = (builder, params) -> test.apply(builder);
        return convertToMap(toXContent(toXContent, xContentType, humanReadable), true, xContentType).v2();
    }

    public void testExtractSingleNestedSource() {
        Map<String, Object> map = Map.of("nested", Map.of("field", "nested1"));
        List<Map<?, ?>> nestedSources = XContentMapValues.extractNestedSources("nested", map);
        assertThat(nestedSources, contains(Map.of("field", "nested1")));
    }

    public void testExtractFlatArrayNestedSource() {
        Map<String, Object> map = Map.of("nested", List.of(Map.of("field", "nested1"), Map.of("field", "nested2")));
        List<Map<?, ?>> nestedSources = XContentMapValues.extractNestedSources("nested", map);
        assertThat(nestedSources, containsInAnyOrder(Map.of("field", "nested1"), Map.of("field", "nested2")));
    }

    public void testNonExistentNestedSource() {
        assertNull(XContentMapValues.extractNestedSources("nested", Map.of("foo", "bar")));
    }

    public void testNestedSourceIsBadlyFormed() {
        Exception e = expectThrows(
            IllegalStateException.class,
            () -> XContentMapValues.extractNestedSources("nested", Map.of("nested", "foo"))
        );
        assertThat(e.getMessage(), equalTo("Cannot extract nested source from path [nested]: got [foo]"));
    }

    public void testExtractNestedSources() {
        Map<String, Object> map = Map.of(
            "obj.ect",
            List.of(
                Map.of("nested", List.of(Map.of("field", "nested1"), Map.of("field", "nested2"))),
                Map.of("nested", List.of(Map.of("field", "nested3")))
            ),
            "obj",
            List.of(Map.of("ect", Map.of("nested", List.of(Map.of("field", "nested4"), Map.of("field", "nested5")))))
        );
        List<Map<?, ?>> nestedSources = XContentMapValues.extractNestedSources("obj.ect.nested", map);
        assertThat(
            nestedSources,
            containsInAnyOrder(
                Map.of("field", "nested1"),
                Map.of("field", "nested2"),
                Map.of("field", "nested3"),
                Map.of("field", "nested4"),
                Map.of("field", "nested5")
            )
        );
    }

    public void testInsertValueMapTraversal() throws IOException {
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject().field("test", "value").endObject();

            Map<String, Object> map = toSourceMap(Strings.toString(builder));
            XContentMapValues.insertValue("test", map, "value2");
            assertThat(getMapValue(map, "test"), Matchers.equalTo("value2"));
            XContentMapValues.insertValue("something.else", map, "something_else_value");
            assertThat(getMapValue(map, "something\\.else"), Matchers.equalTo("something_else_value"));
        }
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            builder.startObject("path1").startObject("path2").field("test", "value").endObject().endObject();
            builder.endObject();

            Map<String, Object> map = toSourceMap(Strings.toString(builder));
            XContentMapValues.insertValue("path1.path2.test", map, "value2");
            assertThat(getMapValue(map, "path1.path2.test"), Matchers.equalTo("value2"));
            XContentMapValues.insertValue("path1.path2.test_me", map, "test_me_value");
            assertThat(getMapValue(map, "path1.path2.test_me"), Matchers.equalTo("test_me_value"));
            XContentMapValues.insertValue("path1.non_path2.test", map, "test_value");
            assertThat(getMapValue(map, "path1.non_path2\\.test"), Matchers.equalTo("test_value"));

            XContentMapValues.insertValue("path1.path2", map, Map.of("path3", "bar"));
            assertThat(getMapValue(map, "path1.path2"), Matchers.equalTo(Map.of("path3", "bar")));

            XContentMapValues.insertValue("path1", map, "baz");
            assertThat(getMapValue(map, "path1"), Matchers.equalTo("baz"));

            XContentMapValues.insertValue("path3.path4", map, Map.of("test", "foo"));
            assertThat(getMapValue(map, "path3\\.path4"), Matchers.equalTo(Map.of("test", "foo")));
        }
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            builder.startObject("path1").array("test", "value1", "value2").endObject();
            builder.endObject();
            Map<String, Object> map = toSourceMap(Strings.toString(builder));

            XContentMapValues.insertValue("path1.test", map, List.of("value3", "value4", "value5"));
            assertThat(getMapValue(map, "path1.test"), Matchers.equalTo(List.of("value3", "value4", "value5")));

            XContentMapValues.insertValue("path2.test", map, List.of("value6", "value7", "value8"));
            assertThat(getMapValue(map, "path2\\.test"), Matchers.equalTo(List.of("value6", "value7", "value8")));
        }
    }

    public void testInsertValueListTraversal() throws IOException {
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            {
                builder.startObject("path1");
                {
                    builder.startArray("path2");
                    builder.startObject().field("test", "value1").endObject();
                    builder.endArray();
                }
                builder.endObject();
            }
            {
                builder.startObject("path3");
                {
                    builder.startArray("path4");
                    builder.startObject().field("test", "value1").endObject();
                    builder.endArray();
                }
                builder.endObject();
            }
            builder.endObject();
            Map<String, Object> map = toSourceMap(Strings.toString(builder));

            XContentMapValues.insertValue("path1.path2.test", map, "value2");
            assertThat(getMapValue(map, "path1.path2.test"), Matchers.equalTo("value2"));
            XContentMapValues.insertValue("path1.path2.test2", map, "value3");
            assertThat(getMapValue(map, "path1.path2.test2"), Matchers.equalTo("value3"));
            assertThat(getMapValue(map, "path1.path2"), Matchers.equalTo(List.of(Map.of("test", "value2", "test2", "value3"))));

            XContentMapValues.insertValue("path3.path4.test", map, "value4");
            assertThat(getMapValue(map, "path3.path4.test"), Matchers.equalTo("value4"));
        }
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            {
                builder.startObject("path1");
                {
                    builder.startArray("path2");
                    builder.startArray();
                    builder.startObject().field("test", "value1").endObject();
                    builder.endArray();
                    builder.endArray();
                }
                builder.endObject();
            }
            builder.endObject();
            Map<String, Object> map = toSourceMap(Strings.toString(builder));

            XContentMapValues.insertValue("path1.path2.test", map, "value2");
            assertThat(getMapValue(map, "path1.path2.test"), Matchers.equalTo("value2"));
            XContentMapValues.insertValue("path1.path2.test2", map, "value3");
            assertThat(getMapValue(map, "path1.path2.test2"), Matchers.equalTo("value3"));
            assertThat(getMapValue(map, "path1.path2"), Matchers.equalTo(List.of(List.of(Map.of("test", "value2", "test2", "value3")))));
        }
    }

    public void testInsertValueFieldsWithDots() throws IOException {
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject().field("xxx.yyy", "value1").endObject();
            Map<String, Object> map = toSourceMap(Strings.toString(builder));

            XContentMapValues.insertValue("xxx.yyy", map, "value2");
            assertThat(getMapValue(map, "xxx\\.yyy"), Matchers.equalTo("value2"));

            XContentMapValues.insertValue("xxx", map, "value3");
            assertThat(getMapValue(map, "xxx"), Matchers.equalTo("value3"));
        }
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            {
                builder.startObject("path1.path2");
                {
                    builder.startObject("path3.path4");
                    builder.field("test", "value1");
                    builder.endObject();
                }
                builder.endObject();
            }
            builder.endObject();
            Map<String, Object> map = toSourceMap(Strings.toString(builder));

            XContentMapValues.insertValue("path1.path2.path3.path4.test", map, "value2");
            assertThat(getMapValue(map, "path1\\.path2.path3\\.path4.test"), Matchers.equalTo("value2"));

            XContentMapValues.insertValue("path1.path2.path3.path4.test2", map, "value3");
            assertThat(getMapValue(map, "path1\\.path2.path3\\.path4.test2"), Matchers.equalTo("value3"));
            assertThat(getMapValue(map, "path1\\.path2.path3\\.path4"), Matchers.equalTo(Map.of("test", "value2", "test2", "value3")));
        }
    }

    public void testInsertValueAmbiguousPath() throws IOException {
        // Mixed dotted object notation
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            {
                builder.startObject("path1.path2");
                {
                    builder.startObject("path3");
                    builder.field("test1", "value1");
                    builder.endObject();
                }
                builder.endObject();
            }
            {
                builder.startObject("path1");
                {
                    builder.startObject("path2.path3");
                    builder.field("test2", "value2");
                    builder.endObject();
                }
                builder.endObject();
            }
            builder.endObject();
            Map<String, Object> map = toSourceMap(Strings.toString(builder));
            final Map<String, Object> originalMap = Collections.unmodifiableMap(toSourceMap(Strings.toString(builder)));

            IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> XContentMapValues.insertValue("path1.path2.path3.test1", map, "value3")
            );
            assertThat(
                ex.getMessage(),
                Matchers.equalTo("Path [path1.path2.path3.test1] could be inserted in 2 distinct ways, it is ambiguous which one to use")
            );

            ex = assertThrows(
                IllegalArgumentException.class,
                () -> XContentMapValues.insertValue("path1.path2.path3.test3", map, "value4")
            );
            assertThat(
                ex.getMessage(),
                Matchers.equalTo("Path [path1.path2.path3.test3] could be inserted in 2 distinct ways, it is ambiguous which one to use")
            );
            assertThat(map, Matchers.equalTo(originalMap));

            XContentMapValues.insertValue("path1.path2.path3.test3", map, "value4", false);
            assertThat(getMapValue(map, "path1.path2\\.path3.test3"), Matchers.equalTo("value4"));
        }

        // traversal through lists
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
            {
                builder.startObject("path1.path2");
                {
                    builder.startArray("path3");
                    builder.startObject().field("test1", "value1").endObject();
                    builder.endArray();
                }
                builder.endObject();
            }
            {
                builder.startObject("path1");
                {
                    builder.startArray("path2.path3");
                    builder.startObject().field("test2", "value2").endObject();
                    builder.endArray();
                }
                builder.endObject();
            }
            builder.endObject();
            Map<String, Object> map = toSourceMap(Strings.toString(builder));
            final Map<String, Object> originalMap = Collections.unmodifiableMap(toSourceMap(Strings.toString(builder)));

            IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> XContentMapValues.insertValue("path1.path2.path3.test1", map, "value3")
            );
            assertThat(
                ex.getMessage(),
                Matchers.equalTo("Path [path1.path2.path3.test1] could be inserted in 2 distinct ways, it is ambiguous which one to use")
            );

            ex = assertThrows(
                IllegalArgumentException.class,
                () -> XContentMapValues.insertValue("path1.path2.path3.test3", map, "value4")
            );
            assertThat(
                ex.getMessage(),
                Matchers.equalTo("Path [path1.path2.path3.test3] could be inserted in 2 distinct ways, it is ambiguous which one to use")
            );
            assertThat(map, Matchers.equalTo(originalMap));

            XContentMapValues.insertValue("path1.path2.path3.test3", map, "value4", false);
            assertThat(getMapValue(map, "path1.path2\\.path3.test3"), Matchers.equalTo("value4"));
        }
    }

    public void testInsertValueCannotTraversePath() throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        {
            builder.startObject("path1");
            {
                builder.startArray("path2");
                builder.startArray();
                builder.startObject().field("test", "value1").endObject();
                builder.endArray();
                builder.endArray();
            }
            builder.endObject();
        }
        builder.endObject();
        Map<String, Object> map = toSourceMap(Strings.toString(builder));
        final Map<String, Object> originalMap = Collections.unmodifiableMap(toSourceMap(Strings.toString(builder)));

        IllegalArgumentException ex = assertThrows(
            IllegalArgumentException.class,
            () -> XContentMapValues.insertValue("path1.path2.test.test2", map, "value2")
        );
        assertThat(
            ex.getMessage(),
            Matchers.equalTo("Path [path1.path2.test] has value [value1] of type [String], which cannot be traversed into further")
        );

        assertThat(map, Matchers.equalTo(originalMap));
    }

    public void testReplaceIfString() throws IOException {
        Map<String, Object> replacement = Map.of("message", "m");

        assertReplaceIfString("a.b", """
            {"a": {"b": "s"}}""", """
            {"a": {"b": {"message": "m"}}}""", replacement);
        assertReplaceIfString("a.b", """
            {"a.b": "s"}""", """
            {"a.b": {"message": "m"}}""", replacement);
        assertReplaceIfString("a.b.c", """
            {"a": {"b.c": "s"}, "a.b": {"c": "t"}}""", """
            {"a": {"b.c": {"message": "m"}}, "a.b": {"c": {"message": "m"}}}""", replacement);

        // values that are not strings are left as they are, and absent paths are never added
        String untouched = """
            {"a": {"b": {"message": "kept"}}, "c": ["s"], "d": 1, "e": null}""";
        assertReplaceIfString("a.b", untouched, untouched, replacement);
        assertReplaceIfString("c", untouched, untouched, replacement);
        assertReplaceIfString("d", untouched, untouched, replacement);
        assertReplaceIfString("e", untouched, untouched, replacement);
        assertReplaceIfString("x.y", untouched, untouched, replacement);
        assertReplaceIfString("a.b.message", untouched, """
            {"a": {"b": {"message": {"message": "m"}}}, "c": ["s"], "d": 1, "e": null}""", replacement);

        // a scalar where the path would continue is skipped instead of failing the traversal
        assertReplaceIfString("a.b", """
            {"a": "x", "a.b": "s"}""", """
            {"a": "x", "a.b": {"message": "m"}}""", replacement);
        assertReplaceIfString("a.b", """
            {"a": {"c": 1}, "a.b": "s"}""", """
            {"a": {"c": 1}, "a.b": {"message": "m"}}""", replacement);

        // every map of a list is visited
        assertReplaceIfString("a.b", """
            {"a": [{"b": "s"}, {"b": 1}, "x", {"c": "t"}, {"b": "u"}]}""", """
            {"a": [{"b": {"message": "m"}}, {"b": 1}, "x", {"c": "t"}, {"b": {"message": "m"}}]}""", replacement);
    }

    private void assertReplaceIfString(String path, String source, String expected, Object newValue) throws IOException {
        Map<String, Object> map = toSourceMap(source);
        XContentMapValues.replaceIfString(path, map, newValue);
        assertThat(map, Matchers.equalTo(toSourceMap(expected)));
    }

    public void testCompileAutomatonTooComplexIsGeneric() {
        String[] patterns = new String[40];
        for (int i = 0; i < patterns.length; i++) {
            patterns[i] = "*group_" + i + ".field*";
        }

        IllegalArgumentException compile = expectThrows(
            IllegalArgumentException.class,
            () -> XContentMapValues.compileAutomaton(patterns, new CharacterRunAutomaton(Automata.makeEmpty()))
        );
        assertThat(compile.getMessage(), equalTo("[40] field patterns are too complex to compile into an automaton"));
        assertThat(compile.getCause(), instanceOf(TooComplexToDeterminizeException.class));

        IllegalArgumentException includes = expectThrows(
            IllegalArgumentException.class,
            () -> XContentMapValues.filter(patterns, Strings.EMPTY_ARRAY)
        );
        assertThat(includes.getMessage(), equalTo("[40] include field patterns are too complex to compile into an automaton"));
        assertThat(includes.getCause(), instanceOf(TooComplexToDeterminizeException.class));

        IllegalArgumentException excludes = expectThrows(
            IllegalArgumentException.class,
            () -> XContentMapValues.filter(Strings.EMPTY_ARRAY, patterns)
        );
        assertThat(excludes.getMessage(), equalTo("[40] exclude field patterns are too complex to compile into an automaton"));
        assertThat(excludes.getCause(), instanceOf(TooComplexToDeterminizeException.class));
    }

    private static Object getMapValue(Map<String, Object> map, String key) {
        // Split the path on unescaped "." chars and then unescape the escaped "." chars
        final String[] pathElements = Arrays.stream(key.split("(?<!\\\\)\\.")).map(k -> k.replace("\\.", ".")).toArray(String[]::new);

        Object value = null;
        Object nextLayer = map;
        for (int i = 0; i < pathElements.length; i++) {
            if (nextLayer instanceof Map<?, ?> nextMap) {
                value = nextMap.get(pathElements[i]);
            } else if (nextLayer instanceof List<?> nextList) {
                final String pathElement = pathElements[i];
                List<?> values = nextList.stream().flatMap(v -> {
                    Stream.Builder<Object> streamBuilder = Stream.builder();
                    if (v instanceof List<?> innerList) {
                        traverseList(innerList, streamBuilder);
                    } else {
                        streamBuilder.add(v);
                    }
                    return streamBuilder.build();
                }).filter(v -> v instanceof Map<?, ?>).map(v -> ((Map<?, ?>) v).get(pathElement)).filter(Objects::nonNull).toList();

                if (values.isEmpty()) {
                    return null;
                } else if (values.size() > 1) {
                    throw new AssertionError("List " + nextList + " contains multiple values for [" + pathElement + "]");
                } else {
                    value = values.getFirst();
                }
            } else if (nextLayer == null) {
                break;
            } else {
                throw new AssertionError(
                    "Path ["
                        + String.join(".", Arrays.copyOfRange(pathElements, 0, i))
                        + "] has value ["
                        + value
                        + "] of type ["
                        + value.getClass().getSimpleName()
                        + "], which cannot be traversed into further"
                );
            }

            nextLayer = value;
        }

        return value;
    }

    private static void traverseList(List<?> list, Stream.Builder<Object> streamBuilder) {
        for (Object value : list) {
            if (value instanceof List<?> innerList) {
                traverseList(innerList, streamBuilder);
            } else {
                streamBuilder.add(value);
            }
        }
    }
}
