/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.plugins.MapperPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.script.CompositeFieldScript;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.elasticsearch.test.StreamsUtils.copyToBytesFromClasspath;
import static org.elasticsearch.test.StreamsUtils.copyToStringFromClasspath;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;

public class DocumentParserTests extends MapperServiceTestCase {

    /** The last index version whose strict columnar indices accept {@code dynamic: false}. */
    private static final IndexVersion BEFORE_COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT = IndexVersionUtils.getPreviousVersion(
        IndexVersions.COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT
    );
    private static final IndexVersion BEFORE_COLUMNAR_IGNORES_DYNAMIC_FALSE = IndexVersionUtils.getPreviousVersion(
        IndexVersions.COLUMNAR_IGNORES_DYNAMIC_FALSE
    );

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new DocumentParserTestsPlugin());
    }

    public void testParseWithRuntimeField() throws Exception {
        DocumentMapper mapper = createDocumentMapper(runtimeFieldMapping(b -> b.field("type", "keyword")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "value")));
        // field defined as runtime field but not under properties: no dynamic updates, the field does not get indexed
        assertNull(doc.dynamicMappingsUpdate());
        assertNull(doc.rootDoc().getField("field"));
    }

    public void testParseWithRuntimeFieldArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(runtimeFieldMapping(b -> b.field("type", "keyword")));
        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "value1", "value2")));
        // field defined as runtime field but not under properties: no dynamic updates, the field does not get indexed
        assertNull(doc.dynamicMappingsUpdate());
        assertNull(doc.rootDoc().getField("field"));
    }

    public void testParseWithShadowedField() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc");
        builder.startObject("runtime");
        builder.startObject("field").field("type", "keyword").endObject();
        builder.endObject();
        builder.startObject("properties");
        builder.startObject("field").field("type", "keyword").endObject();
        builder.endObject().endObject().endObject();

        DocumentMapper mapper = createDocumentMapper(builder);
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "value")));
        // field defined as runtime field as well as under properties: no dynamic updates, the field gets indexed
        assertNull(doc.dynamicMappingsUpdate());
        assertNotNull(doc.rootDoc().getField("field"));
    }

    public void testParseWithRuntimeFieldDottedNameDisabledObject() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc");
        builder.startObject("runtime");
        builder.startObject("path1.path2.path3.field").field("type", "keyword").endObject();
        builder.endObject();
        builder.startObject("properties");
        builder.startObject("path1").field("type", "object").field("enabled", false).endObject();
        builder.endObject().endObject().endObject();
        MapperService mapperService = createMapperService(builder);
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> {
            b.startObject("path1").startObject("path2").startObject("path3");
            b.field("field", "value");
            b.endObject().endObject().endObject();
        }));
        assertNull(doc.dynamicMappingsUpdate());
        assertNull(doc.rootDoc().getField("path1.path2.path3.field"));
    }

    public void testParseWithShadowedSubField() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc");
        builder.startObject("runtime");
        builder.startObject("field.keyword").field("type", "keyword").endObject();
        builder.endObject();
        builder.startObject("properties");
        builder.startObject("field").field("type", "text");
        builder.startObject("fields").startObject("keyword").field("type", "keyword").endObject().endObject();
        builder.endObject().endObject().endObject().endObject();

        DocumentMapper mapper = createDocumentMapper(builder);
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "value")));
        // field defined as runtime field as well as under properties: no dynamic updates, the field gets indexed
        assertNull(doc.dynamicMappingsUpdate());
        assertNotNull(doc.rootDoc().getField("field"));
        assertNotNull(doc.rootDoc().getField("field.keyword"));
    }

    public void testParseWithShadowedMultiField() throws Exception {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc");
        builder.startObject("runtime");
        builder.startObject("field").field("type", "keyword").endObject();
        builder.endObject();
        builder.startObject("properties");
        builder.startObject("field").field("type", "text");
        builder.startObject("fields").startObject("keyword").field("type", "keyword").endObject().endObject();
        builder.endObject().endObject().endObject().endObject();

        DocumentMapper mapper = createDocumentMapper(builder);
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "value")));
        // field defined as runtime field as well as under properties: no dynamic updates, the field gets indexed
        assertNull(doc.dynamicMappingsUpdate());
        assertNotNull(doc.rootDoc().getField("field"));
        assertNotNull(doc.rootDoc().getField("field.keyword"));
    }

    public void testParseWithShadowedNestedField() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("dynamic", "true");
            b.startObject("runtime");
            {
                b.startObject("child.name").field("type", "keyword").endObject();
            }
            b.endObject();
            b.startObject("properties");
            {
                b.startObject("child");
                {
                    b.field("type", "nested");
                }
                b.endObject();
            }
            b.endObject();
        }));

        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("name", "alice");
            b.field("age", 42);
            b.startArray("child");
            {
                b.startObject().field("name", "bob").field("age", 12).endObject();
                b.startObject().field("name", "charlie").field("age", 10).endObject();
            }
            b.endArray();
        }));
        assertEquals(3, doc.docs().size());
        assertEquals("alice", doc.rootDoc().getField("name").stringValue());
        assertNull(doc.docs().get(0).getField("child.name"));   // shadowed by the runtime field
        assertEquals(12L, doc.docs().get(0).getField("child.age").numericValue());
        assertNull(doc.docs().get(1).getField("child.name"));
        assertEquals(10L, doc.docs().get(1).getField("child.age").numericValue());
    }

    public void testRuntimeFieldAndArrayChildren() throws IOException {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("dynamic", "true");
            b.startObject("runtime");
            {
                b.startObject("object").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        {
            ParsedDocument doc = mapper.parse(source(b -> {
                b.startObject("object");
                b.array("array", 1, 2, 3);
                b.field("foo", "bar");
                b.endObject();
            }));
            assertNotNull(doc.rootDoc().getField("object.foo"));
            assertNotNull(doc.rootDoc().getField("object.array"));
        }

        {
            ParsedDocument doc = mapper.parse(source(b -> {
                b.startArray("object");
                {
                    b.startObject().array("array", 1, 2, 3).endObject();
                    b.startObject().field("foo", "bar").endObject();
                }
                b.endArray();
            }));
            assertNotNull(doc.rootDoc().getField("object.foo"));
            assertNotNull(doc.rootDoc().getField("object.array"));
        }
    }

    public void testRuntimeFieldDoesNotShadowObjectChildren() throws IOException {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("dynamic", "true");
            b.startObject("runtime");
            {
                b.startObject("location").field("type", "keyword").endObject();
                b.startObject("country").field("type", "keyword").endObject();
            }
            b.endObject();
            b.startObject("properties");
            {
                b.startObject("timestamp").field("type", "date").endObject();
                b.startObject("concrete").field("type", "keyword").endObject();
            }
            b.endObject();
        }));

        {
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("timestamp", "1998-04-30T14:30:17-05:00");
                b.startObject("location");
                {
                    b.field("lat", 13.5);
                    b.field("lon", 34.89);
                }
                b.endObject();
                b.field("country", "de");
                b.field("concrete", "foo");
            }));

            assertNotNull(doc.rootDoc().getField("timestamp"));
            assertNotNull(doc.rootDoc().getField("_source"));
            assertNotNull(doc.rootDoc().getField("location.lat"));
            assertNotNull(doc.rootDoc().getField("location.lon"));
            assertNotNull(doc.rootDoc().getField("concrete"));
            assertNull(doc.rootDoc().getField("country"));
        }

        {
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("timestamp", "1998-04-30T14:30:17-05:00");
                b.startArray("location");
                {
                    b.startObject().field("lat", 13.5).field("lon", 34.89).endObject();
                    b.startObject().field("lat", 14.5).field("lon", 89.33).endObject();
                }
                b.endArray();
                b.field("country", "de");
                b.field("concrete", "foo");
            }));

            assertNotNull(doc.rootDoc().getField("timestamp"));
            assertNotNull(doc.rootDoc().getField("_source"));
            assertThat(doc.rootDoc().getFields("location.lat"), hasSize(2));
            assertThat(doc.rootDoc().getFields("location.lon"), hasSize(2));
            assertNotNull(doc.rootDoc().getField("concrete"));
            assertNull(doc.rootDoc().getField("country"));
        }

        {
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("timestamp", "1998-04-30T14:30:17-05:00");
                b.startObject("location");
                {
                    b.array("lat", 13.5, 14.5);
                    b.array("lon", 34.89, 89.33);
                }
                b.endObject();
                b.field("country", "de");
                b.field("concrete", "foo");
            }));

            assertNotNull(doc.rootDoc().getField("timestamp"));
            assertNotNull(doc.rootDoc().getField("_source"));
            assertThat(doc.rootDoc().getFields("location.lat"), hasSize(2));
            assertThat(doc.rootDoc().getFields("location.lon"), hasSize(2));
            assertNotNull(doc.rootDoc().getField("concrete"));
            assertNull(doc.rootDoc().getField("country"));
        }

    }

    public void testFieldDisabled() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("foo").field("enabled", false).endObject();
            b.startObject("bar").field("type", "integer").endObject();
        }));

        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("foo", "1234");
            b.field("bar", 10);
        }));
        assertNull(doc.rootDoc().getField("foo"));
        assertNotNull(doc.rootDoc().getField("bar"));
        assertNotNull(doc.rootDoc().getField(IdFieldMapper.NAME));
    }

    public void testDotsWithFieldDisabled() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("enabled", false)));
        {
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("field.bar", "string value");
                b.field("blub", 222);
            }));
            assertNull(doc.rootDoc().getField("field"));
            assertNull(doc.rootDoc().getField("bar"));
            assertNull(doc.rootDoc().getField("field.bar"));
            assertNotNull(doc.rootDoc().getField("blub"));
        }
        {
            ParsedDocument doc = mapper.parse(source(b -> b.field("field.bar", 111)));
            assertNull(doc.rootDoc().getField("field"));
            assertNull(doc.rootDoc().getField("bar"));
            assertNull(doc.rootDoc().getField("field.bar"));
        }
        {
            ParsedDocument doc = mapper.parse(source(b -> b.field("field.bar", new int[] { 1, 2, 3 })));
            assertNull(doc.rootDoc().getField("field"));
            assertNull(doc.rootDoc().getField("bar"));
            assertNull(doc.rootDoc().getField("field.bar"));
        }
        {
            ParsedDocument doc = mapper.parse(source(b -> b.field("field.bar", Collections.singletonMap("key", "value"))));
            assertNull(doc.rootDoc().getField("field"));
            assertNull(doc.rootDoc().getField("bar"));
            assertNull(doc.rootDoc().getField("field.bar"));
        }
    }

    public void testDotsWithExistingMapper() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("foo");
            {
                b.startObject("properties");
                {
                    b.startObject("bar");
                    {
                        b.startObject("properties");
                        {
                            b.startObject("baz").field("type", "integer").endObject();
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));

        ParsedDocument doc = mapper.parse(source(b -> {
            b.field("foo.bar.baz", 123);
            b.startObject("foo");
            {
                b.field("bar.baz", 456);
            }
            b.endObject();
            b.startObject("foo.bar");
            {
                b.field("baz", 789);
            }
            b.endObject();
        }));
        assertNull(doc.dynamicMappingsUpdate()); // no update!

        List<IndexableField> fields = doc.rootDoc().getFields("foo.bar.baz");
        assertEquals(3, fields.size());
        assertEquals("IntField <foo.bar.baz:123>", fields.get(0).toString());
        assertEquals("IntField <foo.bar.baz:456>", fields.get(1).toString());
        assertEquals("IntField <foo.bar.baz:789>", fields.get(2).toString());
    }

    public void testDotsWithExistingNestedMapper() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "nested");
            b.startObject("properties");
            {
                b.startObject("bar").field("type", "integer").endObject();
            }
            b.endObject();
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field.bar", 123)));
        assertEquals(123, doc.docs().get(0).getNumericValue("field.bar"));
    }

    public void testUnexpectedFieldMappingType() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("foo").field("type", "long").endObject();
            b.startObject("bar").field("type", "boolean").endObject();
        }));
        {
            DocumentParsingException exception = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(b -> b.field("foo", true)))
            );
            assertThat(exception.getMessage(), containsString("failed to parse field [foo] of type [long] in document with id '1'"));
        }
        {
            DocumentParsingException exception = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(b -> b.field("bar", "bar")))
            );
            assertThat(exception.getMessage(), containsString("failed to parse field [bar] of type [boolean] in document with id '1'"));
        }
    }

    public void testDotsWithDynamicNestedMapper() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("objects_as_nested");
                    {
                        b.field("match_mapping_type", "object");
                        b.startObject("mapping").field("type", "nested").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("foo.bar", 42)));
        assertEquals(42L, doc.docs().get(0).getNumericValue("foo.bar"));
    }

    public void testNestedHaveIdAndTypeFields() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("foo");
            {
                b.field("type", "nested");
                b.startObject("properties");
                {
                    b.startObject("bar").field("type", "keyword").endObject();
                }
                b.endObject();
            }
            b.endObject();
            b.startObject("baz").field("type", "keyword").endObject();
        }));

        // Verify in the case where only a single type is allowed that the _id field is added to nested documents:
        ParsedDocument result = mapper.parse(source(b -> {
            b.startArray("foo");
            {
                b.startObject().field("bar", "value1").endObject();
            }
            b.endArray();
            b.field("baz", "value2");
        }));
        assertEquals(2, result.docs().size());
        // Nested document:
        assertNotNull(result.docs().get(0).getField(IdFieldMapper.NAME));
        assertEquals(Uid.encodeId("1"), result.docs().get(0).getField(IdFieldMapper.NAME).binaryValue());
        assertEquals(StringField.TYPE_NOT_STORED, result.docs().get(0).getField(IdFieldMapper.NAME).fieldType());
        assertNotNull(result.docs().get(0).getField(NestedPathFieldMapper.NAME));
        assertEquals("foo", result.docs().get(0).getField(NestedPathFieldMapper.NAME).stringValue());
        assertEquals("value1", result.docs().get(0).getField("foo.bar").binaryValue().utf8ToString());
        // Root document:
        assertNotNull(result.docs().get(1).getField(IdFieldMapper.NAME));
        assertEquals(Uid.encodeId("1"), result.docs().get(1).getField(IdFieldMapper.NAME).binaryValue());
        assertEquals(StringField.TYPE_STORED, result.docs().get(1).getField(IdFieldMapper.NAME).fieldType());
        assertNull(result.docs().get(1).getField(NestedPathFieldMapper.NAME));
        assertEquals("value2", result.docs().get(1).getField("baz").binaryValue().utf8ToString());
    }

    public void testPropagateDynamicWithExistingMapper() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("dynamic", false);
            b.startObject("properties");
            {
                b.startObject("foo");
                {
                    b.field("type", "object");
                    b.field("dynamic", true);
                    b.startObject("properties").endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("foo").field("bar", "something").endObject()));
        assertNotNull(doc.dynamicMappingsUpdate());
        assertNotNull(doc.rootDoc().getField("foo.bar"));
    }

    public void testPropagateDynamicWithDynamicMapper() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("dynamic", false);
            b.startObject("properties");
            {
                b.startObject("foo");
                {
                    b.field("type", "object");
                    b.field("dynamic", true);
                    b.startObject("properties").endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument doc = mapper.parse(source(b -> {
            b.startObject("foo");
            {
                b.startObject("bar").field("baz", "something").endObject();
            }
            b.endObject();
        }));
        assertNotNull(doc.dynamicMappingsUpdate());
        assertNotNull(doc.rootDoc().getField("foo.bar.baz"));
    }

    public void testPropagateDynamicRuntimeWithDynamicMapper() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("dynamic", false);
            b.startObject("properties");
            {
                b.startObject("foo");
                {
                    b.field("type", "object");
                    b.field("dynamic", "runtime");
                    b.startObject("properties").endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument doc = mapper.parse(source(b -> {
            b.startObject("foo");
            {
                b.field("baz", "test");
                b.startObject("bar").field("baz", "something").endObject();
            }
            b.endObject();
        }));
        assertNull(doc.rootDoc().getField("foo.bar.baz"));
        assertEquals(
            """
                {"_doc":{"dynamic":"false","runtime":{"foo.bar.baz":{"type":"keyword"},"foo.baz":{"type":"keyword"}}}}""",
            doc.dynamicMappingsUpdate().string()
        );
    }

    public void testDynamicRootFallback() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("dynamic", false);
            b.startObject("properties");
            {
                b.startObject("foo");
                {
                    b.field("type", "object");
                    b.startObject("properties").endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("foo").field("bar", "something").endObject()));
        assertNull(doc.dynamicMappingsUpdate());
        assertNull(doc.rootDoc().getField("foo.bar"));
    }

    DocumentMapper createDummyMapping() throws Exception {
        return createMapperService().documentMapper();
    }

    MapperService createMapperService() throws Exception {
        return createMapperService(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("test");
                    {
                        b.field("match", "runtime*");
                        b.startObject("runtime").field("type", "keyword").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
            b.startObject("properties");
            b.startObject("y").field("type", "object").endObject();
            b.startObject("x");
            {
                b.startObject("properties");
                {
                    b.startObject("subx");
                    {
                        b.field("type", "object");
                        b.startObject("properties");
                        {
                            b.startObject("subsubx").field("type", "object").endObject();
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
            b.endObject();
        }));
    }

    public void testEmptyMappingUpdate() throws Exception {
        DocumentMapper docMapper = createDummyMapping();
        ParsedDocument doc = docMapper.parse(source(b -> {}));
        assertNull(doc.dynamicMappingsUpdate());
    }

    public void testSingleMappingUpdate() throws Exception {
        DocumentMapper docMapper = createDummyMapping();
        ParsedDocument doc = docMapper.parse(source(b -> b.field("foo", 10)));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        assertNotNull(mapping.getRoot().getMapper("foo"));
    }

    public void testSingleRuntimeFieldMappingUpdate() throws Exception {
        DocumentMapper docMapper = createDummyMapping();
        ParsedDocument doc = docMapper.parse(source(b -> b.field("runtime-field", "10")));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        assertNull(mapping.getRoot().getMapper("runtime-field"));
        assertNotNull(mapping.getRoot().getRuntimeField("runtime-field"));
    }

    public void testSubfieldMappingUpdate() throws Exception {
        DocumentMapper docMapper = createDummyMapping();
        ParsedDocument doc = docMapper.parse(source(b -> b.field("x.foo", 10)));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        Mapper xMapper = mapping.getRoot().getMapper("x");
        assertNotNull(xMapper);
        assertTrue(xMapper instanceof ObjectMapper);
        assertNotNull(((ObjectMapper) xMapper).getMapper("foo"));
        assertNull(((ObjectMapper) xMapper).getMapper("subx"));
    }

    public void testRuntimeSubfieldMappingUpdate() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "runtime")));
        ParsedDocument doc = docMapper.parse(source(b -> b.field("runtime.foo", 10)));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        Mapper xMapper = mapping.getRoot().getMapper("runtime");
        assertNull(xMapper);
        assertNotNull(mapping.getRoot().getRuntimeField("runtime.foo"));
    }

    public void testMultipleSubfieldMappingUpdate() throws Exception {
        DocumentMapper docMapper = createDummyMapping();
        ParsedDocument doc = docMapper.parse(source(b -> {
            b.field("x.foo", 10);
            b.field("x.bar", 20);
        }));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        Mapper xMapper = mapping.getRoot().getMapper("x");
        assertNotNull(xMapper);
        assertTrue(xMapper instanceof ObjectMapper);
        assertNotNull(((ObjectMapper) xMapper).getMapper("foo"));
        assertNotNull(((ObjectMapper) xMapper).getMapper("bar"));
        assertNull(((ObjectMapper) xMapper).getMapper("subx"));
    }

    public void testDeepSubfieldMappingUpdate() throws Exception {
        DocumentMapper docMapper = createDummyMapping();
        ParsedDocument doc = docMapper.parse(source(b -> b.field("x.subx.foo", 10)));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        Mapper xMapper = mapping.getRoot().getMapper("x");
        assertNotNull(xMapper);
        assertTrue(xMapper instanceof ObjectMapper);
        Mapper subxMapper = ((ObjectMapper) xMapper).getMapper("subx");
        assertTrue(subxMapper instanceof ObjectMapper);
        assertNotNull(((ObjectMapper) subxMapper).getMapper("foo"));
        assertNull(((ObjectMapper) subxMapper).getMapper("subsubx"));
    }

    public void testDeepSubfieldAfterSubfieldMappingUpdate() throws Exception {
        DocumentMapper docMapper = createDummyMapping();
        ParsedDocument doc = docMapper.parse(source(b -> {
            b.field("x.a", 10);
            b.field("x.subx.b", 10);
        }));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        Mapper xMapper = mapping.getRoot().getMapper("x");
        assertNotNull(xMapper);
        assertTrue(xMapper instanceof ObjectMapper);
        assertNotNull(((ObjectMapper) xMapper).getMapper("a"));
        Mapper subxMapper = ((ObjectMapper) xMapper).getMapper("subx");
        assertTrue(subxMapper instanceof ObjectMapper);
        assertNotNull(((ObjectMapper) subxMapper).getMapper("b"));
    }

    public void testObjectMappingUpdate() throws Exception {
        MapperService mapperService = createMapperService();
        DocumentMapper docMapper = mapperService.documentMapper();
        ParsedDocument doc = docMapper.parse(source(b -> {
            b.startObject("foo");
            b.startObject("bar");
            b.field("baz", 10);
            b.endObject();
            b.field("field", 10);
            b.endObject();
        }));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        Mapper fooMapper = mapping.getRoot().getMapper("foo");
        assertNotNull(fooMapper);
        assertTrue(fooMapper instanceof ObjectMapper);
        assertNotNull(((ObjectMapper) fooMapper).getMapper("field"));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertTrue(barMapper instanceof ObjectMapper);
        assertNotNull(((ObjectMapper) barMapper).getMapper("baz"));
    }

    public void testEmptyObjectGetsMapped() throws Exception {
        MapperService mapperService = createMapperService();
        DocumentMapper docMapper = mapperService.documentMapper();
        ParsedDocument doc = docMapper.parse(source(b -> {
            b.startObject("foo");
            b.endObject();
        }));
        Mapping mapping = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mapping);
        Mapper foo = mapping.getRoot().getMapper("foo");
        assertThat(foo, instanceOf(ObjectMapper.class));
        assertEquals(0, ((ObjectMapper) foo).mappers.size());
    }

    public void testDynamicGeoPointArrayWithTemplate() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("georule");
                    {
                        b.field("match", "foo*");
                        b.startObject("mapping");
                        {
                            b.field("type", "geo_point");
                            b.field("doc_values", false);
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source(b -> {
            b.startArray("foo");
            {
                b.startArray().value(0).value(0).endArray();
                b.startArray().value(1).value(1).endArray();
            }
            b.endArray();
        }));
        assertEquals(2, doc.rootDoc().getFields("foo").size());
    }

    public void testDynamicLongArrayWithTemplate() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("georule");
                    {
                        b.field("match", "foo*");
                        b.startObject("mapping").field("type", "long").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo").value(0).value(1).endArray()));
        assertEquals(2, doc.rootDoc().getFields("foo").size());
    }

    public void testDynamicLongArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {}));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo").value(0).value(1).endArray()));
        assertEquals(2, doc.rootDoc().getFields("foo").size());
    }

    public void testDynamicFalseLongArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "false")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo").value(0).value(1).endArray()));
        assertEquals(0, doc.rootDoc().getFields("foo").size());
    }

    public void testDynamicStrictLongArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "strict")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startArray("foo").value(0).value(1).endArray()))
        );
        assertThat(
            exception.getMessage(),
            containsString("mapping set to strict, dynamic introduction of [foo] within [_doc] is not allowed")
        );
    }

    public void testDynamicRuntimeLongArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "runtime")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo").value(0).value(1).endArray()));
        assertEquals(0, doc.rootDoc().getFields("foo").size());
        RuntimeField foo = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getRuntimeField("foo");
        assertEquals("""
            {"foo":{"type":"long"}}""", Strings.toString(foo));
    }

    public void testDynamicRuntimeDoubleArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "runtime")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo").value(0.25).value(1.43).endArray()));
        assertEquals(0, doc.rootDoc().getFields("foo").size());
        RuntimeField foo = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getRuntimeField("foo");
        assertEquals("""
            {"foo":{"type":"double"}}""", Strings.toString(foo));
    }

    public void testDynamicRuntimeStringArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "runtime")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo").value("test1").value("test2").endArray()));
        assertEquals(0, doc.rootDoc().getFields("foo").size());
        RuntimeField foo = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getRuntimeField("foo");
        assertEquals("""
            {"foo":{"type":"keyword"}}""", Strings.toString(foo));
    }

    public void testDynamicRuntimeBooleanArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "runtime")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo").value(true).value(false).endArray()));
        assertEquals(0, doc.rootDoc().getFields("foo").size());
        RuntimeField foo = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getRuntimeField("foo");
        assertEquals("""
            {"foo":{"type":"boolean"}}""", Strings.toString(foo));
    }

    public void testDynamicRuntimeDateArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "runtime")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo").value("2020-12-15").value("2020-12-09").endArray()));
        assertEquals(0, doc.rootDoc().getFields("foo").size());
        RuntimeField foo = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getRuntimeField("foo");
        assertEquals("""
            {"foo":{"type":"date"}}""", Strings.toString(foo));
    }

    public void testMappedGeoPointArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", "geo_point");
            b.field("doc_values", false);
        }));
        ParsedDocument doc = mapper.parse(source(b -> {
            b.startArray("field");
            {
                b.startArray().value(0).value(0).endArray();
                b.startArray().value(1).value(1).endArray();
            }
            b.endArray();
        }));
        assertEquals(2, doc.rootDoc().getFields("field").size());
    }

    public void testMappedLongArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "long")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("field").value(0).value(1).endArray()));
        assertEquals(2, doc.rootDoc().getFields("field").size());
    }

    public void testDynamicObjectWithTemplate() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("georule");
                    {
                        b.field("match", "foo*");
                        b.startObject("mapping");
                        {
                            b.field("type", "object");
                            b.startObject("properties");
                            {
                                b.startObject("bar").field("type", "keyword").endObject();
                            }
                            b.endObject();
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.startObject("foo").field("bar", "baz").endObject()));
        assertEquals(1, doc.rootDoc().getFields("foo.bar").size());
    }

    public void testDynamicFalseObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "false")));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("foo").field("bar", "baz").endObject()));
        assertEquals(0, doc.rootDoc().getFields("foo.bar").size());
    }

    public void testDynamicStrictObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "strict")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startObject("foo").field("bar", "baz").endObject()))
        );
        assertThat(
            exception.getMessage(),
            containsString("mapping set to strict, dynamic introduction of [foo] within [_doc] is not allowed")
        );
    }

    public void testDynamicFalseValue() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "false")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("bar", "baz")));
        assertEquals(0, doc.rootDoc().getFields("bar").size());
    }

    public void testDynamicStrictValue() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "strict")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("bar", "baz")))
        );
        assertThat(
            exception.getMessage(),
            containsString("mapping set to strict, dynamic introduction of [bar] within [_doc] is not allowed")
        );
    }

    public void testDynamicFalseNull() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "false")));
        ParsedDocument doc = mapper.parse(source(b -> b.nullField("bar")));
        assertEquals(0, doc.rootDoc().getFields("bar").size());
    }

    // In columnar indices created before dynamic:false was ignored, unmapped fields with dynamic:false must be dropped entirely
    // rather than stored in _ignored_source (documented data loss, not a bug).
    public void testColumnarDynamicFalseValueDropped() throws Exception {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            BEFORE_COLUMNAR_IGNORES_DYNAMIC_FALSE,
            topMapping(b -> b.field("dynamic", "false"))
        );
        ParsedDocument doc = mapper.parse(source(b -> b.field("unmapped_field", "some_value")));
        assertEquals(0, doc.rootDoc().getFields("unmapped_field").size());
        assertNull(
            "unmapped dynamic:false leaf must not be stored in _ignored_source in columnar mode",
            doc.rootDoc().getField(IgnoredSourceFieldMapper.NAME)
        );
    }

    public void testColumnarDynamicFalseObjectDropped() throws Exception {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            BEFORE_COLUMNAR_IGNORES_DYNAMIC_FALSE,
            topMapping(b -> b.field("dynamic", "false"))
        );
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("unmapped_obj").field("key", "value").endObject()));
        assertEquals(0, doc.rootDoc().getFields("unmapped_obj.key").size());
        assertNull(
            "unmapped dynamic:false object must not be stored in _ignored_source in columnar mode",
            doc.rootDoc().getField(IgnoredSourceFieldMapper.NAME)
        );
    }

    public void testColumnarDynamicFalseArrayDropped() throws Exception {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            BEFORE_COLUMNAR_IGNORES_DYNAMIC_FALSE,
            topMapping(b -> b.field("dynamic", "false"))
        );
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("unmapped_arr").value(1).value(2).endArray()));
        assertEquals(0, doc.rootDoc().getFields("unmapped_arr").size());
        assertNull(
            "unmapped dynamic:false array must not be stored in _ignored_source in columnar mode",
            doc.rootDoc().getField(IgnoredSourceFieldMapper.NAME)
        );
    }

    /**
     * Strict columnar indices created since {@link IndexVersions#COLUMNAR_IGNORES_DYNAMIC_FALSE} ignore {@code dynamic: false}, so an
     * object setting it inherits its parent's setting.
     */
    public void testColumnarDynamicFalseInheritsParentDynamic() throws Exception {
        IndexMode indexMode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        String object = "object_" + randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        String field = "field_" + randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        String value = randomAlphaOfLength(10);
        boolean strictRoot = randomBoolean();
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
        DocumentMapper mapper = createMapperService(settings, topMapping(b -> {
            if (strictRoot) {
                b.field("dynamic", "strict");
            }
            b.startObject("properties");
            // LOGSDB_COLUMNAR is a data-stream mode that requires @timestamp to be mapped.
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(object).field("dynamic", false);
            b.startObject("properties").startObject("host").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.endObject();
        })).documentMapper();
        assertWarnings(RootObjectMapperTests.dynamicFalseIgnoredWarning(object));

        SourceToParse source = columnarSource(b -> b.startObject(object).field(field, value).endObject());
        if (strictRoot) {
            StrictDynamicMappingException e = expectThrows(StrictDynamicMappingException.class, () -> mapper.parse(source));
            assertThat(e.getMessage(), containsString("[" + object + "." + field + "]"));
        } else {
            assertFalse(mapper.parse(source).rootDoc().getFields(object + "." + field).isEmpty());
        }
    }

    // Per-prefix dynamic resolution in strict columnar mode.

    private DocumentMapper createColumnarMapperWithPrefixDynamic(
        IndexMode indexMode,
        String prefix,
        String prefixDynamic,
        String leafField,
        String leafType
    ) throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
        // dynamic: false is only honored on indices created before it was ignored
        IndexVersion version = prefixDynamic.equals("false") ? BEFORE_COLUMNAR_IGNORES_DYNAMIC_FALSE : IndexVersion.current();
        return createMapperService(version, settings, mapping(b -> {
            // LOGSDB_COLUMNAR is a data-stream mode that requires @timestamp to be mapped.
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(prefix);
            {
                b.field("dynamic", prefixDynamic);
                b.startObject("properties");
                b.startObject(leafField).field("type", leafType).endObject();
                b.endObject();
            }
            b.endObject();
        })).documentMapper();
    }

    /**
     * Builds a {@link SourceToParse} that always includes {@code @timestamp} so the document is valid
     * for data-stream index modes (e.g. {@code LOGSDB_COLUMNAR}) as well as plain columnar modes.
     */
    private SourceToParse columnarSource(CheckedConsumer<XContentBuilder, IOException> build) throws IOException {
        return source(b -> {
            b.field("@timestamp", "2021-04-28T00:01:00Z");
            build.accept(b);
        });
    }

    private DocumentMapper createColumnarMapperWithFullFieldLimit(IndexMode indexMode, Boolean ignoreDynamicBeyondLimit)
        throws IOException {
        return createColumnarMapperWithFullFieldLimit(IndexVersion.current(), indexMode, ignoreDynamicBeyondLimit);
    }

    private DocumentMapper createColumnarMapperWithFullFieldLimit(
        IndexVersion indexVersion,
        IndexMode indexMode,
        Boolean ignoreDynamicBeyondLimit
    ) throws IOException {
        Settings.Builder settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), indexMode.getName())
            .put("index.mapping.total_fields.limit", 2);
        if (ignoreDynamicBeyondLimit != null) {
            settings.put("index.mapping.total_fields.ignore_dynamic_beyond_limit", ignoreDynamicBeyondLimit);
        }
        return createMapperService(indexVersion, settings.build(), mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("known").field("type", "keyword").endObject();
        })).documentMapper();
    }

    private static List<String> ignoredFieldNames(ParsedDocument doc) {
        return doc.rootDoc()
            .getFields(IgnoredFieldMapper.NAME)
            .stream()
            .filter(f -> f.stringValue() != null)
            .map(IndexableField::stringValue)
            .toList();
    }

    public void testColumnarDynamicFieldBeyondLimitIsIgnoredOnOldVersion() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper mapper = createColumnarMapperWithFullFieldLimit(BEFORE_COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT, indexMode, true);
            ParsedDocument doc = mapper.parse(columnarSource(b -> b.field("known", "value").field("beyond_limit", 42)));
            assertFalse("mapped field must still be indexed", doc.rootDoc().getFields("known").isEmpty());
            assertTrue("field beyond the limit must not be indexed", doc.rootDoc().getFields("beyond_limit").isEmpty());
            assertNull("field beyond the limit must not be mapped", doc.dynamicMappingsUpdate());
            assertNull("columnar modes must not keep the value in _ignored_source", doc.rootDoc().getField(IgnoredSourceFieldMapper.NAME));
            assertThat(ignoredFieldNames(doc), containsInAnyOrder("beyond_limit"));
        }
    }

    public void testColumnarDynamicObjectsAndArraysBeyondLimitAreIgnoredOnOldVersion() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper mapper = createColumnarMapperWithFullFieldLimit(BEFORE_COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT, indexMode, true);
            ParsedDocument doc = mapper.parse(columnarSource(b -> {
                b.field("known", "value");
                b.startObject("obj").field("a", 1).field("b", 2).endObject();
                b.array("arr", 1, 2, 3);
                b.startArray("obj_arr").startObject().field("c", 1).endObject().endArray();
            }));
            assertFalse("mapped field must still be indexed", doc.rootDoc().getFields("known").isEmpty());
            assertNull("fields beyond the limit must not be mapped", doc.dynamicMappingsUpdate());
            assertNull("columnar modes must not keep the value in _ignored_source", doc.rootDoc().getField(IgnoredSourceFieldMapper.NAME));
            assertThat(ignoredFieldNames(doc), containsInAnyOrder("obj.a", "obj.b", "arr", "obj_arr", "obj_arr.c"));
        }
    }

    public void testLogsdbColumnarIgnoresDynamicFieldBeyondLimitByDefaultOnOldVersion() throws Exception {
        DocumentMapper mapper = createColumnarMapperWithFullFieldLimit(
            BEFORE_COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT,
            IndexMode.LOGSDB_COLUMNAR,
            null
        );
        ParsedDocument doc = mapper.parse(columnarSource(b -> b.field("known", "value").field("beyond_limit", 42)));
        assertTrue(doc.rootDoc().getFields("beyond_limit").isEmpty());
        assertThat(ignoredFieldNames(doc), containsInAnyOrder("beyond_limit"));
    }

    public void testColumnarDynamicFieldBeyondLimitIsRejectedWithoutIgnoreSetting() throws Exception {
        List<DocumentMapper> mappers = List.of(
            createColumnarMapperWithFullFieldLimit(IndexMode.COLUMNAR, null),
            createColumnarMapperWithFullFieldLimit(IndexMode.COLUMNAR, false),
            createColumnarMapperWithFullFieldLimit(IndexMode.LOGSDB_COLUMNAR, null),
            createColumnarMapperWithFullFieldLimit(IndexMode.LOGSDB_COLUMNAR, false)
        );
        for (DocumentMapper mapper : mappers) {
            DocumentParsingException e = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(columnarSource(b -> b.field("known", "value").field("beyond_limit", 42)))
            );
            assertThat(e.getMessage(), containsString("Limit of total fields [2] has been exceeded"));
        }
    }

    public void testColumnarDynamicFieldBeyondLimitIsRejectedWhenIgnoreSettingIsTrue() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper mapper = createColumnarMapperWithFullFieldLimit(indexMode, true);
            DocumentParsingException e = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(columnarSource(b -> b.field("known", "value").field("beyond_limit", 42)))
            );
            assertThat(e.getMessage(), containsString("Limit of total fields [2] has been exceeded"));
        }
    }

    public void testColumnarPerPrefixDynamicFalseDropsLeafDottedNotation() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper mapper = createColumnarMapperWithPrefixDynamic(indexMode, "attributes", "false", "host", "keyword");
            // dotted-notation unmapped field under attributes.* prefix
            ParsedDocument doc = mapper.parse(columnarSource(b -> b.field("attributes.unknown", "value")));
            assertTrue(doc.rootDoc().getFields("attributes.unknown").isEmpty());
            assertNull(
                "prefix dynamic:false must drop the field (not store to _ignored_source)",
                doc.rootDoc().getField(IgnoredSourceFieldMapper.NAME)
            );
        }
    }

    public void testColumnarPerPrefixDynamicFalseDropsLeafObjectNotation() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper mapper = createColumnarMapperWithPrefixDynamic(indexMode, "attributes", "false", "host", "keyword");
            // object-notation unmapped field under attributes.* prefix
            ParsedDocument doc = mapper.parse(columnarSource(b -> b.startObject("attributes").field("unknown", "value").endObject()));
            assertTrue(doc.rootDoc().getFields("attributes.unknown").isEmpty());
            assertNull(
                "prefix dynamic:false must drop the field (not store to _ignored_source)",
                doc.rootDoc().getField(IgnoredSourceFieldMapper.NAME)
            );
        }
    }

    public void testColumnarPerPrefixDynamicFalseDoesNotDropMappedField() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper mapper = createColumnarMapperWithPrefixDynamic(indexMode, "attributes", "false", "host", "keyword");
            // Mapped field under the prefix must still be indexed
            ParsedDocument doc = mapper.parse(columnarSource(b -> b.field("attributes.host", "myhost")));
            assertFalse(doc.rootDoc().getFields("attributes.host").isEmpty());
        }
    }

    public void testColumnarPerPrefixDynamicStrictThrowsDottedNotation() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper mapper = createColumnarMapperWithPrefixDynamic(indexMode, "resource", "strict", "service", "keyword");
            StrictDynamicMappingException e = expectThrows(
                StrictDynamicMappingException.class,
                () -> mapper.parse(columnarSource(b -> b.field("resource.unknown", "value")))
            );
            assertThat(e.getMessage(), containsString("[resource.unknown]"));
        }
    }

    public void testColumnarPerPrefixDynamicStrictThrowsObjectNotation() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            DocumentMapper mapper = createColumnarMapperWithPrefixDynamic(indexMode, "resource", "strict", "service", "keyword");
            StrictDynamicMappingException e = expectThrows(
                StrictDynamicMappingException.class,
                () -> mapper.parse(columnarSource(b -> b.startObject("resource").field("unknown", "value").endObject()))
            );
            assertThat(e.getMessage(), containsString("[resource.unknown]"));
        }
    }

    public void testColumnarPerPrefixDynamicFallbackToRootDynamic() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            // Root dynamic=true, attributes dynamic=false; field under a different prefix should still be created
            DocumentMapper mapper = createColumnarMapperWithPrefixDynamic(indexMode, "attributes", "false", "host", "keyword");
            ParsedDocument doc = mapper.parse(columnarSource(b -> b.field("other.unmapped", 42)));
            // The field "other.unmapped" is under no registered prefix → root dynamic=true → field created
            assertFalse(
                "field outside any prefix should be created via root dynamic:true",
                doc.rootDoc().getFields("other.unmapped").isEmpty()
            );
        }
    }

    public void testColumnarPerPrefixDynamicLongestPrefixWins() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            // foo dynamic=false, foo.bar dynamic=true — longer prefix wins
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            DocumentMapper mapper = createMapperService(BEFORE_COLUMNAR_IGNORES_DYNAMIC_FALSE, settings, mapping(b -> {
                // LOGSDB_COLUMNAR is a data-stream mode that requires @timestamp to be mapped.
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("foo");
                {
                    b.field("dynamic", "false");
                    b.startObject("properties");
                    b.startObject("bar");
                    {
                        b.field("dynamic", "true");
                        b.startObject("properties");
                        b.startObject("x").field("type", "keyword").endObject();
                        b.endObject();
                    }
                    b.endObject();
                    b.endObject();
                }
                b.endObject();
            })).documentMapper();

            // foo.bar.unmapped → longest prefix foo.bar (true) → field created
            ParsedDocument doc1 = mapper.parse(columnarSource(b -> b.field("foo.bar.unmapped", "value")));
            assertFalse(doc1.rootDoc().getFields("foo.bar.unmapped").isEmpty());

            // foo.other → prefix foo (false) → dropped
            ParsedDocument doc2 = mapper.parse(columnarSource(b -> b.field("foo.other", "value")));
            assertTrue(doc2.rootDoc().getFields("foo.other").isEmpty());
        }
    }

    public void testColumnarEnabledFalseNeverDropsDottedNotation() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            DocumentMapper mapper = createMapperService(settings, mapping(b -> {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("attributes");
                {
                    b.field("enabled", false);
                }
                b.endObject();
            })).documentMapper();

            // dotted-notation field under the disabled prefix must be dropped entirely
            ParsedDocument doc = mapper.parse(columnarSource(b -> b.field("attributes.host", "myhost")));
            assertFalse(doc.rootDoc().getFields("attributes.host").isEmpty());
            assertWarnings(
                String.format(
                    Locale.ROOT,
                    "[enabled: false] is not supported on object [attributes] in [%s] index mode and is ignored; the setting is removed"
                        + " from the mapping",
                    indexMode.getName().toLowerCase(Locale.ROOT)
                )
            );
        }
    }

    public void testColumnarEnabledFalseNeverDropsObjectNotation() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            DocumentMapper mapper = createMapperService(settings, mapping(b -> {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("attributes");
                {
                    b.field("enabled", false);
                }
                b.endObject();
            })).documentMapper();

            // object-notation field under the disabled prefix must be dropped entirely
            ParsedDocument doc = mapper.parse(
                columnarSource(b -> b.startObject("attributes").field("host", "myhost").field("region", "us-east").endObject())
            );
            assertFalse(doc.rootDoc().getFields("attributes.host").isEmpty());
            assertFalse(doc.rootDoc().getFields("attributes.region").isEmpty());
            assertWarnings(
                String.format(
                    Locale.ROOT,
                    "[enabled: false] is not supported on object [attributes] in [%s] index mode and is ignored; the setting is removed"
                        + " from the mapping",
                    indexMode.getName().toLowerCase(Locale.ROOT)
                )
            );
        }
    }

    public void testColumnarEnabledFalseNeverDropsAnySubfields() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            // Even with a declared host:keyword child, no leaf mapper is created and no field is indexed.
            DocumentMapper mapper = createMapperService(settings, mapping(b -> {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("attributes");
                {
                    b.field("enabled", false);
                    b.startObject("properties");
                    b.startObject("host").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            })).documentMapper();

            // Declared field under enabled:false must also be dropped — the entire subtree is disabled.
            ParsedDocument doc = mapper.parse(columnarSource(b -> b.field("attributes.host", "myhost")));
            assertFalse(
                "all fields under enabled:false aren't dropped, even explicitly mapped ones",
                doc.rootDoc().getFields("attributes.host").isEmpty()
            );
            assertWarnings(
                String.format(
                    Locale.ROOT,
                    "[enabled: false] is not supported on object [attributes] in [%s] index mode and is ignored; the setting is removed"
                        + " from the mapping",
                    indexMode.getName().toLowerCase(Locale.ROOT)
                )
            );
        }
    }

    public void testDynamicStrictNull() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "strict")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.nullField("bar")))
        );
        assertThat(
            exception.getMessage(),
            containsString("mapping set to strict, dynamic introduction of [bar] within [_doc] is not allowed")
        );
    }

    public void testMappedNullValue() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "long")));
        ParsedDocument doc = mapper.parse(source(b -> b.nullField("foo")));
        assertEquals(0, doc.rootDoc().getFields("foo").size());
    }

    public void testDynamicBigInteger() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("big-integer-to-keyword");
                    {
                        b.field("match", "big-*");
                        b.field("match_mapping_type", "long");
                        b.startObject("mapping").field("type", "keyword").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));
        BigInteger value = BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE);
        ParsedDocument doc = mapper.parse(source(b -> b.field("big-integer", value)));

        List<IndexableField> fields = doc.rootDoc().getFields("big-integer");
        assertEquals(1, fields.size());
        assertEquals(new BytesRef(value.toString()), fields.get(0).binaryValue());
    }

    public void testDynamicBigDecimal() throws Exception {

        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("big-decimal-to-scaled-float");
                    {
                        b.field("match", "big-*");
                        b.field("match_mapping_type", "double");
                        b.startObject("mapping").field("type", "keyword").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));
        BigDecimal value = BigDecimal.valueOf(Double.MAX_VALUE).add(BigDecimal.valueOf(10.1));
        ParsedDocument doc = mapper.parse(source(b -> b.field("big-decimal", value)));

        List<IndexableField> fields = doc.rootDoc().getFields("big-decimal");
        assertEquals(1, fields.size());
        assertEquals(new BytesRef(value.toString()), fields.get(0).binaryValue());
    }

    public void testDynamicDottedFieldNameLongArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo.bar.baz").value(0).value(1).endArray()));
        assertEquals(2, doc.rootDoc().getFields("foo.bar.baz").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("foo");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testDynamicDottedFieldNameLongArrayWithParentTemplate() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("georule");
                    {
                        b.field("match", "foo*");
                        b.startObject("mapping").field("type", "object").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo.bar.baz").value(0).value(1).endArray()));
        assertEquals(2, doc.rootDoc().getFields("foo.bar.baz").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("foo");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testWithDynamicTemplates() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("points");
                    {
                        b.field("match", "none"); // do not map anything
                        b.startObject("mapping");
                        {
                            b.field("type", "geo_point");
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        String field = randomFrom("loc", "foo.loc", "foo.bar.loc");

        ParsedDocument doc = mapper.parse(source("1", b -> b.field(field, "41.12,-71.34"), null, Map.of(field, "points")));
        List<IndexableField> fields = doc.rootDoc().getFields(field);
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType(), sameInstance(GeoPointFieldMapper.LatLonPointWithDocValues.TYPE));

        doc = mapper.parse(source("1", b -> b.field(field, new double[] { -71.34, 41.12 }), null, Map.of(field, "points")));
        fields = doc.rootDoc().getFields(field);
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType(), sameInstance(GeoPointFieldMapper.LatLonPointWithDocValues.TYPE));

        doc = mapper.parse(source("1", b -> {
            b.startObject(field);
            b.field("lat", "-71.34");
            b.field("lon", 41.12);
            b.endObject();
        }, null, Map.of(field, "points")));
        fields = doc.rootDoc().getFields(field);
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType(), sameInstance(GeoPointFieldMapper.LatLonPointWithDocValues.TYPE));
        doc = mapper.parse(source("1", b -> b.field(field, new String[] { "41.12,-71.34", "43,-72.34" }), null, Map.of(field, "points")));
        fields = doc.rootDoc().getFields(field);
        assertThat(fields, hasSize(2));
        assertThat(fields.get(0).fieldType(), sameInstance(GeoPointFieldMapper.LatLonPointWithDocValues.TYPE));
        assertThat(fields.get(1).fieldType(), sameInstance(GeoPointFieldMapper.LatLonPointWithDocValues.TYPE));

        doc = mapper.parse(source("1", b -> {
            b.startArray(field);
            b.startObject();
            b.field("lat", -71.34);
            b.field("lon", 41.12);
            b.endObject();

            b.startObject();
            b.field("lat", -71.34);
            b.field("lon", 41.12);
            b.endObject();
            b.endArray();
        }, null, Map.of(field, "points")));
        fields = doc.rootDoc().getFields(field);
        assertThat(fields, hasSize(2));
        assertThat(fields.get(0).fieldType(), sameInstance(GeoPointFieldMapper.LatLonPointWithDocValues.TYPE));
        assertThat(fields.get(1).fieldType(), sameInstance(GeoPointFieldMapper.LatLonPointWithDocValues.TYPE));

        doc = mapper.parse(source("1", b -> {
            b.startObject("address");
            b.field("home", "43,-72.34");
            b.endObject();
        }, null, Map.of("address.home", "points")));
        fields = doc.rootDoc().getFields("address.home");
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType(), sameInstance(GeoPointFieldMapper.LatLonPointWithDocValues.TYPE));
    }

    public void testWithDynamicTemplateParams() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("my_dynamic_template");
                    {
                        b.startObject("mapping");
                        {
                            b.field("type", "keyword");
                            b.startObject("meta");
                            {
                                b.field("unit", "{{unit}}");
                            }
                            b.endObject();
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source("1", b -> b.field("foo", "bar"), null, Map.of("foo", "my_dynamic_template")));
        Mapper fieldMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("foo");
        assertThat(fieldMapper, instanceOf(KeywordFieldMapper.class));
        assertThat(((KeywordFieldMapper) fieldMapper).fieldType().meta().get("unit"), equalTo(""));

        doc = mapper.parse(
            source("1", b -> b.field("foo", "bar"), null, Map.of("foo", "my_dynamic_template"), Map.of("foo", Map.of("unit", "By")))
        );
        fieldMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("foo");
        assertThat(fieldMapper, instanceOf(KeywordFieldMapper.class));
        assertThat(((KeywordFieldMapper) fieldMapper).fieldType().meta().get("unit"), equalTo("By"));
    }

    public void testDynamicTemplatesNotFound() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("booleans");
                    {
                        b.field("match", "none");
                        b.startObject("mapping");
                        {
                            b.field("type", "boolean");
                            b.field("store", false);
                            b.field("doc_values", false);
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));
        String field = randomFrom("foo", "foo.bar", "foo.bar.baz");
        ParsedDocument doc = mapper.parse(source("1", b -> b.field(field, "true"), null, Map.of(field, "booleans")));
        List<IndexableField> fields = doc.rootDoc().getFields(field);
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType(), sameInstance(StringField.TYPE_NOT_STORED));
        DocumentParsingException error = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source("1", b -> b.field(field, "hello"), null, Map.of(field, "foo_bar")))
        );
        assertThat(
            error.getMessage(),
            containsString("Can't find dynamic template for dynamic template name [foo_bar] of field [" + field + "]")
        );
    }

    public void testWrongTypeDynamicTemplate() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("booleans");
                    {
                        b.field("match", "none");
                        b.startObject("mapping");
                        {
                            b.field("type", "boolean");
                            b.field("store", false);
                            b.field("doc_values", false);
                        }
                        b.endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));
        String field = randomFrom("foo.bar", "foo.bar.baz");
        DocumentParsingException error = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source("1", b -> b.field(field, "true"), null, Map.of("foo", "booleans")))
        );
        assertThat(error.getMessage(), containsString("failed to parse field [foo] of type [boolean]"));

        ParsedDocument doc = mapper.parse(source("1", b -> b.field(field, "true"), null, Map.of(field, "booleans")));
        List<IndexableField> fields = doc.rootDoc().getFields(field);
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType(), sameInstance(StringField.TYPE_NOT_STORED));
    }

    public void testDynamicDottedFieldNameLongArrayWithExistingParent() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "object")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("field.bar.baz").value(0).value(1).endArray()));

        assertEquals(2, doc.rootDoc().getFields("field.bar.baz").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("field");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testDynamicDottedFieldNameLongArrayWithExistingParentWrongType() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "long")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startArray("field.bar.baz").value(0).value(1).endArray()))
        );
        assertThat(exception.getMessage(), containsString("failed to parse field [field] of type [long]"));
    }

    public void testDynamicFalseDottedFieldNameLongArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "false")));
        ParsedDocument doc = mapper.parse(source(b -> b.startArray("foo.bar.baz").value(0).value(1).endArray()));
        assertEquals(0, doc.rootDoc().getFields("foo.bar.baz").size());
    }

    public void testDynamicStrictDottedFieldNameLongArray() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "strict")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startArray("foo.bar.baz").value(0).value(1).endArray()))
        );
        assertThat(
            exception.getMessage(),
            containsString("mapping set to strict, dynamic introduction of [foo] within [_doc] is not allowed")
        );
    }

    public void testDynamicDottedFieldNameLong() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {}));
        ParsedDocument doc = mapper.parse(source(b -> b.field("foo.bar.baz", 0)));
        assertEquals(1, doc.rootDoc().getFields("foo.bar.baz").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("foo");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testDynamicDottedFieldNameLongWithParentTemplate() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("georule");
                    {
                        b.field("match", "foo*");
                        b.startObject("mapping").field("type", "object").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.field("foo.bar.baz", 0)));
        assertEquals(1, doc.rootDoc().getFields("foo.bar.baz").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("foo");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testDynamicDottedFieldNameLongWithExistingParent() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "object")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field.bar.baz", 0)));
        assertEquals(1, doc.rootDoc().getFields("field.bar.baz").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("field");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testDynamicDottedFieldNameLongWithExistingParentWrongType() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "long")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field.bar.baz", 0)))
        );
        assertThat(exception.getMessage(), containsString("failed to parse field [field] of type [long]"));
    }

    public void testDynamicFalseDottedFieldNameLong() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "false")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("foo.bar.baz", 0)));
        assertEquals(0, doc.rootDoc().getFields("foo.bar.baz").size());
    }

    public void testDynamicStrictDottedFieldNameLong() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "strict")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("foo.bar.baz", 0)))
        );
        assertThat(
            exception.getMessage(),
            containsString("mapping set to strict, dynamic introduction of [foo] within [_doc] is not allowed")
        );
    }

    public void testDynamicDottedFieldNameObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {}));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("foo.bar.baz").field("a", 0).endObject()));
        assertEquals(1, doc.rootDoc().getFields("foo.bar.baz.a").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("foo");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(ObjectMapper.class));
        Mapper aMapper = ((ObjectMapper) bazMapper).getMapper("a");
        assertNotNull(aMapper);
        assertThat(aMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testDynamicDottedFieldNameObjectWithParentTemplate() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("georule");
                    {
                        b.field("match", "foo*");
                        b.startObject("mapping").field("type", "object").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
        }));

        ParsedDocument doc = mapper.parse(source(b -> b.startObject("foo.bar.baz").field("a", 0).endObject()));

        assertEquals(1, doc.rootDoc().getFields("foo.bar.baz.a").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("foo");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(ObjectMapper.class));
        Mapper aMapper = ((ObjectMapper) bazMapper).getMapper("a");
        assertNotNull(aMapper);
        assertThat(aMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testDynamicDottedFieldNameObjectWithExistingParent() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "object")));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("field.bar.baz").field("a", 0).endObject()));
        assertEquals(1, doc.rootDoc().getFields("field.bar.baz.a").size());
        Mapper fooMapper = parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("field");
        assertNotNull(fooMapper);
        assertThat(fooMapper, instanceOf(ObjectMapper.class));
        Mapper barMapper = ((ObjectMapper) fooMapper).getMapper("bar");
        assertNotNull(barMapper);
        assertThat(barMapper, instanceOf(ObjectMapper.class));
        Mapper bazMapper = ((ObjectMapper) barMapper).getMapper("baz");
        assertNotNull(bazMapper);
        assertThat(bazMapper, instanceOf(ObjectMapper.class));
        Mapper aMapper = ((ObjectMapper) bazMapper).getMapper("a");
        assertNotNull(aMapper);
        assertThat(aMapper, instanceOf(NumberFieldMapper.class));
    }

    public void testDynamicDottedFieldNameObjectWithExistingParentWrongType() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "long")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startObject("field.bar.baz").field("a", 0).endObject()))
        );
        assertThat(exception.getMessage(), containsString("failed to parse field [field] of type [long]"));
    }

    public void testDynamicFalseDottedFieldNameObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "false")));
        ParsedDocument doc = mapper.parse(source(b -> b.startObject("foo.bar.baz").field("a", 0).endObject()));
        assertEquals(0, doc.rootDoc().getFields("foo.bar.baz.a").size());
    }

    public void testDynamicStrictDottedFieldNameObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.field("dynamic", "strict")));
        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startObject("foo.bar.baz").field("a", 0).endObject()))
        );
        assertThat(
            exception.getMessage(),
            containsString("mapping set to strict, dynamic introduction of [foo] within [_doc] is not allowed")
        );
    }

    public void testDocumentContainsMetadataField() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {}));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("_field_names", 0)))
        );
        assertTrue(
            e.getCause().getMessage(),
            e.getCause().getMessage().contains("Field [_field_names] is a metadata field and cannot be added inside a document.")
        );

        mapper.parse(source(b -> b.field("foo._field_names", 0))); // parses without error
    }

    public void testDocumentContainsAllowedMetadataField() throws Exception {
        DocumentMapper mapper = createDocumentMapper("""
            { "_doc": { "dynamic" : "strict", "properties" : { "object" : { "type" : "object" } } } }
            """);
        {
            // A metadata field that parses a value fails to parse a null value
            DocumentParsingException e = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(b -> b.nullField(DocumentParserTestsPlugin.MockMetadataMapper.CONTENT_TYPE)))
            );
            assertTrue(e.getMessage(), e.getMessage().contains("failed to parse field [_mock_metadata]"));
        }
        {
            // A metadata field that parses a value fails to parse an object
            DocumentParsingException e = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(
                    source(
                        b -> b.field(DocumentParserTestsPlugin.MockMetadataMapper.CONTENT_TYPE)
                            .startObject()
                            .field("sub-field", "true")
                            .endObject()
                    )
                )
            );
            assertTrue(e.getMessage(), e.getMessage().contains("failed to parse field [_mock_metadata]"));
        }
        {
            ParsedDocument doc = mapper.parse(
                source(b -> b.field(DocumentParserTestsPlugin.MockMetadataMapper.CONTENT_TYPE, "mock-metadata-field-value"))
            );
            IndexableField field = doc.rootDoc().getField(DocumentParserTestsPlugin.MockMetadataMapper.CONTENT_TYPE);
            assertEquals("mock-metadata-field-value", field.stringValue());
        }
        {
            Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
                b.startObject("object");
                b.field(DocumentParserTestsPlugin.MockMetadataMapper.CONTENT_TYPE, "mock-metadata-field-value");
                b.endObject();
            })));
            assertTrue(e.getMessage(), e.getMessage().contains("dynamic introduction of [_mock_metadata] within [object]"));
        }
    }

    public void testSimpleMapper() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(mapping(b -> {
            b.startObject("name");
            {
                b.field("type", "object");
                b.startObject("properties");
                {
                    b.startObject("first");
                    {
                        b.field("type", "text");
                        b.field("store", "true");
                        b.field("index", false);
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));

        LuceneDocument doc = docMapper.parse(source(b -> {
            b.startObject("name");
            {
                b.field("first", "shay");
                b.field("last", "banon");
            }
            b.endObject();
        })).rootDoc();

        assertThat(doc.get(docMapper.mappers().getMapper("name.first").fullPath()), equalTo("shay"));
    }

    public void testParseToJsonAndParse() throws Exception {
        String mapping = copyToStringFromClasspath("/org/elasticsearch/index/mapper/simple/test-mapping.json");
        MapperService mapperService = createMapperService(mapping(b -> {}));
        merge(mapperService, mapping);
        String builtMapping = mapperService.documentMapper().mappingSource().string();
        // reparse it
        DocumentMapper builtDocMapper = createDocumentMapper(builtMapping);
        BytesReference json = new BytesArray(copyToBytesFromClasspath("/org/elasticsearch/index/mapper/simple/test1.json"));
        LuceneDocument doc = builtDocMapper.parse(new SourceToParse("1", json, XContentType.JSON)).rootDoc();
        assertThat(doc.getBinaryValue(IdFieldMapper.NAME), equalTo(Uid.encodeId("1")));
        assertThat(doc.get(builtDocMapper.mappers().getMapper("name.first").fullPath()), equalTo("shay"));
    }

    public void testSimpleParser() throws Exception {
        String mapping = copyToStringFromClasspath("/org/elasticsearch/index/mapper/simple/test-mapping.json");
        DocumentMapper docMapper = createDocumentMapper(mapping);

        assertThat((String) docMapper.mapping().getMeta().get("param1"), equalTo("value1"));

        BytesReference json = new BytesArray(copyToBytesFromClasspath("/org/elasticsearch/index/mapper/simple/test1.json"));
        LuceneDocument doc = docMapper.parse(new SourceToParse("1", json, XContentType.JSON)).rootDoc();
        assertThat(doc.getBinaryValue(IdFieldMapper.NAME), equalTo(Uid.encodeId("1")));
        assertThat(doc.get(docMapper.mappers().getMapper("name.first").fullPath()), equalTo("shay"));
    }

    public void testSimpleParserNoTypeNoId() throws Exception {
        String mapping = copyToStringFromClasspath("/org/elasticsearch/index/mapper/simple/test-mapping.json");
        DocumentMapper docMapper = createDocumentMapper(mapping);
        BytesReference json = new BytesArray(copyToBytesFromClasspath("/org/elasticsearch/index/mapper/simple/test1-notype-noid.json"));
        LuceneDocument doc = docMapper.parse(new SourceToParse("1", json, XContentType.JSON)).rootDoc();
        assertThat(doc.getBinaryValue(IdFieldMapper.NAME), equalTo(Uid.encodeId("1")));
        assertThat(doc.get(docMapper.mappers().getMapper("name.first").fullPath()), equalTo("shay"));
    }

    public void testAttributes() throws Exception {
        String mapping = copyToStringFromClasspath("/org/elasticsearch/index/mapper/simple/test-mapping.json");

        DocumentMapper docMapper = createDocumentMapper(mapping);

        assertThat((String) docMapper.mapping().getMeta().get("param1"), equalTo("value1"));

        String builtMapping = docMapper.mappingSource().string();
        DocumentMapper builtDocMapper = createDocumentMapper(builtMapping);
        assertThat((String) builtDocMapper.mapping().getMeta().get("param1"), equalTo("value1"));
    }

    public void testNoDocumentSent() throws Exception {
        DocumentMapper docMapper = createDocumentMapper(mapping(b -> {}));
        BytesReference json = new BytesArray("".getBytes(StandardCharsets.UTF_8));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> docMapper.parse(new SourceToParse("1", json, XContentType.JSON))
        );
        assertThat(e.getMessage(), equalTo("[0:0] failed to parse, document is empty"));
    }

    public void testNoLevel() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));
        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.field("test1", "value1");
            b.field("test2", "value2");
            b.startObject("inner").field("inner_field", "inner_value").endObject();
        }));
        assertThat(doc.rootDoc().get("test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("inner.inner_field"), equalTo("inner_value"));
    }

    // TODO do we still need all this tests for 'type' at the bottom level now that
    // we no longer have types?

    public void testTypeLevel() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.startObject("type");
            {
                b.field("test1", "value1");
                b.field("test2", "value2");
                b.startObject("inner").field("inner_field", "inner_value").endObject();
            }
            b.endObject();
        }));

        assertThat(doc.rootDoc().get("type.test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("type.test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("type.inner.inner_field"), equalTo("inner_value"));
    }

    public void testNoLevelWithFieldTypeAsValue() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.field("type", "value_type");
            b.field("test1", "value1");
            b.field("test2", "value2");
            b.startObject("inner").field("inner_field", "inner_value").endObject();
        }));

        assertThat(doc.rootDoc().get("type"), equalTo("value_type"));
        assertThat(doc.rootDoc().get("test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("inner.inner_field"), equalTo("inner_value"));
    }

    public void testTypeLevelWithFieldTypeAsValue() throws Exception {

        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.startObject("type");
            {
                b.field("type", "value_type");
                b.field("test1", "value1");
                b.field("test2", "value2");
                b.startObject("inner").field("inner_field", "inner_value").endObject();
            }
            b.endObject();
        }));

        assertThat(doc.rootDoc().get("type.type"), equalTo("value_type"));
        assertThat(doc.rootDoc().get("type.test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("type.test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("type.inner.inner_field"), equalTo("inner_value"));
    }

    public void testNoLevelWithFieldTypeAsObject() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.startObject("type").field("type_field", "type_value").endObject();
            b.field("test1", "value1");
            b.field("test2", "value2");
            b.startObject("inner").field("inner_field", "inner_value").endObject();
        }));

        // in this case, we analyze the type object as the actual document, and ignore the other same level fields
        assertThat(doc.rootDoc().get("type.type_field"), equalTo("type_value"));
        assertThat(doc.rootDoc().get("test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("test2"), equalTo("value2"));
    }

    public void testTypeLevelWithFieldTypeAsObject() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.startObject("type");
            {
                b.startObject("type").field("type_field", "type_value").endObject();
                b.field("test1", "value1");
                b.field("test2", "value2");
                b.startObject("inner").field("inner_field", "inner_value").endObject();
            }
            b.endObject();
        }));

        assertThat(doc.rootDoc().get("type.type.type_field"), equalTo("type_value"));
        assertThat(doc.rootDoc().get("type.test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("type.test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("type.inner.inner_field"), equalTo("inner_value"));
    }

    public void testNoLevelWithFieldTypeAsValueNotFirst() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.startObject("type");
            {
                b.field("test1", "value1");
                b.field("test2", "value2");
                b.field("type", "type_value");
                b.startObject("inner").field("inner_field", "inner_value").endObject();
            }
            b.endObject();
        }));

        assertThat(doc.rootDoc().get("type.type"), equalTo("type_value"));
        assertThat(doc.rootDoc().get("type.test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("type.test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("type.inner.inner_field"), equalTo("inner_value"));
    }

    public void testTypeLevelWithFieldTypeAsValueNotFirst() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.startObject("type");
            {
                b.field("test1", "value1");
                b.field("type", "type_value");
                b.field("test2", "value2");
                b.startObject("inner").field("inner_field", "inner_value").endObject();
            }
            b.endObject();
        }));

        assertThat(doc.rootDoc().get("type.type"), equalTo("type_value"));
        assertThat(doc.rootDoc().get("type.test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("type.test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("type.inner.inner_field"), equalTo("inner_value"));
    }

    public void testNoLevelWithFieldTypeAsObjectNotFirst() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.field("test1", "value1");
            b.startObject("type").field("type_field", "type_value").endObject();
            b.field("test2", "value2");
            b.startObject("inner").field("inner_field", "inner_value").endObject();
        }));

        // when the type is not the first one, we don't confuse it...
        assertThat(doc.rootDoc().get("type.type_field"), equalTo("type_value"));
        assertThat(doc.rootDoc().get("test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("inner.inner_field"), equalTo("inner_value"));
    }

    public void testTypeLevelWithFieldTypeAsObjectNotFirst() throws Exception {
        DocumentMapper defaultMapper = createDocumentMapper(mapping(b -> {}));

        ParsedDocument doc = defaultMapper.parse(source(b -> {
            b.startObject("type");
            {
                b.field("test1", "value1");
                b.startObject("type").field("type_field", "type_value").endObject();
                b.field("test2", "value2");
                b.startObject("inner").field("inner_field", "inner_value").endObject();
            }
            b.endObject();
        }));

        assertThat(doc.rootDoc().get("type.type.type_field"), equalTo("type_value"));
        assertThat(doc.rootDoc().get("type.test1"), equalTo("value1"));
        assertThat(doc.rootDoc().get("type.test2"), equalTo("value2"));
        assertThat(doc.rootDoc().get("type.inner.inner_field"), equalTo("inner_value"));
    }

    public void testDynamicDateDetectionDisabledOnNumbers() throws IOException {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.startArray("dynamic_date_formats").value("yyyy").endArray()));

        // Even though we matched the dynamic format, we do not match on numbers,
        // which are too likely to be false positives
        ParsedDocument doc = mapper.parse(source(b -> b.field("foo", "2016")));
        Mapping update = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(update);
        Mapper dateMapper = update.getRoot().getMapper("foo");
        assertNotNull(dateMapper);
        assertThat(dateMapper, not(instanceOf(DateFieldMapper.class)));
    }

    public void testDynamicDateDetectionEnabledWithNoSpecialCharacters() throws IOException {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> b.startArray("dynamic_date_formats").value("yyyy MM").endArray()));

        // We should have generated a date field
        ParsedDocument doc = mapper.parse(source(b -> b.field("foo", "2016 12")));
        Mapping update = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(update);
        Mapper dateMapper = update.getRoot().getMapper("foo");
        assertNotNull(dateMapper);
        assertThat(dateMapper, instanceOf(DateFieldMapper.class));
    }

    private void dynamicTrueOrDynamicRuntimeTest(Consumer<DocumentMapper> mapperServiceConsumer) throws Exception {
        for (XContentBuilder xContentBuilder : new XContentBuilder[] { mapping(b -> {}), topMapping(b -> b.field("dynamic", "runtime")) }) {
            mapperServiceConsumer.accept(createMapperService(xContentBuilder).documentMapper());
        }
    }

    public void testDynamicFieldStartingWithDot() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source("""
                {".foo":1}
                """)));
            // TODO isn't this a misleading error?
            assertThat(e.getCause().getMessage(), containsString("field name cannot contain only whitespace: ['.foo']"));
        });
    }

    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/28948")
    public void testDynamicFieldEndingWithDot() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            Exception e = expectThrows(MapperParsingException.class, () -> mapper.parse(source("""
                {"foo.":1}
                """)));
            // TODO possibly throw a clearer error?
            assertThat(e.getCause().getMessage(), containsString("field name cannot contain only whitespace: ['foo.']"));
        });
    }

    public void testDynamicDottedFieldWithTrailingDots() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source("""
                {"top..foo":1}
                """)));
            // TODO isn't this a misleading error?
            assertThat(e.getCause().getMessage(), containsString("field name cannot contain only whitespace: ['top..foo']"));
        });
    }

    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/28948")
    public void testDynamicDottedFieldEndingWithDot() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source("""
                {"top.foo.":1}
                """)));
            // TODO possibly throw a clearer error?
            assertThat(e.getCause().getMessage(), containsString("field name cannot contain only whitespace: ['top.foo.']"));
        });
    }

    public void testDynamicFieldsStartingAndEndingWithDot() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source("""
                {"top..foo.":1}
                """)));
            // TODO isn't this a misleading error?
            assertThat(e.getCause().getMessage(), containsString("field name cannot contain only whitespace: ['top..foo.']"));
        });
    }

    public void testDynamicDottedFieldWithTrailingWhitespace() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source("""
                {"top. .foo":1}
                """)));
            // TODO isn't this a misleading error?
            assertThat(
                e.getCause().getMessage(),
                containsString("field name starting or ending with a [.] makes object resolution ambiguous: [top. .foo]")
            );
        });
    }

    public void testDynamicFieldsEmptyName() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            Exception exception = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
                b.startArray("top");
                {
                    b.startObject();
                    {
                        b.startObject("aoeu").field("a", 1).field(" ", 2).endObject();
                    }
                    b.endObject();
                }
                b.endArray();
            })));

            assertThat(exception.getMessage(), containsString("Field name cannot contain only whitespace: [top.aoeu. ]"));
        });
    }

    public void testBlankFieldNames() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            {
                DocumentParsingException e = expectThrows(
                    DocumentParsingException.class,
                    () -> mapper.parse(source(b -> b.field("", "foo")))
                );
                assertThat(e.getCause(), notNullValue());
                assertThat(e.getCause().getMessage(), containsString("field name cannot be an empty string"));
            }
            {
                DocumentParsingException e = expectThrows(
                    DocumentParsingException.class,
                    () -> mapper.parse(source(b -> b.field(" ", "foo")))
                );
                assertThat(e.getMessage(), containsString("Field name cannot contain only whitespace: [ ]"));
            }
            {
                DocumentParsingException e = expectThrows(
                    DocumentParsingException.class,
                    () -> mapper.parse(source(b -> b.startObject("foo").field("", "bar").endObject()))
                );
                assertThat(e.getCause(), notNullValue());
                assertThat(e.getCause().getMessage(), containsString("field name cannot be an empty string"));
            }
        });
    }

    public void testEmptyFieldNameSubobjectsFalse() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mappingNoSubobjects(b -> {}));
        DocumentParsingException err = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.field("", "foo"))));
        assertThat(err.getCause(), instanceOf(IllegalArgumentException.class));
        assertThat(err.getCause().getMessage(), containsString("Field name cannot be an empty string"));
    }

    public void testBlankFieldNameSubobjectsFalse() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mappingNoSubobjects(b -> {}));
        DocumentParsingException err = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.field("  ", "foo"))));
        assertThat(err.getMessage(), containsString("Field name cannot contain only whitespace: [  ]"));
    }

    public void testDotsOnlyFieldNames() throws Exception {
        dynamicTrueOrDynamicRuntimeTest(mapper -> {
            String[] fieldNames = { ".", "..", "..." };
            for (String fieldName : fieldNames) {
                DocumentParsingException err = expectThrows(
                    DocumentParsingException.class,
                    () -> mapper.parse(source(b -> b.field(fieldName, "bar")))
                );
                assertThat(err.getCause(), notNullValue());
                assertThat(err.getCause().getMessage(), containsString("field name cannot contain only dots"));
            }
        });
    }

    // these combinations are not accepted by default, but they are when subobjects are disabled
    public static final String[] VALID_FIELD_NAMES_NO_SUBOBJECTS = new String[] {
        ".foo",
        "foo.",
        "top..foo",
        "top.foo.",
        "top..foo.",
        "top. .foo",
        ".",
        "..",
        "..." };

    public void testDynamicFieldEdgeCaseNamesSubobjectsFalse() throws Exception {
        MapperService mapperService = createMapperService(mappingNoSubobjects(b -> {}));
        for (String fieldName : VALID_FIELD_NAMES_NO_SUBOBJECTS) {
            ParsedDocument doc = mapperService.documentMapper().parse(source("{\"" + fieldName + "\":1}"));
            mergeDynamicUpdate(mapperService, doc.dynamicMappingsUpdate());
            assertNotNull(mapperService.fieldType(fieldName));
        }
    }

    public void testSubobjectsFalseWithInnerObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics.service").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument doc = mapper.parse(source("""
            {
              "metrics": {
                "service": {
                  "time" : {
                    "max" : 10
                  }
                }
              }
            }
            """));
        Mapping mappingsUpdate = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mappingsUpdate);
        Mapper metricsMapper = mappingsUpdate.getRoot().getMapper("metrics");
        assertNotNull(metricsMapper);
        Mapper serviceMapper = ((ObjectMapper) metricsMapper).getMapper("service");
        assertNotNull(serviceMapper);
        assertNull(((ObjectMapper) serviceMapper).getMapper("time"));
        assertNotNull(((ObjectMapper) serviceMapper).getMapper("time.max"));
        assertNotNull(doc.rootDoc().getField("metrics.service.time.max"));
    }

    public void testSubobjectsFalseWithInnerDottedObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics.service").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument doc = mapper.parse(source("""
            {
              "metrics": {
                "service": {
                  "test.with.dots" : {
                    "max" : 10
                  }
                }
              }
            }
            """));
        Mapping mappingsUpdate = parseDynamicUpdate(doc.dynamicMappingsUpdate());

        assertNotNull(mappingsUpdate);
        Mapper metricsMapper = mappingsUpdate.getRoot().getMapper("metrics");
        assertNotNull(metricsMapper);
        Mapper serviceMapper = ((ObjectMapper) metricsMapper).getMapper("service");
        assertNotNull(serviceMapper);
        assertNotNull(((ObjectMapper) serviceMapper).getMapper("test.with.dots.max"));
        assertNotNull(doc.rootDoc().getField("metrics.service.test.with.dots.max"));
    }

    public void testSubobjectsFalseWithInnerDottedObjectDynamicFalse() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("metrics").field("type", "object").field("subobjects", false).field("dynamic", randomFrom("false", "runtime"));
            b.startObject("properties").startObject("service.test.with.dots").field("type", "keyword").endObject().endObject();
            b.endObject();
        }));

        ParsedDocument doc = mapper.parse(source("""
            { "metrics": { "service": { "test.with.dots": "foo" }  } }"""));
        assertNotNull(doc.rootDoc().getField("metrics.service.test.with.dots"));

        doc = mapper.parse(source("""
            { "metrics": { "service.test": { "with.dots": "foo" }  } }"""));
        assertNotNull(doc.rootDoc().getField("metrics.service.test.with.dots"));

        doc = mapper.parse(source("""
            { "metrics": { "service": { "test": { "with.dots": "foo" }  }  } }"""));
        assertNotNull(doc.rootDoc().getField("metrics.service.test.with.dots"));

        doc = mapper.parse(source("""
            { "metrics": { "service": { "test.other.dots": "foo" }  } }"""));
        assertNull(doc.rootDoc().getField("metrics.service.test.other.dots"));

        doc = mapper.parse(source("""
            { "metrics": { "service.test": { "other.dots": "foo" }  } }"""));
        assertNull(doc.rootDoc().getField("metrics.service.test.other.dots"));

        doc = mapper.parse(source("""
            { "metrics": { "service": { "test": { "other.dots": "foo" }  }  } }"""));
        assertNull(doc.rootDoc().getField("metrics.service.test.other.dots"));
    }

    public void testSubobjectsFalseRoot() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mappingNoSubobjects(xContentBuilder -> {}));
        ParsedDocument doc = mapper.parse(source("""
            {
              "metrics.service.time" : 10,
              "metrics.service.time.max" : 500,
              "metrics.service.test.with.dots" : "value"
            }
            """));

        Mapping mappingsUpdate = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mappingsUpdate);
        assertNotNull(mappingsUpdate.getRoot().getMapper("metrics.service.time"));
        assertNotNull(mappingsUpdate.getRoot().getMapper("metrics.service.time.max"));
        assertNotNull(mappingsUpdate.getRoot().getMapper("metrics.service.test.with.dots"));

        assertNotNull(doc.rootDoc().getField("metrics.service.time"));
        assertNotNull(doc.rootDoc().getField("metrics.service.time.max"));
        assertNotNull(doc.rootDoc().getField("metrics.service.test.with.dots"));
    }

    public void testSubobjectsFalseRootWithInnerDottedObjectDynamicFalse() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("subobjects", false).field("dynamic", randomFrom("false", "runtime"));
            b.startObject("properties").startObject("service.test.with.dots").field("type", "keyword").endObject().endObject();
        }));

        ParsedDocument doc = mapper.parse(source("""
            { "service": { "test.with.dots": "foo" } }"""));
        assertNotNull(doc.rootDoc().getField("service.test.with.dots"));

        doc = mapper.parse(source("""
            { "service.test": { "with.dots": "foo" } }"""));
        assertNotNull(doc.rootDoc().getField("service.test.with.dots"));

        doc = mapper.parse(source("""
            { "service": { "test": { "with.dots": "foo" } } }"""));
        assertNotNull(doc.rootDoc().getField("service.test.with.dots"));

        doc = mapper.parse(source("""
            { "service": { "test.other.dots": "foo" } }"""));
        assertNull(doc.rootDoc().getField("service.test.other.dots"));

        doc = mapper.parse(source("""
            { "service.test": { "other.dots": "foo" } }"""));
        assertNull(doc.rootDoc().getField("service.test.other.dots"));

        doc = mapper.parse(source("""
            { "service": { "test": { "other.dots": "foo" } } }"""));
        assertNull(doc.rootDoc().getField("service.test.other.dots"));
    }

    /**
     * Verifies that an array of objects is indexed correctly when subobjects:false and dynamic:false are combined.
     * Previously, parseArrayDynamic skipped the entire array on dynamic:false without checking whether mapped dotted
     * fields (e.g. "objarr.k") exist under the array field name, so documents like {"objarr": [{"k":"p"}]} produced
     * no indexed values for "objarr.k" even though {"objarr": {"k":"p"}} worked fine.
     */
    public void testSubobjectsFalseRootDynamicFalseArrayOfObjects() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("subobjects", false).field("dynamic", "false");
            b.startObject("properties");
            b.startObject("objarr.j").field("type", "keyword").endObject();
            b.startObject("objarr.k").field("type", "keyword").endObject();
            b.endObject();
        }));

        // plain object: must index objarr.k
        ParsedDocument docPlain = mapper.parse(source("""
            { "id": "66", "objarr": { "k": "p" } }"""));
        assertNotNull(docPlain.rootDoc().getField("objarr.k"));

        // array of objects: must also index objarr.k for each element
        ParsedDocument docArray = mapper.parse(source("""
            { "id": "6", "objarr": [ { "k": "p" }, { "k": "q" } ] }"""));
        assertNotNull(docArray.rootDoc().getField("objarr.k"));
    }

    public void testSubobjectsFalseStructuredPath() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics.service").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument doc = mapper.parse(source("""
            {
              "metrics": {
                "service": {
                  "time" : 10,
                  "time.max" : 500,
                  "time.min" : 1,
                  "test.with.dots" : "value"
                },
                "object.inner.field": "value"
              }
            }
            """));
        assertNoSubobjects(doc);
    }

    public void testSubobjectsFalseRootDottedKeyIntoNestedStrictColumnar() throws Exception {
        MapperService mapperService = createMapperService(
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            mapping(b -> {
                b.startObject("n").field("type", "nested");
                b.startObject("properties").startObject("k").field("type", "keyword").endObject().endObject();
                b.endObject();
            })
        );
        DocumentMapper mapper = mapperService.documentMapper();
        // object notation keeps working
        ParsedDocument doc = mapper.parse(source("{\"n\": {\"k\": \"a\"}}"));
        assertEquals(2, doc.docs().size());

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source("{\"n.k\": \"a\"}")));
        assertThat(e.getMessage(), containsString("field [n.k] can not be indexed as a leaf field"));
    }

    public void testSubobjectsFalseRootDottedKeyIntoNestedFlattenedStrictColumnar() throws Exception {
        MapperService mapperService = createMapperService(
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            mapping(b -> {
                b.startObject("n").field("type", "nested").startObject("properties");
                b.startObject("f").field("type", "flattened").endObject();
                b.endObject().endObject();
            })
        );
        DocumentMapper mapper = mapperService.documentMapper();
        // object notation keeps working
        ParsedDocument doc = mapper.parse(source("{\"n\": {\"f\": {\"key\": \"a\"}}}"));
        assertEquals(2, doc.docs().size());
        // the flattened value ends up in the nested document, not in the root document
        assertNotNull(doc.docs().get(0).getField("n.f._keyed"));
        assertNull(doc.rootDoc().getField("n.f._keyed"));

        for (String json : List.of("{\"n.f.key\": \"a\"}", "{\"n.f\": {\"key\": \"a\"}}")) {
            DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(json)));
            assertThat(json, e.getMessage(), containsString("field [n.f.key] can not be indexed as a leaf field"));
        }
    }

    public void testSubobjectsFalseFlatPaths() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics.service").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument doc = mapper.parse(source("""
            {
              "metrics.service.time" : 10,
              "metrics.service.time.max" : 500,
              "metrics.service.time.min" : 1,
              "metrics.service.test.with.dots" : "value",
              "metrics.object.inner.field" : "value"
            }
            """));
        assertNoSubobjects(doc);
    }

    public void testSubobjectsFalseMixedSubobjectPaths() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics.service").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument doc = mapper.parse(source("""
            {
              "metrics": {
                "service.time": 10,
                "service": {
                  "time.max" : 500,
                  "time.min" : 1
                },
                "object.inner.field" : "value"
              },
              "metrics.service.test.with.dots" : "value"
            }
            """));
        assertNoSubobjects(doc);
    }

    public void testSubobjectsFalseArrayOfObjects() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics.service").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument doc = mapper.parse(source("""
            {
              "metrics": {
                "service": [
                  {
                    "time" : 10,
                    "time.max" : 500,
                    "time.min" : 1,
                    "test.with.dots" : "value1"
                  },
                  {
                    "time" : 5,
                    "time.max" : 600,
                    "time.min" : 3,
                    "test.with.dots" : "value2"
                  }
                ],
                "object.inner.field": "value"
              }
            }
            """));
        assertNoSubobjects(doc);
    }

    private void assertNoSubobjects(ParsedDocument doc) {
        Mapping mappingsUpdate = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mappingsUpdate);
        Mapper metrics = mappingsUpdate.getRoot().mappers.get("metrics");
        assertThat(metrics, instanceOf(ObjectMapper.class));
        ObjectMapper metricsObject = (ObjectMapper) metrics;
        Mapper service = metricsObject.getMapper("service");
        assertThat(service, instanceOf(ObjectMapper.class));
        ObjectMapper serviceObject = (ObjectMapper) service;
        assertNotNull(serviceObject.getMapper("time"));
        assertNotNull(serviceObject.getMapper("time.max"));
        assertNotNull(serviceObject.getMapper("time.min"));
        assertNotNull(serviceObject.getMapper("test.with.dots"));
        Mapper object = metricsObject.getMapper("object");
        assertThat(object, instanceOf(ObjectMapper.class));
        ObjectMapper objectObject = (ObjectMapper) object;
        Mapper inner = objectObject.getMapper("inner");
        assertThat(inner, instanceOf(ObjectMapper.class));
        ObjectMapper innerObject = (ObjectMapper) inner;
        assertNotNull(innerObject.getMapper("field"));

        assertNotNull(doc.rootDoc().getField("metrics.object.inner.field"));
        assertNotNull(doc.rootDoc().getField("metrics.service.time"));
        assertNotNull(doc.rootDoc().getField("metrics.service.time.max"));
        assertNotNull(doc.rootDoc().getField("metrics.service.time.min"));
        assertNotNull(doc.rootDoc().getField("metrics.service.test.with.dots"));
    }

    public void testSubobjectsFalseArrayOfObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics.service.time": [
                {
                  "max" : 1
                },
                {
                  "max" : 2
                }
              ]
            }
            """));
        List<IndexableField> fields = parsedDocument.rootDoc().getFields("metrics.service.time.max");
        assertEquals(2, fields.size());
        String[] fieldStrings = fields.stream().map(Object::toString).toArray(String[]::new);
        assertArrayEquals(
            new String[] { "LongField <metrics.service.time.max:1>", "LongField <metrics.service.time.max:2>" },
            fieldStrings
        );
    }

    public void testSubobjectsFalseParseGeoPoint() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("metrics");
            {
                b.field("type", "object").field("subobjects", false);
                b.startObject("properties");
                {
                    b.startObject("location");
                    b.field("type", "geo_point");
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics": {
                "location" : {
                  "lat": 41.12,
                  "lon": -71.34
                }
              }
            }
            """));
        assertNotNull(parsedDocument.rootDoc().getField("metrics.location"));
        assertNull(parsedDocument.dynamicMappingsUpdate());
    }

    public void testSubobjectsFalseParentDynamicFalse() throws Exception {
        // verify that we read the dynamic value properly from the parent mapper. DocumentParser#dynamicOrDefault splits the field
        // name where dots are found, but it does that only for the parent prefix e.g. metrics.service and not for the leaf suffix time.max
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("metrics");
            {
                b.field("dynamic", false);
                b.startObject("properties");
                {
                    b.startObject("service");
                    b.field("type", "object").field("subobjects", false);
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument doc = mapper.parse(source("""
            {
              "metrics": {
                "service": {
                  "time" : 10,
                  "time.max" : 500
                }
              }
            }
            """));

        assertNull(doc.rootDoc().getField("time"));
        assertNull(doc.rootDoc().getField("time.max"));
        assertNull(doc.dynamicMappingsUpdate());
    }

    public void testSubobjectsFalseFlattened() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("attributes");
            {
                b.field("dynamic", false);
                b.field("subobjects", false);
                b.startObject("properties");
                {
                    b.startObject("simple.attribute");
                    b.field("type", "keyword");
                    b.endObject();
                    b.startObject("complex.attribute");
                    b.field("type", "flattened");
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument doc = mapper.parse(source("""
            {
              "attributes": {
                "complex.attribute": {
                  "foo" : "bar"
                },
                "simple.attribute": "foo"
              }
            }
            """));
        assertNotNull(doc.rootDoc().getField("attributes.complex.attribute"));
        assertNotNull(doc.rootDoc().getField("attributes.simple.attribute"));
    }

    public void testWriteToFieldAlias() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("alias-field");
            {
                b.field("type", "alias");
                b.field("path", "concrete-field");
            }
            b.endObject();
            b.startObject("concrete-field").field("type", "keyword").endObject();
        }));

        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("alias-field", "value")))
        );

        assertEquals("[1:16] Cannot write to a field alias [alias-field].", exception.getMessage());
    }

    public void testCopyToFieldAlias() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("alias-field");
            {
                b.field("type", "alias");
                b.field("path", "concrete-field");
            }
            b.endObject();
            b.startObject("concrete-field").field("type", "keyword").endObject();
            b.startObject("text-field");
            {
                b.field("type", "text");
                b.field("copy_to", "alias-field");
            }
            b.endObject();
        }));

        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("text-field", "value")))
        );

        assertEquals("[1:15] Cannot copy to a field alias [alias-field].", exception.getMessage());
    }

    public void testDynamicDottedFieldNameWithFieldAlias() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("alias-field");
            {
                b.field("type", "alias");
                b.field("path", "concrete-field");
            }
            b.endObject();
            b.startObject("concrete-field").field("type", "keyword").endObject();
        }));

        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startObject("alias-field.dynamic-field").field("type", "keyword").endObject()))
        );

        assertEquals("[1:2] Cannot write to a field alias [alias-field].", exception.getMessage());
    }

    public void testMultifieldOverwriteFails() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("message");
            {
                b.field("type", "keyword");
                b.startObject("fields");
                {
                    b.startObject("text");
                    {
                        b.field("type", "text");
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));

        DocumentParsingException exception = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("message", "original").field("message.text", "overwrite")))
        );
        assertThat(exception.getMessage(), containsString("failed to parse field [message] of type [keyword]"));
    }

    public void testTypeless() throws IOException {
        String mapping = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject("type")
                .startObject("properties")
                .startObject("foo")
                .field("type", "keyword")
                .endObject()
                .endObject()
                .endObject()
                .endObject()
        );
        DocumentMapper mapper = createDocumentMapper(mapping);

        ParsedDocument doc = mapper.parse(source(b -> b.field("foo", "1234")));
        assertNull(doc.dynamicMappingsUpdate()); // no update since we reused the existing type
    }

    public void testParseWithFlattenedField() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", "flattened")));
        ParsedDocument doc = mapper.parse(source(b -> {
            b.startObject("field");
            b.field("first", "first");
            b.field("second", "second");
            b.endObject();
        }));
        assertNull(doc.dynamicMappingsUpdate());
        assertNotNull(doc.rootDoc().getField("field"));
        assertNull(doc.rootDoc().getField("field.first"));
        assertNull(doc.rootDoc().getField("field.second"));
    }

    public void testDynamicShadowingOfRuntimeSubfields() throws IOException {

        // Create mappings with a runtime field called 'obj' that produces two subfields,
        // 'obj.foo' and 'obj.bar'

        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startObject("runtime");
            b.startObject("obj").field("type", "test-composite").endObject();
            b.endObject();
        }));

        // Incoming documents should not create mappings for 'obj.foo' fields, as they will
        // be shadowed by the runtime fields; but other subfields are fine and should be
        // indexed

        ParsedDocument doc = mapper.parse(source(b -> {
            b.startObject("obj");
            b.field("foo", "ignored");
            b.field("baz", "indexed");
            b.field("bar", "ignored");
            b.endObject();
        }));

        assertNull(doc.rootDoc().getField("obj.foo"));
        assertNotNull(doc.rootDoc().getField("obj.baz"));
        assertNull(doc.rootDoc().getField("obj.bar"));
        assertNotNull(doc.dynamicMappingsUpdate());
    }

    public void testRuntimeSubfieldsWithObjectsAndSubobjectsFalse() throws IOException {

        // Create mappings with a runtime field called 'obj' that produces two subfields,
        // 'obj.foo' and 'obj.bar'

        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("subobjects", false);
            b.startObject("runtime");
            b.startObject("obj").field("type", "test-composite").endObject();
            b.endObject();
        }));

        // Incoming documents should not create mappings for 'obj.foo' fields, as they will
        // be shadowed by the runtime fields; but other subfields are fine and should be
        // indexed

        ParsedDocument doc = mapper.parse(source(b -> {
            b.startObject("obj");
            b.field("foo", "ignored");
            b.field("baz", "indexed");
            b.field("bar", "ignored");
            b.startObject("sub");
            b.startObject("foo").field("bar", "baz");
            b.endObject();
            b.endObject();
            b.endObject();
            b.startObject("sub");
            b.startObject("foo").field("bar", "baz");
            b.endObject();
            b.endObject();
        }));

        assertNull(doc.rootDoc().getField("obj.foo"));
        assertNotNull(doc.rootDoc().getField("obj.baz"));
        assertNull(doc.rootDoc().getField("obj.bar"));
        assertNotNull(doc.rootDoc().getField("obj.sub.foo.bar"));
        assertNotNull(doc.rootDoc().getField("sub.foo.bar"));
        assertNotNull(doc.dynamicMappingsUpdate());
        assertNotNull(parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("obj.baz"));
        assertNotNull(parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("obj.sub.foo.bar"));
        assertNotNull(parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper("sub.foo.bar"));
    }

    public void testDynamicFalseMatchesRoutingPath() throws IOException {
        DocumentMapper mapper = createMapperService(
            Settings.builder()
                .put(getIndexSettings())
                .put(IndexSettings.MODE.getKey(), "time_series")
                .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim.*")
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
                .build(),
            mapping(b -> {
                b.startObject("dim");
                b.field("type", "object");
                b.field("dynamic", false);
                b.endObject();
            })
        ).documentMapper();

        Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startObject("dim");
            b.field("foo", "bar");
            b.endObject();
        })));
        assertThat(
            e.getMessage(),
            equalTo("[1:15] All fields matching [routing_path] must be mapped but [dim.foo] was declared as [dynamic: false]")
        );

        e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startObject("dim");
            b.startObject("foo").field("bar", "baz").endObject();
            b.endObject();
        })));
        assertThat(
            e.getMessage(),
            equalTo("[1:15] All fields matching [routing_path] must be mapped but [dim.foo] was declared as [dynamic: false]")
        );
    }

    public void testDocumentDescriptionInTsdb() throws IOException {
        DocumentMapper mapper = createMapperService(
            Settings.builder()
                .put(getIndexSettings())
                .put(IndexSettings.MODE.getKey(), "time_series")
                .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "uid")
                .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
                .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
                .build(),
            mapping(b -> {
                b.startObject("foo").field("type", "long").endObject();
                b.startObject("uid").field("type", "keyword").field("time_series_dimension", true).endObject();
            })
        ).documentMapper();
        {
            DocumentParsingException exception = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(null, b -> b.field("foo", true), null))
            );
            assertThat(
                exception.getMessage(),
                containsString("failed to parse field [foo] of type [long] in a time series document. Preview of field's value: 'true'")
            );
        }
        {
            DocumentParsingException exception = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(null, b -> b.field("@timestamp", "2021-04-28T00:01:00Z").field("foo", true), null))
            );
            assertThat(
                exception.getMessage(),
                equalTo(
                    "[1:44] failed to parse field [foo] of type [long] in a time series document at "
                        + "[2021-04-28T00:01:00.000Z]. Preview of field's value: 'true'"
                )
            );
        }
    }

    public void testDeeplyNestedDocument() throws Exception {
        int depth = 20;

        DocumentMapper docMapper = createMapperService(Settings.builder().put(getIndexSettings()).build(), mapping(b -> {}))
            .documentMapper();
        // hits the mapping object depth limit (defaults to 20)
        DocumentParsingException mpe = expectThrows(DocumentParsingException.class, () -> docMapper.parse(source(b -> {
            for (int i = 0; i < depth; i++) {
                b.startObject("obj");
            }
            b.field("foo", 10);
            for (int i = 0; i < depth; i++) {
                b.endObject();
            }
        })));
        assertThat(mpe.getCause().getMessage(), containsString("Limit of mapping depth [20] has been exceeded due to object field"));

        // check that multiple-dotted field name underneath an object mapper with subobjects=false does not trigger this
        DocumentMapper docMapper2 = createMapperService(mappingNoSubobjects(xContentBuilder -> {})).documentMapper();

        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < depth; i++) {
            sb.append("obj.");
        }
        sb.append("foo");
        docMapper2.parse(source(b -> { b.field(sb.toString(), 10); }));
    }

    public void testSubobjectsFalseDocWithInnerObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics.service").field("type", "object").field("subobjects", false).endObject())
        );
        // service cannot hold subobjects, yet incoming docs may have objects in it, which are treated as if flat paths were provided
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics": {
                "service": {
                  "time" : {
                    "max" : 10,
                    "min" : 1
                  }
                },
                "object" : {
                  "field" : 5000
                }
              }
            }
            """));
        assertNull(parsedDocument.rootDoc().getField("metrics.service.time"));
        for (String s : Arrays.asList("metrics.service.time.max", "metrics.service.time.min", "metrics.object.field")) {
            assertThat(parsedDocument.rootDoc().getField(s), instanceOf(LongField.class));
        }
        ObjectMapper metrics = (ObjectMapper) parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot().getMapper("metrics");
        assertEquals(2, metrics.mappers.size());
        ObjectMapper object = (ObjectMapper) metrics.getMapper("object");
        assertThat(object.getMapper("field"), instanceOf(NumberFieldMapper.class));
        ObjectMapper service = (ObjectMapper) metrics.getMapper("service");
        assertNull(service.getMapper("time"));
        assertThat(service.getMapper("time.max"), instanceOf(NumberFieldMapper.class));
        assertThat(service.getMapper("time.min"), instanceOf(NumberFieldMapper.class));
    }

    public void testSubobjectsFalseRootWithInnerObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("subobjects", false);
            b.startObject("properties");
            {
                b.startObject("host.name");
                b.field("type", "keyword");
                b.endObject();
            }
            b.endObject();
        }));
        // the root cannot hold subobjects, yet incoming docs may have objects in it, which means that no intermediate objects are mapped
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "host" : {
                "name" : "localhost",
                "id" : "test"
              },
              "time" : 10,
              "time.max" : 1000,
              "time.min" : 1
            }
            """));
        assertThat(parsedDocument.rootDoc().getField("host.name"), instanceOf(KeywordFieldMapper.KeywordField.class));
        assertThat(parsedDocument.rootDoc().getField("host.id"), instanceOf(Field.class));
        for (String s : Arrays.asList("time", "time.min", "time.max")) {
            assertThat(parsedDocument.rootDoc().getField(s), instanceOf(LongField.class));
        }
        RootObjectMapper root = parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot();
        assertEquals(4, root.mappers.size());
        assertThat(root.getMapper("host.id"), instanceOf(TextFieldMapper.class));
        for (String s : Arrays.asList("time", "time.min", "time.max")) {
            assertThat(root.getMapper(s), instanceOf(NumberFieldMapper.class));
        }
    }

    public void testSubobjectsFalseRootAndChildWithInnerObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mappingNoSubobjects(xContentBuilder -> {}));
        ParsedDocument doc = mapper.parse(source("""
            {
              "time" : {
                "measured" : 10,
                "range" : {
                    "max" : 500,
                    "min" : 1
                },
                "all.time.high": 499
              }
            }
            """));

        Mapping mappingsUpdate = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mappingsUpdate);
        assertNull(mappingsUpdate.getRoot().getMapper("time"));
        assertNull(mappingsUpdate.getRoot().getMapper("time.range"));
        for (String s : Arrays.asList("time.measured", "time.range.min", "time.range.max", "time.all.time.high")) {
            assertThat(doc.rootDoc().getField(s), instanceOf(LongField.class));
        }
        for (String s : Arrays.asList("time.measured", "time.range.min", "time.range.max", "time.all.time.high")) {
            assertThat(mappingsUpdate.getRoot().getMapper(s), instanceOf(NumberFieldMapper.class));
        }
    }

    public void testSubobjectsFalseRootAndChildWithInnerObjectAndDottedNames() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mappingNoSubobjects(xContentBuilder -> {}));
        ParsedDocument doc = mapper.parse(source("""
            {
              "time.foo" : {
                "measured" : 10,
                "old.measure" : 9,
                "range.values" : {
                    "max" : 500,
                    "min" : 1,
                    "legacy.min": 2
                }
              }
            }
            """));
        for (String s : Arrays.asList(
            "time.foo.measured",
            "time.foo.old.measure",
            "time.foo.range.values.min",
            "time.foo.range.values.max",
            "time.foo.range.values.legacy.min"
        )) {
            assertThat(doc.rootDoc().getField(s), instanceOf(LongField.class));
        }

        Mapping mappingsUpdate = parseDynamicUpdate(doc.dynamicMappingsUpdate());
        assertNotNull(mappingsUpdate);

        for (String s : Arrays.asList(
            "time.foo.measured",
            "time.foo.old.measure",
            "time.foo.range.values.min",
            "time.foo.range.values.max",
            "time.foo.range.values.legacy.min"
        )) {
            assertThat(mappingsUpdate.getRoot().getMapper(s), instanceOf(NumberFieldMapper.class));
        }

    }

    public void testSubobjectsFalseRootMixedPaths() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("subobjects", false);
            b.startObject("properties");
            {
                b.startObject("service.host.name");
                b.field("type", "keyword");
                b.endObject();
            }
            b.endObject();
        }));
        // the root cannot hold subobjects, yet incoming docs may have objects in it. This verifies that different ways of
        // specifying the same path in a document are treated in the same way
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "service.time" : 100,
              "service" : {
                "time" : {
                  "min" : 1
                },
                "time.max" : 1000,
                "host" : {
                  "name" : "localhost"
                }
              },
              "service.time.avg" : 500
            }
            """));

        assertThat(parsedDocument.rootDoc().getField("service.host.name"), instanceOf(KeywordFieldMapper.KeywordField.class));
        for (String s : Arrays.asList("service.time", "service.time.min", "service.time.max", "service.time.avg")) {
            assertThat(parsedDocument.rootDoc().getField(s), instanceOf(LongField.class));
        }
        assertNotNull(parsedDocument.dynamicMappingsUpdate());
        RootObjectMapper root = parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot();
        assertEquals(4, root.mappers.size());
        for (String s : Arrays.asList("service.time", "service.time.min", "service.time.max", "service.time.avg")) {
            assertThat(root.getMapper(s), instanceOf(NumberFieldMapper.class));
        }
    }

    public void testSubobjectsFalseWithStrictDynamicSkipsDynamicForMappedPrefix() throws Exception {
        // Usage of dynamic=strict is important here, to test that DocumentParser#parseObjectDynamic(...) isn't invoked.
        // DocumentParser#parseObjectDynamic(...) fails because dynamic=strict.
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("subobjects", false).field("dynamic", "strict");
            b.startObject("properties");
            {
                b.startObject("host.name");
                b.field("type", "keyword");
                b.endObject();
            }
            b.endObject();
        }));

        // Object notation for a pre-mapped prefix must succeed. If parseObjectDynamic were
        // called for "host", strict mode would throw "dynamic introduction of [host]".
        ParsedDocument doc = mapper.parse(source("""
            { "host": { "name": "localhost" } }
            """));
        assertThat(doc.rootDoc().getField("host.name"), instanceOf(KeywordFieldMapper.KeywordField.class));
    }

    /**
     * An array of objects under a mapped prefix must reach the mapped dotted leaf, like a single object does, rather than being skipped by
     * dynamic:false or rejected by dynamic:strict. Covers an explicit subobjects:false root and the implicit one of a columnar index mode.
     */
    public void testSubobjectsFalseArrayOfObjectsUnderMappedPrefixNonDynamic() throws Exception {
        String dynamic = randomFrom("false", "strict");
        IndexVersion version = dynamic.equals("false") ? BEFORE_COLUMNAR_IGNORES_DYNAMIC_FALSE : IndexVersion.current();
        for (IndexMode indexMode : List.of(IndexMode.STANDARD, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            DocumentMapper mapper = createMapperService(version, settings, topMapping(b -> {
                b.field("dynamic", dynamic);
                if (indexMode == IndexMode.STANDARD) {
                    b.field("subobjects", false);
                }
                b.startObject("properties");
                {
                    // LOGSDB_COLUMNAR is a data-stream mode that requires @timestamp to be mapped.
                    b.startObject("@timestamp").field("type", "date").endObject();
                    b.startObject("o.k").field("type", "keyword").endObject();
                }
                b.endObject();
            })).documentMapper();

            List<String> values = randomList(1, 5, () -> randomAlphaOfLength(8));
            ParsedDocument doc = mapper.parse(columnarSource(b -> {
                b.startArray("o");
                for (String value : values) {
                    b.startObject().field("k", value).endObject();
                }
                b.endArray();
            }));

            assertFalse(indexMode + " must index the mapped leaf [o.k]", doc.rootDoc().getFields("o.k").isEmpty());

            if (indexMode == IndexMode.STANDARD) {
                assertThat(
                    doc.rootDoc().getFields("o.k").stream().map(f -> f.binaryValue().utf8ToString()).toList(),
                    containsInAnyOrder(values.toArray())
                );
            }

            // unmapped leaves inside the array elements still follow the dynamic setting
            SourceToParse unmapped = columnarSource(b -> b.startArray("o").startObject().field("other", "x").endObject().endArray());
            if (dynamic.equals("strict")) {
                DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(unmapped));
                assertThat(e.getMessage(), containsString("dynamic introduction of [o.other]"));
            } else {
                assertTrue(mapper.parse(unmapped).rootDoc().getFields("o.other").isEmpty());
            }
        }
    }

    public void testSubobjectsFalseWithStrictDynamicRejectsUnmappedPrefix() throws Exception {
        // Usage of dynamic=strict is important here, to test that invoking DocumentParser#parseObjectDynamic(...) fails.
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("subobjects", false).field("dynamic", "strict");
            b.startObject("properties");
            {
                b.startObject("host.name");
                b.field("type", "keyword");
                b.endObject();
            }
            b.endObject();
        }));

        // "env" has no mapped fields with it as a prefix, so the dynamic path is taken and strict rejects it.
        DocumentParsingException ex = expectThrows(DocumentParsingException.class, () -> mapper.parse(source("""
            { "env": { "name": "prod" } }
            """)));
        assertThat(ex.getMessage(), containsString("dynamic introduction of [env]"));
    }

    public void testSubobjectsFalseDocWithInnerObjectsNullValues() throws Exception {
        // null values are handled separately while parsing hence we want to make sure that the field paths are propagated correctly
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("metrics");
            {
                b.field("type", "object").field("subobjects", false);
                b.startObject("properties");
                {
                    b.startObject("service.time");
                    b.field("type", "long");
                    b.field("null_value", -1);
                    b.endObject();
                }
                {
                    b.startObject("service.time.max");
                    b.field("type", "long");
                    b.field("null_value", -1);
                    b.endObject();
                }
                {
                    b.startObject("service.time.min");
                    b.field("type", "long");
                    b.field("null_value", -1);
                    b.endObject();
                }
                {
                    b.startObject("service.time.avg");
                    b.field("type", "long");
                    b.field("null_value", -1);
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));

        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics": {
                "service.time" : null,
                "service": {
                  "time" : {
                    "min" : null
                  },
                  "time.max" : null
                },
                "service.time.avg" : null
              }
            }
            """));

        for (String s : Arrays.asList(
            "metrics.service.time",
            "metrics.service.time.min",
            "metrics.service.time.max",
            "metrics.service.time.avg"
        )) {
            assertThat(parsedDocument.rootDoc().getField(s), instanceOf(LongField.class));
        }
        assertNull(parsedDocument.dynamicMappingsUpdate());
    }

    public void testSubobjectsFalseDocsWithInnerObjectMappedAsFieldThatCanParseNativalyObjects() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("metrics");
            {
                b.field("type", "object").field("subobjects", false);
                b.startObject("properties");
                {
                    b.startObject("service.location");
                    b.field("type", "geo_point");
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics": {
                "service.location" : {
                    "lat": 41.12,
                    "lon": -71.34
                  }
              }
            }
            """));
        IndexableField location = parsedDocument.rootDoc().getField("metrics.service.location");
        assertNotNull(location);
        assertNull(parsedDocument.rootDoc().getField("metrics.service.location.lat"));
        assertNull(parsedDocument.rootDoc().getField("metrics.service.location.lon"));
        assertTrue(location instanceof GeoPointFieldMapper.LatLonPointWithDocValues);
        Mapper locationMapper = mapper.mappers().getMapper("metrics.service.location");
        assertNotNull(locationMapper);
        assertTrue(locationMapper instanceof GeoPointFieldMapper);
    }

    public void testSubobjectsFalseDocsWithInnerObjectMappedAsNonObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("metrics");
            {
                b.field("type", "object").field("subobjects", false);
                b.startObject("properties");
                {
                    b.startObject("service.time");
                    b.field("type", "long");
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics": {
                "service.time" : {
                  "min" : 1
                }
              }
            }
            """));
        assertThat(parsedDocument.rootDoc().getField("metrics.service.time.min"), instanceOf(LongField.class));
        assertNotNull(parsedDocument.dynamicMappingsUpdate());
        RootObjectMapper root = parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot();
        assertEquals(1, root.mappers.size());
        ObjectMapper metrics = (ObjectMapper) root.getMapper("metrics");
        assertNotNull(metrics);
        assertThat((FieldMapper) metrics.getMapper("service.time.min"), instanceOf(NumberFieldMapper.class));
    }

    public void testSubobjectsFalseDocsWithMultipleInnerObjectMappedAsNonObject() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("metrics");
            {
                b.field("type", "object").field("subobjects", false);
                b.startObject("properties");
                {
                    b.startObject("service.time");
                    b.field("type", "long");
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics": {
                "service.time" : {
                  "current" : {
                    "min" : 1,
                    "max" : 10
                  }
                }
              }
            }
            """));
        assertNull(parsedDocument.rootDoc().getField("metrics.service.time"));
        assertThat(parsedDocument.rootDoc().getField("metrics.service.time.current.min"), instanceOf(LongField.class));
        assertThat(parsedDocument.rootDoc().getField("metrics.service.time.current.max"), instanceOf(LongField.class));
        assertNotNull(parsedDocument.dynamicMappingsUpdate());
        RootObjectMapper root = parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot();
        assertEquals(1, root.mappers.size());
        Mapper metrics = root.getMapper("metrics");
        assertNotNull(metrics);
        assertThat(((ObjectMapper) metrics).getMapper("service.time.current.min"), instanceOf(NumberFieldMapper.class));
        assertThat(((ObjectMapper) metrics).getMapper("service.time.current.max"), instanceOf(NumberFieldMapper.class));
    }

    public void testSubobjectsFalseDocsWithInnerObjectThatCanBeParsedNatively() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("metrics");
            {
                b.field("type", "object").field("subobjects", false);
                b.startObject("properties");
                {
                    b.startObject("service.location");
                    b.field("type", "geo_point");
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        }));
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics": {
                "service.location" : {
                  "lat" : 42.3,
                  "lon" : 71.2
                }
              }
            }
            """));
        assertNull(parsedDocument.rootDoc().getField("metrics.service.location.lat"));
        assertNull(parsedDocument.rootDoc().getField("metrics.service.location.lon"));
        assertThat(
            parsedDocument.rootDoc().getField("metrics.service.location"),
            instanceOf(GeoPointFieldMapper.LatLonPointWithDocValues.class)
        );
        assertThat(mapper.mappers().getMapper("metrics.service.location"), instanceOf(GeoPointFieldMapper.class));
    }

    public void testSubobjectsFalseArrayOfObjectsMixedPaths() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics": [
                {
                  "service" : {
                    "time" : {
                      "max" : 1000
                    }
                  }
                },
                {
                  "service.time" : {
                    "min" : 1
                  }
                },
                {
                  "service.time" : 100
                },
                {
                  "service" : {
                    "time.avg" : 500
                  }
                }
              ]
            }
            """));

        for (String s : Arrays.asList(
            "metrics.service.time",
            "metrics.service.time.min",
            "metrics.service.time.max",
            "metrics.service.time.avg"
        )) {
            assertThat(parsedDocument.rootDoc().getField(s), instanceOf(LongField.class));
        }

        assertNotNull(parsedDocument.dynamicMappingsUpdate());
        RootObjectMapper root = parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot();
        assertEquals(1, root.mappers.size());
        ObjectMapper metrics = (ObjectMapper) root.getMapper("metrics");
        assertEquals(4, metrics.mappers.size());
        for (String s : Arrays.asList("service.time", "service.time.min", "service.time.max", "service.time.avg")) {
            assertThat(metrics.getMapper(s), instanceOf(NumberFieldMapper.class));
        }
    }

    public void testSubobjectsFalseArrayMixedContent() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            mapping(b -> b.startObject("metrics").field("type", "object").field("subobjects", false).endObject())
        );
        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics.service.time": [
                1,
                {
                  "max" : 2
                }
              ]
            }
            """));

        for (String s : Arrays.asList("metrics.service.time", "metrics.service.time.max")) {
            assertThat(parsedDocument.rootDoc().getField(s), instanceOf(LongField.class));
        }

        assertNotNull(parsedDocument.dynamicMappingsUpdate());
        RootObjectMapper root = parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot();
        assertEquals(1, root.mappers.size());
        ObjectMapper metrics = (ObjectMapper) root.getMapper("metrics");
        assertEquals(2, metrics.mappers.size());
        for (String s : Arrays.asList("service.time", "service.time.max")) {
            assertThat(metrics.getMapper(s), instanceOf(NumberFieldMapper.class));
        }
    }

    public void testSubobjectsFalseDocsWithGeoPointFromDynamicTemplate() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                b.startObject("location");
                {
                    b.field("match", "location");
                    b.startObject("mapping");
                    {
                        b.field("type", "geo_point");
                    }
                    b.endObject();
                }
                b.endObject();
                b.endObject();
            }
            b.endArray();
            b.field("subobjects", false);

        }));

        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "location" : {
                "lat": 41.12,
                "lon": -71.34
              }
            }
            """));

        assertThat(parsedDocument.rootDoc().getField("location"), instanceOf(GeoPointFieldMapper.LatLonPointWithDocValues.class));
        RootObjectMapper root = parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot();
        assertEquals(1, root.mappers.size());
        assertThat(root.getMapper("location"), instanceOf(GeoPointFieldMapper.class));
        assertNotNull(parsedDocument.dynamicMappingsUpdate());
    }

    /**
     * When subobjects are disabled, an intermediate object that matches no dynamic template is auto-flattened:
     * its children are mapped as leaf fields prefixed with the object's name.
     */
    public void testSubobjectsFalseObjectWithNoMatchingDynamicTemplateIsFlattened() throws Exception {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.startArray("dynamic_templates");
            {
                b.startObject();
                b.startObject("timestamps");
                {
                    b.field("match", "timestamp");
                    b.startObject("mapping");
                    {
                        b.field("type", "date");
                    }
                    b.endObject();
                }
                b.endObject();
                b.endObject();
            }
            b.endArray();
            b.field("subobjects", false);
        }));

        ParsedDocument parsedDocument = mapper.parse(source("""
            {
              "metrics" : {
                "cpu": 1.5,
                "memory": 2.0
              }
            }
            """));

        // The intermediate "metrics" object must not appear as a mapper; its children are flattened.
        RootObjectMapper root = parseDynamicUpdate(parsedDocument.dynamicMappingsUpdate()).getRoot();
        assertNull(root.getMapper("metrics"));
        assertThat(root.getMapper("metrics.cpu"), instanceOf(NumberFieldMapper.class));
        assertThat(root.getMapper("metrics.memory"), instanceOf(NumberFieldMapper.class));
        assertNotNull(parsedDocument.rootDoc().getField("metrics.cpu"));
        assertNotNull(parsedDocument.rootDoc().getField("metrics.memory"));
    }

    public void testSubobjectsFalseIngestDifferentObjectsRepresentation() throws Exception {
        DocumentMapper mapper = createDocumentMapper(mappingNoSubobjects(b -> {}));

        ParsedDocument doc1 = mapper.parse(new SourceToParse("1", new BytesArray("""
            {
              "foo": {
                "bar": {
                  "baz" : {
                    "max" : 10,
                    "min" : 1
                  }
                }
              }
            }
            """), XContentType.JSON));
        ParsedDocument doc2 = mapper.parse(new SourceToParse("2", new BytesArray("""
            {
              "foo": {
                "bar.baz" : {
                  "max" : 10,
                  "min" : 1
                }
              }
            }
            """), XContentType.JSON));
        ParsedDocument doc3 = mapper.parse(new SourceToParse("3", new BytesArray("""
            {
              "foo.bar.baz": {
                "max" : 10,
                "min" : 1
              }
            }
            """), XContentType.JSON));
        ParsedDocument doc4 = mapper.parse(new SourceToParse("4", new BytesArray("""
            {
              "foo.bar.baz.max" : 10,
              "foo.bar.baz.min" : 1
            }
            """), XContentType.JSON));

        for (ParsedDocument doc : Arrays.asList(doc1, doc2, doc3, doc4)) {
            assertNotNull(doc.dynamicMappingsUpdate());
            for (String s : Arrays.asList("foo.bar.baz.max", "foo.bar.baz.min")) {
                assertThat(doc.rootDoc().getField(s), instanceOf(LongField.class));
                assertThat(parseDynamicUpdate(doc.dynamicMappingsUpdate()).getRoot().getMapper(s), instanceOf(NumberFieldMapper.class));

            }
        }
    }

    public void testArrayObjectsLimitAtExactLimit() throws Exception {
        int limit = 3;
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), limit).build(),
            mapping(b -> {})
        ).documentMapper();

        mapper.parse(source(b -> {
            b.startArray("array");
            for (int i = 0; i < limit; i++) {
                b.startObject().field("value", i).endObject();
            }
            b.endArray();
        }));
    }

    public void testArrayObjectsLimitExceeded() throws Exception {
        int limit = 3;
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), limit).build(),
            mapping(b -> {})
        ).documentMapper();

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startArray("array");
            for (int i = 0; i < limit + 1; i++) {
                b.startObject().field("value", i).endObject();
            }
            b.endArray();
        })));
        assertThat(
            e.getMessage(),
            containsString(
                "The total number of objects across all arrays in the document has exceeded the allowed limit of [" + limit + "]"
            )
        );
    }

    public void testArrayObjectsLimitWithMixedMappedAndDynamicFields() throws Exception {
        int limit = 3;
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), limit).build(),
            mapping(b -> {
                b.startObject("array").startObject("properties");
                b.startObject("value").field("type", "integer").endObject();
                b.endObject().endObject();
            })
        ).documentMapper();

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startArray("array");
            for (int i = 0; i < limit + 1; i++) {
                b.startObject().field("value", i).endObject();
            }
            b.endArray();
        })));
        assertThat(
            e.getMessage(),
            containsString(
                "The total number of objects across all arrays in the document has exceeded the allowed limit of [" + limit + "]"
            )
        );
    }

    public void testArrayObjectsLimitNestedArraysCountCumulatively() throws Exception {
        int limit = 2;
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), limit).build(),
            mapping(b -> {})
        ).documentMapper();

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startObject("outer");
            b.startArray("a");
            for (int i = 0; i < limit; i++) {
                b.startObject().field("v", i).endObject();
            }
            b.endArray();
            b.startArray("b");
            for (int i = 0; i < limit; i++) {
                b.startObject().field("v", i).endObject();
            }
            b.endArray();
            b.endObject();
        })));
        assertThat(
            e.getMessage(),
            containsString(
                "The total number of objects across all arrays in the document has exceeded the allowed limit of [" + limit + "]"
            )
        );
    }

    public void testArrayObjectsLimitSiblingArraysCountCumulatively() throws Exception {
        int limit = 2;
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), limit).build(),
            mapping(b -> {})
        ).documentMapper();

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startArray("arrayA");
            for (int i = 0; i < limit; i++) {
                b.startObject().field("v", i).endObject();
            }
            b.endArray();
            b.startArray("arrayB");
            b.startObject().field("v", 0).endObject();
            b.endArray();
        })));
        assertThat(
            e.getMessage(),
            containsString(
                "The total number of objects across all arrays in the document has exceeded the allowed limit of [" + limit + "]"
            )
        );
    }

    public void testArrayObjectsLimitDeeplyNestedArraysCountCumulatively() throws Exception {
        int limit = 3;
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), limit).build(),
            mapping(b -> {})
        ).documentMapper();

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startArray("outer");
            for (int i = 0; i < 2; i++) {
                b.startArray();
                for (int j = 0; j < limit; j++) {
                    b.startObject().field("v", j).endObject();
                }
                b.endArray();
            }
            b.endArray();
        })));
        assertThat(
            e.getMessage(),
            containsString(
                "The total number of objects across all arrays in the document has exceeded the allowed limit of [" + limit + "]"
            )
        );
    }

    public void testArrayObjectsLimitEmptyArrayAccepted() throws Exception {
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), 1).build(),
            mapping(b -> {})
        ).documentMapper();

        mapper.parse(source(b -> {
            b.startArray("array");
            b.endArray();
        }));
    }

    public void testArrayObjectsLimitRejectsNonPositiveValues() {

        for (long invalid : new long[] { 0L, -1L, Long.MIN_VALUE }) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.get(
                    Settings.builder().put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), invalid).build()
                )
            );
            assertThat(e.getMessage(), containsString(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey()));
        }
    }

    public void testArrayObjectsLimitAcceptsUnboundedSentinel() throws Exception {
        DocumentMapper mapper = createMapperService(
            Settings.builder()
                .put(getIndexSettings())
                .put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), Long.MAX_VALUE)
                .build(),
            mapping(b -> {})
        ).documentMapper();

        mapper.parse(source(b -> {
            b.startArray("array");
            for (int i = 0; i < 1000; i++) {
                b.startObject().field("value", i).endObject();
            }
            b.endArray();
        }));
    }

    public void testArrayObjectsLimitAppliesToNestedObjectArrays() throws Exception {
        int limit = 2;
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), limit).build(),
            mapping(b -> {
                b.startObject("children");
                b.field("type", "nested");
                b.endObject();
            })
        ).documentMapper();

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startArray("children");
            for (int i = 0; i < limit + 1; i++) {
                b.startObject().field("value", i).endObject();
            }
            b.endArray();
        })));
        assertThat(
            e.getMessage(),
            containsString(
                "The total number of objects across all arrays in the document has exceeded the allowed limit of [" + limit + "]"
            )
        );
    }

    public void testArrayObjectsLimitIsIndependentOfNestedDocsLimit() throws Exception {
        int arrayLimit = 5;
        DocumentMapper mapper = createMapperService(
            Settings.builder()
                .put(getIndexSettings())
                .put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), arrayLimit)
                .put(MapperService.INDEX_MAPPING_NESTED_DOCS_LIMIT_SETTING.getKey(), 1000L)
                .build(),
            mapping(b -> {
                b.startObject("children");
                b.field("type", "nested");
                b.endObject();
            })
        ).documentMapper();

        mapper.parse(source(b -> {
            b.startArray("children");
            for (int i = 0; i < arrayLimit; i++) {
                b.startObject().field("value", i).endObject();
            }
            b.endArray();
        }));
    }

    public void testArrayObjectsLimitCountsCopyToDestinations() throws Exception {
        int limit = 2;
        DocumentMapper mapper = createMapperService(
            Settings.builder().put(getIndexSettings()).put(MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING.getKey(), limit).build(),
            mapping(b -> {
                b.startObject("source");
                b.field("type", "object");
                b.startObject("properties");
                b.startObject("value").field("type", "keyword").field("copy_to", "destination").endObject();
                b.endObject();
                b.endObject();
                b.startObject("destination").field("type", "keyword").endObject();
            })
        ).documentMapper();

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {
            b.startArray("source");
            for (int i = 0; i < limit + 1; i++) {
                b.startObject().field("value", "v" + i).endObject();
            }
            b.endArray();
        })));
        assertThat(
            e.getMessage(),
            containsString(
                "The total number of objects across all arrays in the document has exceeded the allowed limit of [" + limit + "]"
            )
        );
    }

    /**
     * Verifies that keyword array order inside a logsdb object array is preserved. In logsdb,
     * source_keep defaults to ARRAYS for object mappers, causing addIgnoredFieldFromContext at the
     * object array level. The keyword's offset recording must still work correctly within this context.
     */
    public void testSyntheticSourceKeywordArrayInsideLogsdbObjectArray() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), "logsdb").build();
        DocumentMapper mapper = createMapperService(
            settings,
            mapping(
                b -> b.startObject("obj")
                    .field("type", "object")
                    .startObject("properties")
                    .startObject("kw")
                    .field("type", "keyword")
                    .endObject()
                    .endObject()
                    .endObject()
            )
        ).documentMapper();

        String result = syntheticSource(mapper, b -> {
            b.startArray("obj");
            {
                b.startObject();
                b.array("kw", "b", "a");
                b.endObject();
            }
            b.endArray();
            b.field("@timestamp", "2024-01-01T00:00:00Z");
        });
        assertThat(result, containsString("\"kw\":[\"b\",\"a\"]"));
    }

    /**
     * Verifies that keyword array order is preserved inside a logsdb-like object array
     * when the keyword array contains a trailing nested empty array. The trailing empty
     * array causes maybeRecordEmptyArray to create offset metadata. With addIgnoredFieldFromContext
     * storing per-value data for fields with native offset support (our fix), the _ignored_source
     * at the object level faithfully preserves both the keyword values and the empty sub-array.
     */
    public void testSyntheticSourceKeywordArrayWithTrailingEmptyArrayInObjectArray() throws IOException {
        Settings settings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.mapping.synthetic_source_keep", "arrays")
            .build();
        DocumentMapper mapper = createMapperService(
            settings,
            mapping(
                b -> b.startObject("obj")
                    .field("type", "object")
                    .startObject("properties")
                    .startObject("kw")
                    .field("type", "keyword")
                    .endObject()
                    .endObject()
                    .endObject()
            )
        ).documentMapper();

        String result = syntheticSource(mapper, b -> {
            b.startArray("obj");
            {
                b.startObject();
                b.startArray("kw");
                b.value("b");
                b.value("a");
                b.startArray().endArray();
                b.endArray();
                b.endObject();
            }
            b.endArray();
        });
        assertThat(result, containsString("\"kw\":[\"b\",\"a\",[]]"));
    }

    /**
     * Verifies that parseObject restores immediateXContentParent after parsing a flattened object
     * element in a keyword array. With subobjects=false, objects in a keyword array are flattened
     * rather than rejected. Without restoring the parent, subsequent value elements in the same
     * array see START_OBJECT instead of START_ARRAY, preventing offset recording.
     */
    public void testSyntheticSourceKeywordArrayWithFlattenedObjectRestoresParent() throws IOException {
        Settings settings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.mapping.synthetic_source_keep", "arrays")
            .build();
        DocumentMapper mapper = createMapperService(
            settings,
            mapping(
                b -> b.startObject("parent")
                    .field("type", "object")
                    .field("subobjects", false)
                    .startObject("properties")
                    .startObject("kw")
                    .field("type", "keyword")
                    .endObject()
                    .startObject("kw.sub")
                    .field("type", "keyword")
                    .endObject()
                    .endObject()
                    .endObject()
            )
        ).documentMapper();

        String result = syntheticSource(mapper, b -> {
            b.startObject("parent");
            b.startArray("kw");
            b.startObject().field("sub", "x").endObject();
            b.value("b");
            b.value("a");
            b.endArray();
            b.endObject();
        });
        assertThat(result, containsString("\"kw\":[\"b\",\"a\"]"));
    }

    /**
     * Mapper plugin providing a mock metadata field mapper implementation that supports setting its value
     */
    private static final class DocumentParserTestsPlugin extends Plugin implements MapperPlugin {
        /**
         * A mock metadata field mapper that supports being set from the document source.
         */
        private static final class MockMetadataMapper extends MetadataFieldMapper {
            private static final String CONTENT_TYPE = "_mock_metadata";
            private static final String FIELD_NAME = "_mock_metadata";

            protected MockMetadataMapper() {
                super(new KeywordFieldMapper.KeywordFieldType(FIELD_NAME));
            }

            @Override
            protected void parseCreateField(DocumentParserContext context) throws IOException {
                if (context.parser().currentToken() == XContentParser.Token.VALUE_STRING) {
                    context.doc().add(new StringField(FIELD_NAME, context.parser().text(), Field.Store.YES));
                } else {
                    throw new IllegalArgumentException("Field [" + fieldType().name() + "] must be a string.");
                }
            }

            @Override
            protected String contentType() {
                return CONTENT_TYPE;
            }

            @Override
            protected SyntheticSourceSupport syntheticSourceSupport() {
                return new SyntheticSourceSupport.Native(() -> new StringStoredFieldFieldLoader(fullPath(), leafName()) {
                    @Override
                    protected void write(XContentBuilder b, Object value) throws IOException {
                        BytesRef ref = (BytesRef) value;
                        b.utf8Value(ref.bytes, ref.offset, ref.length);
                    }
                });
            }

            private static final TypeParser PARSER = new FixedTypeParser(c -> new MockMetadataMapper());
        }

        @Override
        public Map<String, MetadataFieldMapper.TypeParser> getMetadataMappers() {
            return Collections.singletonMap(MockMetadataMapper.CONTENT_TYPE, MockMetadataMapper.PARSER);
        }

        @Override
        public Map<String, RuntimeField.Parser> getRuntimeFields() {
            return Collections.singletonMap("test-composite", new RuntimeField.Parser(n -> new RuntimeField.Builder(n) {
                @Override
                protected RuntimeField createRuntimeField(MappingParserContext parserContext) {
                    return new TestRuntimeField(
                        n,
                        List.of(
                            new TestRuntimeField.TestRuntimeFieldType(n + ".foo", KeywordFieldMapper.CONTENT_TYPE),
                            new TestRuntimeField.TestRuntimeFieldType(n + ".bar", KeywordFieldMapper.CONTENT_TYPE)
                        )
                    );
                }

                @Override
                protected RuntimeField createChildRuntimeField(
                    MappingParserContext parserContext,
                    String parentName,
                    Function<SearchLookup, CompositeFieldScript.LeafFactory> parentScriptFactory,
                    OnScriptError onScriptError
                ) {
                    throw new UnsupportedOperationException();
                }
            }));
        }
    }
}
