/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.MapperService.MergeReason;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class RootObjectMapperTests extends MapperServiceTestCase {

    public void testNumericDetection() throws Exception {
        MergeReason reason = randomFrom(MergeReason.MAPPING_UPDATE, MergeReason.INDEX_TEMPLATE);
        String mapping = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .field("numeric_detection", false)
                .endObject()
                .endObject()
        );
        MapperService mapperService = createMapperService(mapping);
        assertEquals(mapping, mapperService.documentMapper().mappingSource().toString());

        // update with a different explicit value
        String mapping2 = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .field("numeric_detection", true)
                .endObject()
                .endObject()
        );
        merge(mapperService, reason, mapping2);
        assertEquals(mapping2, mapperService.documentMapper().mappingSource().toString());

        // update with an implicit value: no change
        String mapping3 = Strings.toString(
            XContentFactory.jsonBuilder().startObject().startObject(MapperService.SINGLE_MAPPING_NAME).endObject().endObject()
        );
        merge(mapperService, reason, mapping3);
        assertEquals(mapping2, mapperService.documentMapper().mappingSource().toString());
    }

    public void testDateDetection() throws Exception {
        MergeReason reason = randomFrom(MergeReason.MAPPING_UPDATE, MergeReason.INDEX_TEMPLATE);
        String mapping = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .field("date_detection", true)
                .endObject()
                .endObject()
        );
        MapperService mapperService = createMapperService(mapping);
        assertEquals(mapping, mapperService.documentMapper().mappingSource().toString());

        // update with a different explicit value
        String mapping2 = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .field("date_detection", false)
                .endObject()
                .endObject()
        );
        merge(mapperService, reason, mapping2);
        assertEquals(mapping2, mapperService.documentMapper().mappingSource().toString());

        // update with an implicit value: no change
        String mapping3 = Strings.toString(
            XContentFactory.jsonBuilder().startObject().startObject(MapperService.SINGLE_MAPPING_NAME).endObject().endObject()
        );
        merge(mapperService, reason, mapping3);
        assertEquals(mapping2, mapperService.documentMapper().mappingSource().toString());
    }

    public void testDateFormatters() throws Exception {
        MergeReason reason = randomFrom(MergeReason.MAPPING_UPDATE, MergeReason.INDEX_TEMPLATE);
        String mapping = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .field("dynamic_date_formats", Collections.singletonList("yyyy-MM-dd"))
                .endObject()
                .endObject()
        );
        MapperService mapperService = createMapperService(mapping);
        assertEquals(mapping, mapperService.documentMapper().mappingSource().toString());

        // no update if formatters are not set explicitly
        String mapping2 = Strings.toString(
            XContentFactory.jsonBuilder().startObject().startObject(MapperService.SINGLE_MAPPING_NAME).endObject().endObject()
        );
        merge(mapperService, reason, mapping2);
        assertEquals(mapping, mapperService.documentMapper().mappingSource().toString());

        String mapping3 = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .field("dynamic_date_formats", Collections.emptyList())
                .endObject()
                .endObject()
        );
        merge(mapperService, reason, mapping3);
        assertEquals(mapping3, mapperService.documentMapper().mappingSource().toString());
    }

    public void testIllegalFormatField() throws Exception {
        String dynamicMapping = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .startArray("dynamic_date_formats")
                .startArray()
                .value("test_format")
                .endArray()
                .endArray()
                .endObject()
                .endObject()
        );
        String mapping = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .startArray("date_formats")
                .startArray()
                .value("test_format")
                .endArray()
                .endArray()
                .endObject()
                .endObject()
        );
        for (String m : Arrays.asList(mapping, dynamicMapping)) {
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(m));
            assertEquals("Failed to parse mapping: Invalid format: [[test_format]]: expected string value", e.getMessage());
        }
    }

    public void testRuntimeSection() throws IOException {
        String mapping = Strings.toString(runtimeMapping(builder -> {
            builder.startObject("field1").field("type", "double").endObject();
            builder.startObject("field2").field("type", "date").endObject();
            builder.startObject("field3").field("type", "ip").endObject();
        }));
        MapperService mapperService = createMapperService(mapping);
        assertEquals(mapping, mapperService.documentMapper().mappingSource().toString());
        assertEquals(3, mapperService.documentMapper().mapping().getRoot().getTotalFieldsCount());
    }

    public void testRuntimeSectionRejectedUpdate() throws IOException {
        MapperService mapperService;
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc");
            builder.startObject("runtime");
            builder.startObject("field").field("type", "long").endObject();
            builder.endObject();
            builder.startObject("properties");
            builder.startObject("concrete").field("type", "keyword").endObject();
            builder.endObject();
            builder.endObject().endObject();
            mapperService = createMapperService(builder);
            assertEquals(Strings.toString(builder), mapperService.documentMapper().mappingSource().toString());
            MappedFieldType concrete = mapperService.fieldType("concrete");
            assertThat(concrete, instanceOf(KeywordFieldMapper.KeywordFieldType.class));
            MappedFieldType field = mapperService.fieldType("field");
            assertThat(field, instanceOf(LongScriptFieldType.class));
        }
        {
            XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc");
            builder.startObject("runtime");
            builder.startObject("another_field").field("type", "geo_point").endObject();
            builder.endObject();
            builder.startObject("properties");
            // try changing the type of the existing concrete field, so that merge fails
            builder.startObject("concrete").field("type", "text").endObject();
            builder.endObject();
            builder.endObject().endObject();

            expectThrows(IllegalArgumentException.class, () -> merge(mapperService, builder));

            // make sure that the whole rejected update, including changes to runtime fields, has not been applied
            MappedFieldType concrete = mapperService.fieldType("concrete");
            assertThat(concrete, instanceOf(KeywordFieldMapper.KeywordFieldType.class));
            MappedFieldType field = mapperService.fieldType("field");
            assertThat(field, instanceOf(LongScriptFieldType.class));
            assertNull(mapperService.fieldType("another_field"));
            assertEquals("""
                {"_doc":{"runtime":{"field":{"type":"long"}},\
                "properties":{"concrete":{"type":"keyword"}}}}""", mapperService.documentMapper().mappingSource().string());
        }
    }

    public void testRuntimeSectionMerge() throws IOException {
        MapperService mapperService;
        {
            String mapping = Strings.toString(fieldMapping(b -> b.field("type", "keyword")));
            mapperService = createMapperService(mapping);
            assertEquals(mapping, mapperService.documentMapper().mappingSource().toString());
            MappedFieldType field = mapperService.fieldType("field");
            assertThat(field, instanceOf(KeywordFieldMapper.KeywordFieldType.class));
        }
        LongScriptFieldType field2;
        {
            String mapping = Strings.toString(runtimeMapping(builder -> {
                builder.startObject("field").field("type", "keyword").endObject();
                builder.startObject("field2").field("type", "long").endObject();
            }));
            merge(mapperService, mapping);
            // field overrides now the concrete field already defined
            KeywordScriptFieldType field = (KeywordScriptFieldType) mapperService.fieldType("field");
            assertEquals(KeywordFieldMapper.CONTENT_TYPE, field.typeName());
            field2 = (LongScriptFieldType) mapperService.fieldType("field2");
            assertEquals(NumberFieldMapper.NumberType.LONG.typeName(), field2.typeName());
        }
        {
            String mapping = Strings.toString(
                runtimeMapping(
                    // the existing runtime field gets updated
                    builder -> builder.startObject("field").field("type", "double").endObject()
                )
            );
            merge(mapperService, mapping);
            DoubleScriptFieldType field = (DoubleScriptFieldType) mapperService.fieldType("field");
            assertEquals(NumberFieldMapper.NumberType.DOUBLE.typeName(), field.typeName());
            LongScriptFieldType field2Updated = (LongScriptFieldType) mapperService.fieldType("field2");
            assertEquals(field2.typeName(), field2Updated.typeName());
        }
        {
            String mapping = Strings.toString(mapping(builder -> builder.startObject("concrete").field("type", "keyword").endObject()));
            merge(mapperService, mapping);
            DoubleScriptFieldType field = (DoubleScriptFieldType) mapperService.fieldType("field");
            assertEquals(NumberFieldMapper.NumberType.DOUBLE.typeName(), field.typeName());
            LongScriptFieldType field2Updated = (LongScriptFieldType) mapperService.fieldType("field2");
            assertEquals(field2.typeName(), field2Updated.typeName());
            MappedFieldType concrete = mapperService.fieldType("concrete");
            assertThat(concrete, instanceOf(KeywordFieldMapper.KeywordFieldType.class));
        }
        {
            String mapping = Strings.toString(runtimeMapping(builder -> builder.startObject("field3").field("type", "date").endObject()));
            merge(mapperService, mapping);
            assertEquals(XContentHelper.stripWhitespace("""
                {
                  "_doc": {
                    "runtime": {
                      "field": {
                        "type": "double"
                      },
                      "field2": {
                        "type": "long"
                      },
                      "field3": {
                        "type": "date"
                      }
                    },
                    "properties": {
                      "concrete": {
                        "type": "keyword"
                      },
                      "field": {
                        "type": "keyword"
                      }
                    }
                  }
                }"""), mapperService.documentMapper().mappingSource().toString());
        }
        {
            // remove a runtime field
            String mapping = Strings.toString(runtimeMapping(builder -> builder.nullField("field3")));
            merge(mapperService, mapping);
            assertEquals(XContentHelper.stripWhitespace("""
                {
                  "_doc": {
                    "runtime": {
                      "field": {
                        "type": "double"
                      },
                      "field2": {
                        "type": "long"
                      }
                    },
                    "properties": {
                      "concrete": {
                        "type": "keyword"
                      },
                      "field": {
                        "type": "keyword"
                      }
                    }
                  }
                }"""), mapperService.documentMapper().mappingSource().toString());
        }
    }

    public void testRuntimeSectionNonRuntimeType() throws IOException {
        XContentBuilder mapping = runtimeFieldMapping(builder -> builder.field("type", "unknown"));
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(mapping));
        assertEquals(
            "Failed to parse mapping: The mapper type [unknown] declared on runtime field [field] does not exist."
                + " It might have been created within a future version or requires a plugin to be installed. Check the documentation.",
            e.getMessage()
        );
    }

    public void testRuntimeSectionHandlerNotFound() throws IOException {
        XContentBuilder mapping = runtimeFieldMapping(builder -> builder.field("type", "unknown"));
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(mapping));
        assertEquals(
            "Failed to parse mapping: The mapper type [unknown] declared on runtime field [field] does not exist."
                + " It might have been created within a future version or requires a plugin to be installed. Check the documentation.",
            e.getMessage()
        );
    }

    public void testRuntimeSectionMissingType() throws IOException {
        XContentBuilder mapping = runtimeFieldMapping(builder -> {});
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(mapping));
        assertEquals("Failed to parse mapping: No type specified for runtime field [field]", e.getMessage());
    }

    public void testRuntimeSectionWrongFormat() throws IOException {
        XContentBuilder mapping = runtimeMapping(builder -> builder.field("field", 123));
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(mapping));
        assertEquals(
            "Failed to parse mapping: Expected map for runtime field [field] definition but got a java.lang.Integer",
            e.getMessage()
        );
    }

    public void testRuntimeSectionRemainingField() throws IOException {
        XContentBuilder mapping = runtimeFieldMapping(builder -> builder.field("type", "keyword").field("unsupported", "value"));
        MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(mapping));
        assertEquals("Failed to parse mapping: unknown parameter [unsupported] on runtime field [field] of type [keyword]", e.getMessage());
    }

    public void testEmptyType() throws Exception {
        String mapping = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject("")
                .startObject("properties")
                .startObject("name")
                .field("type", "text")
                .endObject()
                .endObject()
                .endObject()
                .endObject()
        );

        // Empty name not allowed in index created after 5.0
        Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(mapping));
        assertThat(e.getMessage(), containsString("type cannot be an empty string"));
    }

    public void testWithRootObjectMapperNamespaceValidator() throws Exception {
        String errorMessage = "error 1234";
        String disallowed = "_project";
        RootObjectMapperNamespaceValidator validator = new TestRootObjectMapperNamespaceValidator(disallowed, errorMessage);

        String notNested = """
            {
                "_doc": {
                    "properties": {
                        "<FIELD_NAME>": {
                            "type": "<TYPE>"
                        }
                    }
                }
            }""";

        // _project should fail, regardless of type
        {
            String json = notNested.replace("<FIELD_NAME>", disallowed);

            String keyword = json.replace("<TYPE>", "keyword");
            Exception e = expectThrows(IllegalArgumentException.class, () -> createMapperServiceWithNamespaceValidator(keyword, validator));
            assertThat(e.getMessage(), equalTo(errorMessage));

            String text = json.replace("<TYPE>", "text");
            e = expectThrows(IllegalArgumentException.class, () -> createMapperServiceWithNamespaceValidator(text, validator));
            assertThat(e.getMessage(), equalTo(errorMessage));

            String object = json.replace("<TYPE>", "object");
            e = expectThrows(IllegalArgumentException.class, () -> createMapperServiceWithNamespaceValidator(object, validator));
            assertThat(e.getMessage(), equalTo(errorMessage));
        }

        // _project.subfield should fail
        {
            String json = notNested.replace("<FIELD_NAME>", disallowed + ".subfield")
                .replace("<TYPE>", randomFrom("text", "keyword", "object"));
            Exception e = expectThrows(IllegalArgumentException.class, () -> createMapperServiceWithNamespaceValidator(json, validator));
            assertThat(e.getMessage(), equalTo(errorMessage));
        }

        // _projectx should pass
        {
            String json = notNested.replace("<FIELD_NAME>", disallowed + "x").replace("<TYPE>", randomFrom("text", "keyword", "object"));
            MapperService mapperService = createMapperServiceWithNamespaceValidator(json, validator);
            assertNotNull(mapperService);
        }

        // _project_subfield should pass
        {
            String json = notNested.replace("<FIELD_NAME>", disallowed + "_subfield");
            json = json.replace("<TYPE>", randomFrom("text", "keyword", "object"));
            MapperService mapperService = createMapperServiceWithNamespaceValidator(json, validator);
            assertNotNull(mapperService);
        }

        // _projectx.subfield should pass
        {
            String json = notNested.replace("<FIELD_NAME>", disallowed + "x.subfield");
            json = json.replace("<TYPE>", randomFrom("text", "keyword", "object"));
            MapperService mapperService = createMapperServiceWithNamespaceValidator(json, validator);
            assertNotNull(mapperService);
        }

        String nested = """
            {
              "_doc": {
                "properties": {
                  "<FIELD_NAME1>": {
                    "type": "object",
                    "properties": {
                      "<FIELD_NAME1>": {
                        "type": "keyword"
                      }
                    }
                  }
                }
              }
            }""";

        // nested _project { my_field } should fail
        {
            String json = nested.replace("<FIELD_NAME1>", disallowed).replace("<FIELD_NAME2>", "my_field");
            Exception e = expectThrows(IllegalArgumentException.class, () -> createMapperServiceWithNamespaceValidator(json, validator));
            assertThat(e.getMessage(), equalTo(errorMessage));
        }

        // nested my_field { _project } should succeed
        {
            String json = nested.replace("<FIELD_NAME1>", "my_field").replace("<FIELD_NAME2>", disallowed);
            MapperService mapperService = createMapperServiceWithNamespaceValidator(json, validator);
            assertNotNull(mapperService);
        }

        // nested _projectx { _project } should succeed
        {
            String json = nested.replace("<FIELD_NAME1>", disallowed + "x").replace("<FIELD_NAME2>", disallowed);
            MapperService mapperService = createMapperServiceWithNamespaceValidator(json, validator);
            assertNotNull(mapperService);
        }
    }

    public void testSubobjectsWithRootObjectMapperNamespaceValidator() throws Exception {
        String errorMessage = "error 1234";
        String disallowed = "_project";
        RootObjectMapperNamespaceValidator validator = new TestRootObjectMapperNamespaceValidator(disallowed, errorMessage);

        // test with subobjects setting
        String withSubobjects = """
            {
                "_doc": {
                    "subobjects": "<SUBOBJECTS_SETTING>",
                    "properties": {
                        "<FIELD_NAME>": {
                            "type": "object",
                            "properties": {
                                "my_field": {
                                    "type": "keyword"
                                }
                            }
                        }
                    }
                }
            }""";

        final String[] validSubojectsValues = new String[] { "false", "true" };
        {
            String json = withSubobjects.replace("<SUBOBJECTS_SETTING>", "false").replace("<FIELD_NAME>", "_project");
            Exception e = expectThrows(IllegalArgumentException.class, () -> createMapperServiceWithNamespaceValidator(json, validator));
            assertThat(e.getMessage(), equalTo(errorMessage));
        }
        {
            String json = withSubobjects.replace("<SUBOBJECTS_SETTING>", "true").replace("<FIELD_NAME>", "_project");
            Exception e = expectThrows(IllegalArgumentException.class, () -> createMapperServiceWithNamespaceValidator(json, validator));
            assertThat(e.getMessage(), equalTo(errorMessage));
        }
        {
            String json = withSubobjects.replace("<SUBOBJECTS_SETTING>", randomFrom(validSubojectsValues))
                .replace("<FIELD_NAME>", "_project.foo");
            Exception e = expectThrows(IllegalArgumentException.class, () -> createMapperServiceWithNamespaceValidator(json, validator));
            assertThat(e.getMessage(), equalTo(errorMessage));
        }
        {
            String json = withSubobjects.replace("<SUBOBJECTS_SETTING>", randomFrom(validSubojectsValues))
                .replace("<FIELD_NAME>", "project.foo");
            MapperService mapperService = createMapperServiceWithNamespaceValidator(json, validator);
            assertNotNull(mapperService);
        }
    }

    public void testRuntimeFieldInMappingWithNamespaceValidator() throws IOException {
        String errorMessage = "error 1234";
        String disallowed = "_project";
        RootObjectMapperNamespaceValidator validator = new TestRootObjectMapperNamespaceValidator(disallowed, errorMessage);

        // ensure that things close to the disallowed fields that are allowed
        {
            String mapping = Strings.toString(runtimeMapping(builder -> {
                builder.startObject(disallowed + "_x").field("type", "ip").endObject();
                builder.startObject(disallowed + "x").field("type", "date").endObject();
                builder.startObject("field1." + disallowed).field("type", "double").endObject();
            }));
            MapperService mapperService = createMapperServiceWithNamespaceValidator(mapping, validator);
            assertEquals(mapping, mapperService.documentMapper().mappingSource().toString());
            assertEquals(3, mapperService.documentMapper().mapping().getRoot().getTotalFieldsCount());
        }

        // _project is rejected
        {
            String mapping = Strings.toString(runtimeMapping(builder -> {
                builder.startObject("field1").field("type", "double").endObject();
                builder.startObject(disallowed).field("type", "date").endObject();
                builder.startObject("field3").field("type", "ip").endObject();
            }));
            Exception e = expectThrows(MapperParsingException.class, () -> createMapperServiceWithNamespaceValidator(mapping, validator));
            Throwable cause = ExceptionsHelper.unwrap(e, IllegalArgumentException.class);
            assertNotNull(cause);
            assertThat(cause.getMessage(), equalTo(errorMessage));
        }

        // _project.my_sub_field is rejected
        {
            String mapping = Strings.toString(runtimeMapping(builder -> {
                builder.startObject("field1").field("type", "double").endObject();
                builder.startObject(disallowed + ".my_sub_field").field("type", "keyword").endObject();
                builder.startObject("field3").field("type", "ip").endObject();
            }));
            Exception e = expectThrows(MapperParsingException.class, () -> createMapperServiceWithNamespaceValidator(mapping, validator));
            Throwable cause = ExceptionsHelper.unwrap(e, IllegalArgumentException.class);
            assertNotNull(cause);
            assertThat(cause.getMessage(), equalTo(errorMessage));
        }
    }

    public void testSyntheticSourceKeepAllThrows() throws IOException {
        String mapping = Strings.toString(
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject(MapperService.SINGLE_MAPPING_NAME)
                .field("synthetic_source_keep", "all")
                .endObject()
                .endObject()
        );
        Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(mapping));
        assertThat(e.getMessage(), containsString("root object can't be configured with [synthetic_source_keep:all]"));
    }

    public void testWithoutMappers() throws IOException {
        RootObjectMapper shallowRoot = createRootObjectMapperWithAllParametersSet(b -> {}, b -> {});
        RootObjectMapper root = createRootObjectMapperWithAllParametersSet(b -> {
            b.startObject("keyword");
            {
                b.field("type", "keyword");
            }
            b.endObject();
        }, b -> {
            b.startObject("runtime");
            b.startObject("field").field("type", "keyword").endObject();
            b.endObject();
        });
        assertThat(root.withoutMappers().toString(), equalTo(shallowRoot.toString()));
    }

    private RootObjectMapper createRootObjectMapperWithAllParametersSet(
        CheckedConsumer<XContentBuilder, IOException> buildProperties,
        CheckedConsumer<XContentBuilder, IOException> buildRuntimeFields
    ) throws IOException {
        DocumentMapper mapper = createDocumentMapper(topMapping(b -> {
            b.field("enabled", false);
            b.field("subobjects", false);
            b.field("dynamic", false);
            b.field("date_detection", false);
            b.field("numeric_detection", false);
            b.field("dynamic_date_formats", Collections.singletonList("yyyy-MM-dd"));
            b.startArray("dynamic_templates");
            {
                b.startObject();
                {
                    b.startObject("my_template");
                    {
                        b.startObject("mapping").field("type", "keyword").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endArray();
            b.startObject("properties");
            buildProperties.accept(b);
            b.endObject();
        }));
        return mapper.mapping().getRoot();
    }

    static class TestRootObjectMapperNamespaceValidator implements RootObjectMapperNamespaceValidator {
        private final String disallowed;
        private final String errorMessage;

        TestRootObjectMapperNamespaceValidator(String disallowedNamespace, String errorMessage) {
            this.disallowed = disallowedNamespace;
            this.errorMessage = errorMessage;
        }

        @Override
        public void validateNamespace(ObjectMapper.Subobjects subobjects, String name) {
            if (name.equals(disallowed)) {
                throw new IllegalArgumentException(errorMessage);
            } else if (subobjects != ObjectMapper.Subobjects.ENABLED) {
                // name here will be something like _project.my_field, rather than just _project
                if (name.startsWith(disallowed + ".")) {
                    throw new IllegalArgumentException(errorMessage);
                }
            }
        }
    }

    public void testStrictColumnarModesAutoFlattenSubobjects() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(settings, mapping(b -> {
                b.startObject("metrics");
                {
                    b.startObject("properties");
                    {
                        b.startObject("time").field("type", "long").endObject();
                        b.startObject("count").field("type", "long").endObject();
                    }
                    b.endObject();
                }
                b.endObject();
            }));
            assertNotNull(mapperService.fieldType("metrics.time"));
            assertNotNull(mapperService.fieldType("metrics.count"));
            assertNull(mapperService.mappingLookup().objectMappers().get("metrics"));
        }
    }

    public void testStrictColumnarModesDefaultToSubobjectsFalse() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(settings, mapping(b -> {}));
            assertEquals(ObjectMapper.Subobjects.DISABLED, mapperService.documentMapper().mapping().getRoot().subobjects());
        }
    }

    public void testStrictColumnarModesRejectSubobjectsTrueAtRoot() {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(settings, topMapping(b -> b.field("subobjects", true)))
            );
            assertThat(e.getMessage(), containsString("subobjects [true] is not supported in columnar mode"));
        }
    }

    public void testStrictColumnarModesAcceptSubobjectsFalseAtRootAsNoOp() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            final Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            final MapperService mapperService = createMapperService(settings, topMapping(b -> b.field("subobjects", false)));
            assertEquals(ObjectMapper.Subobjects.DISABLED, mapperService.documentMapper().mapping().getRoot().subobjects());
        }
    }

    public void testStrictColumnarModesRejectRuntimeDynamic() {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(settings, topMapping(b -> b.field("dynamic", "runtime")))
            );
            assertThat(e.getMessage(), containsString("dynamic [runtime] is not supported in strict columnar mode"));
        }
    }

    /**
     * Strict columnar indices created on or after {@link IndexVersions#COLUMNAR_IGNORES_DYNAMIC_FALSE} ignore {@code dynamic: false} on the
     * root, on sub-objects and in {@code prefix_properties}, whatever the source mode: each one warns and is left out of the mapping.
     */
    public void testStrictColumnarModesIgnoreDynamicFalse() throws IOException {
        Object dynamicFalse = randomBoolean() ? (Object) false : "false";
        String object = "object_" + randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        String nested = "nested_" + randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        String prefix = "prefix_" + randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        MapperService mapperService = createMapperService(randomStrictColumnarSettings(), topMapping(b -> {
            b.field("dynamic", dynamicFalse);
            b.startObject("prefix_properties").startObject(prefix).field("dynamic", "false").endObject().endObject();
            b.startObject("properties");
            b.startObject(object).field("dynamic", dynamicFalse);
            b.startObject("properties").startObject("host").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.startObject(nested).field("type", "nested").field("dynamic", dynamicFalse);
            b.startObject("properties").startObject("host").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.endObject();
        }));
        assertWarnings(
            dynamicFalseIgnoredWarning("_doc"),
            dynamicFalseIgnoredWarning(object),
            dynamicFalseIgnoredWarning(nested),
            dynamicFalseIgnoredWarning(prefix)
        );
        assertThat(mapperService.documentMapper().mappingSource().string(), not(containsString("dynamic")));
    }

    /**
     * A mapping update that sets {@code dynamic: false} on an existing object of a new strict columnar index is ignored as well, so the
     * object keeps the {@code dynamic} setting it already has.
     */
    public void testStrictColumnarModesIgnoreDynamicFalseOnMappingUpdate() throws IOException {
        String object = "object_" + randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        ObjectMapper.Dynamic existing = randomFrom(ObjectMapper.Dynamic.STRICT, ObjectMapper.Dynamic.TRUE);
        MapperService mapperService = createMapperService(randomStrictColumnarSettings(), mapping(b -> {
            b.startObject(object).field("dynamic", existing.name().toLowerCase(Locale.ROOT));
            b.startObject("properties").startObject("host").field("type", "keyword").endObject().endObject();
            b.endObject();
        }));
        if (randomBoolean()) {
            merge(mapperService, mapping(b -> b.startObject(object).field("type", "object").field("dynamic", false).endObject()));
        } else {
            merge(
                mapperService,
                topMapping(b -> b.startObject("prefix_properties").startObject(object).field("dynamic", "false").endObject().endObject())
            );
        }
        assertWarnings(dynamicFalseIgnoredWarning(object));
        assertEquals(existing, mapperService.documentMapper().mapping().getRoot().getPrefixProperties().get(object).dynamic());
    }

    static String dynamicFalseIgnoredWarning(String object) {
        return "[dynamic: false] on object ["
            + object
            + "] is ignored in columnar index modes, because unmapped fields can't be kept in _source. "
            + "The [dynamic] setting the object already has, or inherits, applies instead.";
    }

    /**
     * Strict columnar indices created before {@link IndexVersions#COLUMNAR_IGNORES_DYNAMIC_FALSE} keep accepting {@code dynamic: false}, so
     * their stored mappings still load and can still be updated after an upgrade.
     */
    public void testStrictColumnarModesAcceptDynamicFalseOnOlderIndices() throws IOException {
        IndexVersion version = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IGNORES_DYNAMIC_FALSE);
        MapperService mapperService = createMapperService(version, randomStrictColumnarSettings(), topMapping(b -> {
            b.field("dynamic", false);
            b.startObject("prefix_properties").startObject("resource").field("dynamic", "false").endObject().endObject();
            b.startObject("properties");
            b.startObject("attributes").field("dynamic", false);
            b.startObject("properties").startObject("host").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.endObject();
        }));
        merge(mapperService, mapping(b -> {
            b.startObject("labels").field("dynamic", false);
            b.startObject("properties").startObject("env").field("type", "keyword").endObject().endObject();
            b.endObject();
        }));
        RootObjectMapper root = mapperService.documentMapper().mapping().getRoot();
        assertEquals(ObjectMapper.Dynamic.FALSE, root.dynamic());
        assertEquals(ObjectMapper.Dynamic.FALSE, root.getPrefixProperties().get("attributes").dynamic());
        assertEquals(ObjectMapper.Dynamic.FALSE, root.getPrefixProperties().get("resource").dynamic());
        assertEquals(ObjectMapper.Dynamic.FALSE, root.getPrefixProperties().get("labels").dynamic());
    }

    private static Settings randomStrictColumnarSettings() {
        IndexMode mode = randomFrom(Arrays.stream(IndexMode.availableModes()).filter(IndexMode::isStrictColumnar).toList());
        SourceFieldMapper.Mode sourceMode = randomFrom(SourceFieldMapper.Mode.SYNTHETIC, SourceFieldMapper.Mode.COLUMNAR_STORED);
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), mode.getName())
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), sourceMode.toString())
            .build();
    }

    private Settings sliceEnabledSettings() {
        return Settings.builder()
            .put(getIndexSettings())
            .put(IndexSettings.SLICE_ENABLED.getKey(), true)

            .build();
    }

    public void testSliceEnabledRejectsExplicitSliceFieldName() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> createMapperService(sliceEnabledSettings(), mapping(b -> b.startObject("_slice").field("type", "keyword").endObject()))
        );
        assertThat(e.getMessage(), containsString("_slice"));
        assertThat(e.getMessage(), containsString(IndexSettings.SLICE_ENABLED.getKey()));
    }

    public void testSliceEnabledRejectsRuntimeSliceFieldName() {
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(sliceEnabledSettings(), topMapping(b -> {
                b.startObject("runtime");
                b.startObject("_slice").field("type", "keyword").endObject();
                b.endObject();
            }))
        );
        assertThat(e.getMessage(), containsString("_slice"));
        assertThat(e.getMessage(), containsString(IndexSettings.SLICE_ENABLED.getKey()));
    }

    public void testSliceEnabledAllowsNestedSliceFieldName() throws Exception {
        createMapperService(sliceEnabledSettings(), mapping(b -> {
            b.startObject("obj");
            b.field("type", "object");
            b.startObject("properties");
            b.startObject("_slice").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
    }

    public void testSliceDisabledAllowsSliceFieldName() throws Exception {
        createMapperService(mapping(b -> b.startObject("_slice").field("type", "keyword").endObject()));
    }

    public void testDynamicByPrefixSerializationRoundTrip() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(settings, mapping(b -> {
                b.startObject("attributes");
                {
                    b.field("dynamic", "true");
                    b.startObject("properties");
                    b.startObject("host").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
                b.startObject("resource");
                {
                    b.field("dynamic", "strict");
                    b.startObject("properties");
                    b.startObject("service").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            }));

            // Serialize the mapping to a string
            String mappingJson1 = mapperService.documentMapper().mappingSource().string();

            // Re-parse and re-serialize — must be identical (idempotence)
            MapperService mapperService2 = createMapperService(settings, mappingJson1);
            String mappingJson2 = mapperService2.documentMapper().mappingSource().string();
            assertEquals("prefix_properties must survive round-trip serialization for " + indexMode, mappingJson1, mappingJson2);

            // The stored mapping must contain prefix_properties in the expected prefix-keyed shape
            assertThat(mappingJson1, containsString("prefix_properties"));
            assertThat(mappingJson1, containsString("\"prefix_properties\":{\"attributes\":{"));
            assertThat(mappingJson1, containsString("\"dynamic\":\"true\""));
            assertThat(mappingJson1, containsString("\"dynamic\":\"strict\""));

            // The prefixProperties map must be populated on re-parsed root
            RootObjectMapper root2 = mapperService2.mappingLookup().getMapping().getRoot();
            assertEquals(ObjectMapper.Dynamic.TRUE, root2.getPrefixProperties().get("attributes").dynamic());
            assertEquals(ObjectMapper.Dynamic.STRICT, root2.getPrefixProperties().get("resource").dynamic());
        }
    }

    public void testDynamicByPrefixMergeAddNewPrefix() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            // Initial mapping: attributes dynamic=true
            MapperService mapperService = createMapperService(settings, mapping(b -> {
                b.startObject("attributes");
                {
                    b.field("dynamic", "true");
                    b.startObject("properties");
                    b.startObject("host").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            }));

            // Merge update: add resource dynamic=strict
            merge(mapperService, mapping(b -> {
                b.startObject("resource");
                {
                    b.field("dynamic", "strict");
                    b.startObject("properties");
                    b.startObject("service").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            }));

            RootObjectMapper root = mapperService.documentMapper().mapping().getRoot();
            assertEquals(ObjectMapper.Dynamic.TRUE, root.getPrefixProperties().get("attributes").dynamic());
            assertEquals(ObjectMapper.Dynamic.STRICT, root.getPrefixProperties().get("resource").dynamic());
        }
    }

    public void testDynamicByPrefixMergeUpdateExistingPrefix() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            // Initial mapping: attributes dynamic=true
            MapperService mapperService = createMapperService(settings, mapping(b -> {
                b.startObject("attributes");
                {
                    b.field("dynamic", "true");
                    b.startObject("properties");
                    b.startObject("host").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            }));

            // Update: change attributes to strict
            merge(mapperService, mapping(b -> {
                b.startObject("attributes");
                {
                    b.field("dynamic", "strict");
                    b.startObject("properties");
                    b.startObject("host").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            }));

            RootObjectMapper root = mapperService.documentMapper().mapping().getRoot();
            assertEquals(
                "dynamic update on a prefix should be allowed (consistent with object dynamic mutability)",
                ObjectMapper.Dynamic.STRICT,
                root.getPrefixProperties().get("attributes").dynamic()
            );
        }
    }

    /**
     * Verifies that {@code prefix_properties} passthrough entries survive a serialization/deserialization
     * round-trip so that {@link FieldTypeLookup} can reconstruct root-level aliases after index restart.
     */
    public void testPassthroughByPrefixSerializationRoundTrip() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(settings, mapping(b -> {
                b.startObject("attributes").field("type", "passthrough").field("priority", 1).field("dynamic", true);
                {
                    b.startObject("properties");
                    b.startObject("env").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
                b.startObject("resource.attributes").field("type", "passthrough").field("priority", 2).field("dynamic", true);
                {
                    b.startObject("properties");
                    b.startObject("service").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            }));

            String mappingJson1 = mapperService.documentMapper().mappingSource().string();

            // Re-parse and re-serialize — must be identical
            MapperService mapperService2 = createMapperService(settings, mappingJson1);
            String mappingJson2 = mapperService2.documentMapper().mappingSource().string();
            assertEquals("prefix_properties passthrough must survive round-trip for " + indexMode, mappingJson1, mappingJson2);

            // The stored mapping must contain prefix_properties in the prefix-keyed shape
            assertThat(mappingJson1, containsString("\"prefix_properties\""));
            assertThat(mappingJson1, containsString("\"passthrough\""));
            assertThat(mappingJson1, containsString("\"attributes\":{"));
            assertThat(mappingJson1, containsString("\"resource.attributes\":{"));

            // The map must be populated on the re-parsed root
            RootObjectMapper root2 = mapperService2.mappingLookup().getMapping().getRoot();
            assertEquals(Integer.valueOf(1), root2.getPrefixProperties().get("attributes").passthrough());
            assertEquals(Integer.valueOf(2), root2.getPrefixProperties().get("resource.attributes").passthrough());
        }
    }

    /**
     * Verifies that a merge update adds a new passthrough prefix entry to {@code prefix_properties}.
     */
    public void testPassthroughByPrefixMergeAddsEntry() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(settings, mapping(b -> {
                b.startObject("attributes").field("type", "passthrough").field("priority", 1).field("dynamic", true);
                {
                    b.startObject("properties");
                    b.startObject("env").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            }));

            // Merge: add a second passthrough
            merge(mapperService, mapping(b -> {
                b.startObject("resource").field("type", "passthrough").field("priority", 2).field("dynamic", true);
                {
                    b.startObject("properties");
                    b.startObject("service").field("type", "keyword").endObject();
                    b.endObject();
                }
                b.endObject();
            }));

            RootObjectMapper root = mapperService.documentMapper().mapping().getRoot();
            assertEquals(Integer.valueOf(1), root.getPrefixProperties().get("attributes").passthrough());
            assertEquals(Integer.valueOf(2), root.getPrefixProperties().get("resource").passthrough());
        }
    }

    private static String prefixEnabledWarning(String prefix, IndexMode indexMode) {
        return String.format(
            Locale.ROOT,
            "[enabled: false] is not supported on prefix [%s] in [%s] index mode and is ignored; "
                + "the setting is removed from the mapping",
            prefix,
            indexMode
        );
    }

    /** In strict columnar modes {@code prefix_properties.<prefix>.enabled: false} is ignored, so nothing is stored or serialized for it. */
    public void testEnabledFalseByPrefixIsIgnored() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(settings, topMapping(b -> {
                b.startObject("prefix_properties");
                b.startObject("attributes").field("enabled", false).endObject();
                b.startObject("resource").field("enabled", false).endObject();
                b.endObject();
            }));
            assertWarnings(prefixEnabledWarning("attributes", indexMode), prefixEnabledWarning("resource", indexMode));

            RootObjectMapper root = mapperService.documentMapper().mapping().getRoot();
            assertNull(root.getPrefixProperties().get("attributes"));
            assertNull(root.getPrefixProperties().get("resource"));
            assertThat(mapperService.documentMapper().mappingSource().string(), not(containsString("prefix_properties")));

            // A merge update is ignored the same way
            merge(mapperService, topMapping(b -> {
                b.startObject("prefix_properties");
                b.startObject("other").field("enabled", false).endObject();
                b.endObject();
            }));
            assertWarnings(prefixEnabledWarning("other", indexMode));
            assertNull(mapperService.documentMapper().mapping().getRoot().getPrefixProperties().get("other"));
        }
    }

    /** An ignored {@code enabled: false} leaves the other facets of the prefix, and other prefixes, untouched. */
    public void testEnabledFalseByPrefixKeepsOtherFacets() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(settings, topMapping(b -> {
                b.startObject("prefix_properties");
                b.startObject("attributes").field("dynamic", "strict").field("enabled", false).endObject();
                b.startObject("disabled").field("enabled", false).endObject();
                b.endObject();
            }));
            assertWarnings(prefixEnabledWarning("attributes", indexMode), prefixEnabledWarning("disabled", indexMode));

            String mappingJson = mapperService.documentMapper().mappingSource().string();
            MapperService mapperService2 = createMapperService(settings, mappingJson);
            assertEquals(mappingJson, mapperService2.documentMapper().mappingSource().string());

            RootObjectMapper root = mapperService.mappingLookup().getMapping().getRoot();
            assertEquals(ObjectMapper.Dynamic.STRICT, root.getPrefixProperties().get("attributes").dynamic());
            assertNull(root.getPrefixProperties().get("attributes").enabled());
            assertNull(root.getPrefixProperties().get("disabled"));
        }
    }

    /** Indices created before {@code enabled: false} was ignored keep honoring the {@code prefix_properties} entry they stored. */
    public void testOlderIndexKeepsEnabledFalseByPrefix() throws Exception {
        IndexVersion olderVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IGNORES_ENABLED_FALSE);
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(olderVersion, settings, topMapping(b -> {
                b.startObject("prefix_properties");
                b.startObject("attributes").field("enabled", false).endObject();
                b.endObject();
            }));
            RootObjectMapper root = mapperService.documentMapper().mapping().getRoot();
            assertEquals(Boolean.FALSE, root.getPrefixProperties().get("attributes").enabled());
            assertThat(mapperService.documentMapper().mappingSource().string(), containsString("\"enabled\":false"));
        }
    }

    /** Indices created before {@code enabled: false} was ignored still reject it on the root object. */
    public void testOlderIndexRejectsRootEnabledFalse() {
        IndexVersion olderVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IGNORES_ENABLED_FALSE);
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(olderVersion, settings, topMapping(b -> b.field("enabled", false)))
            );
            assertThat(e.getMessage(), containsString("[enabled] cannot be set to [false] on the root object"));
        }
    }

    public void testPrefixPropertiesEnabledParseValidation() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            // Non-boolean value for prefix.enabled must be rejected
            MapperParsingException e = expectThrows(MapperParsingException.class, () -> createMapperService(settings, topMapping(b -> {
                b.startObject("prefix_properties");
                b.startObject("attributes");
                b.field("enabled", "notaboolean");
                b.endObject();
                b.endObject();
            })));
            assertThat(e.getMessage(), containsString("prefix_properties.attributes.enabled"));
        }
    }

    public void testColumnarDropsRootEnabledFalse() throws Exception {
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            MapperService mapperService = createMapperService(settings, topMapping(b -> b.field("enabled", false)));
            assertWarnings(
                String.format(
                    Locale.ROOT,
                    "[enabled: false] is not supported on object [%s] in [%s] index mode and "
                        + "is ignored; the setting is removed from the mapping",
                    MapperService.SINGLE_MAPPING_NAME,
                    indexMode
                )
            );
            assertTrue(mapperService.documentMapper().mapping().getRoot().isEnabled());
            String src = mapperService.documentMapper().mappingSource().string();
            assertFalse(src, src.contains("\"enabled\":false"));
        }
    }

    public void testNonColumnarAllowsRootEnabledFalse() throws Exception {
        // Ensure the new guard does not affect non-columnar indices.
        MapperService mapperService = createMapperService(topMapping(b -> b.field("enabled", false)));
        assertFalse(mapperService.documentMapper().mapping().getRoot().isEnabled());
    }

    public void testColumnarReservesDocValuesUpdatePreImageFieldNames() {
        // The _dvp_v_/_dvp_p_ companion columns for in-place doc-values updates exist only on columnar indices, so a user field with
        // one of those names (which merge would then prune as a pre-image) is rejected there.
        for (IndexMode indexMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName()).build();
            for (String reserved : List.of("_dvp_v_foo", "_dvp_p_foo")) {
                Exception e = expectThrows(
                    Exception.class,
                    () -> createMapperService(settings, mapping(b -> b.startObject(reserved).field("type", "long").endObject()))
                );
                assertThat(
                    e.getMessage(),
                    containsString("[" + reserved + "] uses a field-name prefix reserved for in-place doc-values updates")
                );
            }
        }
    }

    public void testNonColumnarAllowsDocValuesUpdatePreImageFieldNames() throws Exception {
        // The reservation is specific to columnar indices; a non-columnar index writes no pre-image columns, so the name is free.
        MapperService mapperService = createMapperService(mapping(b -> b.startObject("_dvp_v_foo").field("type", "long").endObject()));
        assertNotNull(mapperService.mappingLookup().getMapper("_dvp_v_foo"));
    }
}
