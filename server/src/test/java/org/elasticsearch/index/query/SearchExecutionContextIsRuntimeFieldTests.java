/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.OnScriptError;
import org.elasticsearch.script.CompositeFieldScript;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptContext;

import java.io.IOException;
import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class SearchExecutionContextIsRuntimeFieldTests extends MapperServiceTestCase {

    @Override
    @SuppressWarnings("unchecked")
    protected <T> T compileScript(Script script, ScriptContext<T> context) {
        if (context == CompositeFieldScript.CONTEXT) {
            return (T) (CompositeFieldScript.Factory) (fieldName, params, searchLookup, onScriptError) -> ctx -> new CompositeFieldScript(
                fieldName,
                params,
                searchLookup,
                OnScriptError.FAIL,
                ctx
            ) {
                @Override
                public void execute() {}
            };
        }
        throw new UnsupportedOperationException("Unknown context " + context.name);
    }

    private SearchExecutionContext context() throws IOException {
        return createSearchExecutionContext(createMapperService("""
            { "_doc" : {
              "runtime" : {
                "calc" : { "type" : "long" },
                "items.calc" : { "type" : "long" },
                "obj.calc" : { "type" : "long" },
                "id" : { "type" : "keyword" },
                "lookup_field" : {
                  "type" : "lookup",
                  "target_index" : "other",
                  "input_field" : "id",
                  "target_field" : "id",
                  "fetch_fields" : [ "name" ]
                }
              },
              "properties" : {
                "id" : { "type" : "keyword" },
                "name" : { "type" : "keyword", "fields" : { "raw" : { "type" : "keyword" } } },
                "obj" : { "properties" : { "v" : { "type" : "long" } } },
                "items" : { "type" : "nested", "dynamic" : false, "properties" : { "qty" : { "type" : "long" } } },
                "flat" : { "type" : "flattened" }
              }
            } }
            """));
    }

    private static boolean isRuntimeField(SearchExecutionContext context, String field) {
        return context.isRuntimeField(field, context.getFieldType(field));
    }

    public void testARuntimeFieldAtTheRootIsARuntimeField() throws IOException {
        assertThat(isRuntimeField(context(), "calc"), is(true));
    }

    public void testARuntimeFieldUnderAnObjectIsARuntimeField() throws IOException {
        assertThat(isRuntimeField(context(), "obj.calc"), is(true));
    }

    public void testARuntimeFieldUnderANestedFieldIsARuntimeField() throws IOException {
        assertThat(isRuntimeField(context(), "items.calc"), is(true));
    }

    public void testALookupRuntimeFieldIsARuntimeField() throws IOException {
        assertThat(isRuntimeField(context(), "lookup_field"), is(true));
    }

    public void testAMappedFieldIsNotARuntimeField() throws IOException {
        SearchExecutionContext context = context();
        assertThat(isRuntimeField(context, "name"), is(false));
        assertThat(isRuntimeField(context, "name.raw"), is(false));
        assertThat(isRuntimeField(context, "obj.v"), is(false));
        assertThat(isRuntimeField(context, "items.qty"), is(false));
    }

    public void testOnlyARuntimeFieldNamedLikeAKeyOfAFlattenedFieldIsARuntimeField() throws IOException {
        SearchExecutionContext context = createSearchExecutionContext(createMapperService("""
            { "_doc" : {
              "runtime" : { "flat.key" : { "type" : "long" } },
              "properties" : { "flat" : { "type" : "flattened" } }
            } }
            """));
        assertThat(context.getMappingLookup().isRuntimeField("flat.key"), is(true));
        assertThat(isRuntimeField(context, "flat.key"), is(true));
        assertThat(context.getMappingLookup().isRuntimeField("flat.other"), is(false));
        assertThat(isRuntimeField(context, "flat.other"), is(false));
    }

    public void testTheConcreteFieldAShadowingRuntimeFieldHidesIsNotARuntimeField() throws IOException {
        SearchExecutionContext context = context();
        MappedFieldType concrete = ((FieldMapper) context.getMappingLookup().getMapper("id")).fieldType();
        assertThat(context.isRuntimeField("id", concrete), is(false));
        assertThat(context.isRuntimeField("id", context.getFieldType("id")), is(true));
    }

    public void testAnUnknownNameIsNotARuntimeField() throws IOException {
        assertThat(isRuntimeField(context(), "nothing.here"), is(false));
    }

    public void testNothingIsARuntimeFieldWithoutARuntimeSection() throws IOException {
        SearchExecutionContext context = createSearchExecutionContext(createMapperService("""
            { "_doc" : { "properties" : { "id" : { "type" : "keyword" }, "flat" : { "type" : "flattened" } } } }
            """));
        assertThat(isRuntimeField(context, "id"), is(false));
        assertThat(isRuntimeField(context, "flat.key"), is(false));
    }

    public void testARequestRuntimeFieldIsARuntimeField() throws IOException {
        SearchExecutionContext context = contextWithRequestRuntimeMappings(Map.of("items.price", Map.of("type", "double")));
        assertThat(isRuntimeField(context, "items.price"), is(true));
    }

    public void testARequestRuntimeFieldThatShadowsAMappedFieldIsARuntimeFieldButTheMappedTypeIsNot() throws IOException {
        SearchExecutionContext context = contextWithRequestRuntimeMappings(Map.of("items.qty", Map.of("type", "keyword")));
        assertThat(isRuntimeField(context, "items.qty"), is(true));
        assertThat(context.isRuntimeField("items.qty", context.getMappingLookup().getFieldType("items.qty")), is(false));
    }

    public void testARequestRuntimeFieldThatShadowsAMappingRuntimeFieldMakesBothTypesRuntimeFields() throws IOException {
        SearchExecutionContext context = createSearchExecutionContext(createMapperService("""
            { "_doc" : { "runtime" : { "calc" : { "type" : "long" } } } }
            """), null, Settings.EMPTY, Map.of("calc", Map.of("type", "keyword")));
        MappedFieldType fromMapping = context.getMappingLookup().getFieldType("calc");
        MappedFieldType fromRequest = context.getFieldType("calc");
        assertThat(fromRequest, not(sameInstance(fromMapping)));
        assertThat(context.isRuntimeField("calc", fromRequest), is(true));
        assertThat(context.isRuntimeField("calc", fromMapping), is(true));
    }

    public void testNoTypeIsNotARuntimeField() throws IOException {
        assertThat(context().isRuntimeField("calc", null), is(false));
    }

    private SearchExecutionContext contextWithRequestRuntimeMappings(Map<String, Object> runtimeMappings) throws IOException {
        return createSearchExecutionContext(createMapperService("""
            { "_doc" : {
              "properties" : {
                "items" : { "type" : "nested", "dynamic" : false, "properties" : { "qty" : { "type" : "long" } } }
              }
            } }
            """), null, Settings.EMPTY, runtimeMappings);
    }

    public void testTheSubFieldsOfACompositeRuntimeFieldAreRuntimeFields() throws IOException {
        SearchExecutionContext context = createSearchExecutionContext(createMapperService("""
            { "_doc" : {
              "runtime" : {
                "items.rec" : {
                  "type" : "composite",
                  "script" : { "source" : "dummy" },
                  "fields" : { "x" : { "type" : "long" } }
                }
              },
              "properties" : {
                "items" : { "type" : "nested", "dynamic" : false, "properties" : { "qty" : { "type" : "long" } } }
              }
            } }
            """));
        assertThat(isRuntimeField(context, "items.rec.x"), is(true));
        assertThat(isRuntimeField(context, "items.qty"), is(false));
    }
}
