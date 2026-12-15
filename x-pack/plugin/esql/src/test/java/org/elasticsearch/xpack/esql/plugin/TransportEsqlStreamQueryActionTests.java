/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesBuilder;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesFailure;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.physical.EsSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.session.Result;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.esql.plugin.TransportEsqlQueryAction.workDoneBeforeFailure;
import static org.hamcrest.Matchers.equalTo;

public class TransportEsqlStreamQueryActionTests extends ESTestCase {

    public void testBuildColumnsRegularFieldAttribute() {
        FieldAttribute attr = new FieldAttribute(
            Source.EMPTY,
            "myField",
            new EsField("myField", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        List<ColumnInfoImpl> columns = TransportEsqlStreamQueryAction.buildColumns(List.of(attr), Map.of());
        assertEquals(1, columns.size());
        assertEquals("myField", columns.get(0).name());
        assertEquals(DataType.KEYWORD, columns.get(0).type());
        assertNull(columns.get(0).originalTypes());
    }

    public void testBuildColumnsUnsupportedAttributeHasSortedOriginalTypes() {
        UnsupportedAttribute attr = new UnsupportedAttribute(
            Source.EMPTY,
            "badField",
            new UnsupportedEsField("badField", List.of("geo_shape", "dense_vector"))
        );
        List<ColumnInfoImpl> columns = TransportEsqlStreamQueryAction.buildColumns(List.of(attr), Map.of());
        assertEquals(1, columns.size());
        List<String> originalTypes = columns.get(0).originalTypes();
        assertNotNull(originalTypes);
        assertEquals(List.of("dense_vector", "geo_shape"), originalTypes);
    }

    public void testBuildColumnsReferenceAttribute() {
        ReferenceAttribute attr = new ReferenceAttribute(Source.EMPTY, "derived", DataType.LONG);
        List<ColumnInfoImpl> columns = TransportEsqlStreamQueryAction.buildColumns(List.of(attr), Map.of());
        assertEquals(1, columns.size());
        assertEquals("derived", columns.get(0).name());
        assertEquals(DataType.LONG, columns.get(0).type());
        assertNull(columns.get(0).originalTypes());
    }

    public void testBuildColumnsNoFieldsForCCSEmptyResult() {
        List<ColumnInfoImpl> columns = TransportEsqlStreamQueryAction.buildColumns(Analyzer.NO_FIELDS, Map.of());
        assertEquals("CCS empty-result schema must have exactly one column", 1, columns.size());
        assertEquals(Analyzer.NO_FIELDS_NAME, columns.get(0).name());
        assertEquals(DataType.NULL, columns.get(0).type());
        assertNull(
            "NO_FIELDS is a ReferenceAttribute, not UnsupportedAttribute, so originalTypes must be null",
            columns.get(0).originalTypes()
        );
        assertNull("no metadata for NO_FIELDS placeholder", columns.get(0).meta());
    }

    public void testBuildColumnsMixedAttributes() {
        FieldAttribute field = new FieldAttribute(
            Source.EMPTY,
            "f",
            new EsField("f", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        UnsupportedAttribute unsupported = new UnsupportedAttribute(Source.EMPTY, "u", new UnsupportedEsField("u", List.of("object")));
        ReferenceAttribute ref = new ReferenceAttribute(Source.EMPTY, "r", DataType.DOUBLE);
        List<ColumnInfoImpl> columns = TransportEsqlStreamQueryAction.buildColumns(List.of(field, unsupported, ref), Map.of());
        assertEquals(3, columns.size());
        assertEquals("f", columns.get(0).name());
        assertNull(columns.get(0).originalTypes());
        assertEquals("u", columns.get(1).name());
        assertNotNull(columns.get(1).originalTypes());
        assertEquals("r", columns.get(2).name());
        assertNull(columns.get(2).originalTypes());
    }

    public void testBuildColumnsWithColumnMetadata() {
        ReferenceAttribute a = new ReferenceAttribute(Source.EMPTY, "a", DataType.LONG);
        ReferenceAttribute b = new ReferenceAttribute(Source.EMPTY, "b", DataType.DATE_NANOS);
        Map<String, Object> meta = Map.of("bucket", Map.of("unit", "month", "interval", 1));
        Map<NameId, Map<String, Object>> columnMetadata = Map.of(b.id(), meta);

        List<ColumnInfoImpl> columns = TransportEsqlStreamQueryAction.buildColumns(List.of(a, b), columnMetadata);
        assertEquals(2, columns.size());
        assertNull("column without metadata entry must have null _meta", columns.get(0).meta());
        assertEquals("column with metadata entry must have its _meta populated", meta, columns.get(1).meta());
    }

    public void testCollectAliasSourcesEmptyForLeafPlan() {
        EsSourceExec plan = new EsSourceExec(Source.EMPTY, "logs-*", IndexMode.STANDARD, List.of(), null);
        AttributeMap<Attribute> map = TransportEsqlStreamQueryAction.collectAliasSources(plan);
        assertTrue("leaf plan with no aliases must produce an empty map", map.isEmpty());
    }

    public void testCollectAliasSourcesEvalExec() {
        FieldAttribute fa = new FieldAttribute(
            Source.EMPTY,
            "f",
            new EsField("f", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Alias alias = new Alias(Source.EMPTY, "s", fa);
        EvalExec plan = new EvalExec(
            Source.EMPTY,
            new EsSourceExec(Source.EMPTY, "idx", IndexMode.STANDARD, List.of(), null),
            List.of(alias)
        );
        AttributeMap<Attribute> map = TransportEsqlStreamQueryAction.collectAliasSources(plan);
        assertEquals("alias.toAttribute() must map to the source FieldAttribute", fa, map.resolve(alias.toAttribute(), null));
    }

    public void testCollectAliasSourcesProjectExec() {
        FieldAttribute fa = new FieldAttribute(
            Source.EMPTY,
            "f",
            new EsField("f", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Alias alias = new Alias(Source.EMPTY, "renamed", fa);
        ProjectExec plan = new ProjectExec(
            Source.EMPTY,
            new EsSourceExec(Source.EMPTY, "idx", IndexMode.STANDARD, List.of(), null),
            List.of(alias)
        );
        AttributeMap<Attribute> map = TransportEsqlStreamQueryAction.collectAliasSources(plan);
        assertEquals("alias.toAttribute() must map to the source FieldAttribute", fa, map.resolve(alias.toAttribute(), null));
    }

    public void testCollectAliasSourcesFragmentExecWithLogicalEval() {
        FieldAttribute fa = new FieldAttribute(
            Source.EMPTY,
            "f",
            new EsField("f", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Alias alias = new Alias(Source.EMPTY, "s", fa);
        EsRelation relation = new EsRelation(Source.EMPTY, "traces-*", IndexMode.STANDARD, Map.of(), Map.of(), Map.of(), List.of());
        Eval logicalEval = new Eval(Source.EMPTY, relation, List.of(alias));
        FragmentExec plan = new FragmentExec(logicalEval);
        AttributeMap<Attribute> map = TransportEsqlStreamQueryAction.collectAliasSources(plan);
        assertEquals("alias inside FragmentExec.fragment() must be collected", fa, map.resolve(alias.toAttribute(), null));
    }

    public void testCollectAliasSourcesAliasChain() {
        FieldAttribute fa = new FieldAttribute(
            Source.EMPTY,
            "f",
            new EsField("f", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Alias aliasA = new Alias(Source.EMPTY, "a", fa);
        EvalExec evalExec = new EvalExec(
            Source.EMPTY,
            new EsSourceExec(Source.EMPTY, "idx", IndexMode.STANDARD, List.of(), null),
            List.of(aliasA)
        );
        Alias aliasB = new Alias(Source.EMPTY, "b", aliasA.toAttribute());
        ProjectExec projectExec = new ProjectExec(Source.EMPTY, evalExec, List.of(aliasB));
        AttributeMap<Attribute> map = TransportEsqlStreamQueryAction.collectAliasSources(projectExec);
        Attribute terminal = map.resolve(aliasB.toAttribute(), aliasB.toAttribute());
        assertEquals("resolving b through the chain a -> f must reach the FieldAttribute", fa, terminal);
    }

    public void testResolveIndexFieldNamesBareFieldAttributeIsDroppable() {
        FieldAttribute fa = new FieldAttribute(
            Source.EMPTY,
            "f",
            new EsField("f", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(fa), AttributeMap.emptyAttributeMap(), ids(fa));
        assertEquals(1, names.length);
        assertEquals("f", names[0]);
    }

    public void testResolveIndexFieldNamesNonAggregatableIsNotDroppable() {
        FieldAttribute fa = new FieldAttribute(
            Source.EMPTY,
            "noidx",
            new EsField("noidx", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(fa), AttributeMap.emptyAttributeMap(), ids(fa));
        assertEquals(1, names.length);
        assertNull("non-aggregatable field must not be a drop candidate", names[0]);
    }

    public void testResolveIndexFieldNamesPotentiallyUnmappedIsNotDroppable() {
        FieldAttribute fa = new FieldAttribute(Source.EMPTY, "unmapped_message", new PotentiallyUnmappedKeywordEsField("unmapped_message"));
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(fa), AttributeMap.emptyAttributeMap(), ids(fa));
        assertEquals(1, names.length);
        assertNull("a field loaded from _source is invisible to field_caps and must not be a drop candidate", names[0]);
    }

    public void testResolveIndexFieldNamesAggregateMetricDoubleIsNotDroppable() {
        FieldAttribute fa = new FieldAttribute(
            Source.EMPTY,
            "metric",
            new EsField("metric", DataType.AGGREGATE_METRIC_DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(fa), AttributeMap.emptyAttributeMap(), ids(fa));
        assertEquals(1, names.length);
        assertNull("AGGREGATE_METRIC_DOUBLE must not be a drop candidate regardless of isAggregatable()", names[0]);
    }

    public void testResolveIndexFieldNamesBareReferenceAttributeIsNull() {
        ReferenceAttribute ref = new ReferenceAttribute(Source.EMPTY, "derived", DataType.KEYWORD);
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(ref), AttributeMap.emptyAttributeMap(), Set.of());
        assertEquals(1, names.length);
        assertNull("bare ReferenceAttribute with no mapping must resolve to null", names[0]);
    }

    public void testResolveIndexFieldNamesAliasedFieldAttribute() {
        FieldAttribute fa = new FieldAttribute(
            Source.EMPTY,
            "f",
            new EsField("f", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Alias alias = new Alias(Source.EMPTY, "s", fa);
        AttributeMap<Attribute> aliasSources = AttributeMap.<Attribute>of(alias.toAttribute(), fa);
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(alias.toAttribute()), aliasSources, ids(fa));
        assertEquals(1, names.length);
        assertEquals("alias of a FieldAttribute must resolve to the field name", "f", names[0]);
    }

    public void testResolveIndexFieldNamesAliasedUnsupportedAttributeIsNull() {
        UnsupportedAttribute ua = new UnsupportedAttribute(Source.EMPTY, "bad", new UnsupportedEsField("bad", List.of("geo_shape")));
        Alias alias = new Alias(Source.EMPTY, "renamed", ua);
        AttributeMap<Attribute> aliasSources = AttributeMap.<Attribute>of(alias.toAttribute(), ua);
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(alias.toAttribute()), aliasSources, ids(ua));
        assertEquals(1, names.length);
        assertNull("alias of an UnsupportedAttribute must resolve to null at the terminal", names[0]);
    }

    public void testResolveIndexFieldNamesEnrichShapeIsNull() {
        ReferenceAttribute enrichAttr = new ReferenceAttribute(Source.EMPTY, "enrich_field", DataType.KEYWORD);
        Alias alias = new Alias(Source.EMPTY, "output", enrichAttr);
        AttributeMap<Attribute> aliasSources = AttributeMap.<Attribute>of(alias.toAttribute(), enrichAttr);
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(alias.toAttribute()), aliasSources, Set.of());
        assertEquals(1, names.length);
        assertNull("alias of a ReferenceAttribute (enrich shape) must resolve to null", names[0]);
    }

    public void testResolveIndexFieldNamesMetadataAttributeIsNull() {
        MetadataAttribute attr = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, false);
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(attr), AttributeMap.emptyAttributeMap(), Set.of());
        assertEquals(1, names.length);
        assertNull("MetadataAttribute must not be a drop candidate", names[0]);
    }

    public void testResolveIndexFieldNamesExternalMetadataAttributeIsNull() {
        ExternalMetadataAttribute attr = new ExternalMetadataAttribute(Source.EMPTY, "_file.name", DataType.KEYWORD);
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(attr), AttributeMap.emptyAttributeMap(), Set.of());
        assertEquals(1, names.length);
        assertNull("ExternalMetadataAttribute (_file.*) must not be a drop candidate", names[0]);
    }

    public void testResolveIndexFieldNamesUnsupportedAttributeIsNull() {
        UnsupportedAttribute ua = new UnsupportedAttribute(Source.EMPTY, "unsup", new UnsupportedEsField("unsup", List.of("geo_shape")));
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(ua), AttributeMap.emptyAttributeMap(), ids(ua));
        assertEquals(1, names.length);
        assertNull("UnsupportedAttribute must not be a drop candidate", names[0]);
    }

    public void testResolveIndexFieldNamesMixedOutput() {
        FieldAttribute droppable = new FieldAttribute(
            Source.EMPTY,
            "kept",
            new EsField("kept", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        FieldAttribute notDroppable = new FieldAttribute(
            Source.EMPTY,
            "noidx",
            new EsField("noidx", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        ReferenceAttribute bareRef = new ReferenceAttribute(Source.EMPTY, "ref", DataType.LONG);
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(
            List.of(droppable, notDroppable, bareRef),
            AttributeMap.emptyAttributeMap(),
            ids(droppable, notDroppable)
        );
        assertEquals(3, names.length);
        assertEquals("kept", names[0]);
        assertNull("non-aggregatable field must be null", names[1]);
        assertNull("bare ReferenceAttribute must be null", names[2]);
    }

    public void testResolveIndexFieldNamesEmptyOutput() {
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(), AttributeMap.emptyAttributeMap(), Set.of());
        assertEquals(0, names.length);
    }

    public void testResolveIndexFieldNamesRowLiteralAliasIsNull() {
        // ROW f = 1 produces Alias(Literal(1), "f"). collectAliasSources only folds aliases whose
        // child is an Attribute; a Literal is not, so the alias never enters the map.
        // resolveIndexFieldNames then resolves alias.toAttribute() to itself (a ReferenceAttribute)
        // and returns null — the column is structurally ineligible for dropping.
        Literal literal = new Literal(Source.EMPTY, 1, DataType.INTEGER);
        Alias alias = new Alias(Source.EMPTY, "f", literal);
        EvalExec plan = new EvalExec(
            Source.EMPTY,
            new EsSourceExec(Source.EMPTY, "idx", IndexMode.STANDARD, List.of(), null),
            List.of(alias)
        );
        AttributeMap<Attribute> aliasSources = TransportEsqlStreamQueryAction.collectAliasSources(plan);
        assertTrue("alias over a Literal must not appear in aliasSources", aliasSources.isEmpty());
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(alias.toAttribute()), aliasSources, Set.of());
        assertEquals(1, names.length);
        assertNull("alias over a Literal (ROW output shape) must not be a drop candidate", names[0]);
    }

    public void testResolveIndexFieldNamesFieldNotFromIndexRelationIsNull() {
        // EQL and NESTED_EXPAND produce plain, aggregatable FieldAttributes that no probed index relation has
        FieldAttribute fa = aggregatableKeyword("items.sku");
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(
            List.of(fa),
            AttributeMap.emptyAttributeMap(),
            ids(aggregatableKeyword("other"))
        );
        assertEquals(1, names.length);
        assertNull("a field that does not come from a probed index relation must not be a drop candidate", names[0]);
    }

    public void testResolveIndexFieldNamesAliasCycleIsNull() {
        FieldAttribute x = aggregatableKeyword("x");
        FieldAttribute y = aggregatableKeyword("y");
        AttributeMap.Builder<Attribute> builder = AttributeMap.builder();
        builder.put(x, y);
        builder.put(y, x);
        AttributeMap<Attribute> aliasSources = builder.build();
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(x), aliasSources, ids(x, y));
        assertEquals(1, names.length);
        assertNull("an alias chain that loops must keep the column instead of failing the query", names[0]);
    }

    public void testResolveIndexFieldNamesSelfAliasResolves() {
        FieldAttribute x = aggregatableKeyword("x");
        AttributeMap<Attribute> aliasSources = AttributeMap.<Attribute>of(x, x);
        String[] names = TransportEsqlStreamQueryAction.resolveIndexFieldNames(List.of(x), aliasSources, ids(x));
        assertEquals(1, names.length);
        assertEquals("x", names[0]);
    }

    public void testCollectIndexFieldIdsPlanWithoutRelationIsEmpty() {
        EsSourceExec plan = new EsSourceExec(Source.EMPTY, "irrelevant", IndexMode.STANDARD, List.of(), null);
        assertEquals(Set.of(), TransportEsqlStreamQueryAction.collectIndexFieldIds(plan));
    }

    public void testCollectIndexFieldIdsFragmentExec() {
        FieldAttribute a = aggregatableKeyword("a");
        FieldAttribute b = aggregatableKeyword("b");
        EsRelation relation = new EsRelation(
            Source.EMPTY,
            "idx",
            IndexMode.STANDARD,
            Map.of(),
            Map.of(),
            Map.of("idx", new IndexProperties(IndexMode.STANDARD, 0)),
            List.of(a, b)
        );
        assertEquals(ids(a, b), TransportEsqlStreamQueryAction.collectIndexFieldIds(new FragmentExec(relation)));
    }

    private static FieldAttribute aggregatableKeyword(String name) {
        EsField field = new EsField(name, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        return new FieldAttribute(Source.EMPTY, name, field);
    }

    private static Set<NameId> ids(Attribute... attributes) {
        return Arrays.stream(attributes).map(Attribute::id).collect(Collectors.toSet());
    }

    public void testCollectIndexNamesPlanWithoutRelationIsEmpty() {
        // A plan with no FragmentExec (e.g. from a ROW command, which maps to a LeafPlan with no
        // EsRelation) yields an empty index set, short-circuiting the field-caps probe entirely.
        EsSourceExec plan = new EsSourceExec(Source.EMPTY, "irrelevant", IndexMode.STANDARD, List.of(), null);
        Set<String> names = TransportEsqlStreamQueryAction.collectIndexNames(plan);
        assertEquals(Set.of(), names);
    }

    public void testCollectIndexNamesFragmentExec() {
        EsRelation relation = new EsRelation(
            Source.EMPTY,
            "traces-*",
            IndexMode.STANDARD,
            Map.of(),
            Map.of(),
            Map.of("traces-2024.01.01", new IndexProperties(IndexMode.STANDARD, 0)),
            List.of()
        );
        FragmentExec plan = new FragmentExec(relation);
        Set<String> names = TransportEsqlStreamQueryAction.collectIndexNames(plan);
        assertEquals(Set.of("traces-2024.01.01"), names);
    }

    public void testCollectIndexNamesFragmentExecUsesConcreteIndicesNotPattern() {
        EsRelation relation = new EsRelation(
            Source.EMPTY,
            "index1,index2",
            IndexMode.STANDARD,
            Map.of(),
            Map.of(),
            Map.of("index1", new IndexProperties(IndexMode.STANDARD, 0), "index2", new IndexProperties(IndexMode.STANDARD, 0)),
            List.of()
        );
        FragmentExec plan = new FragmentExec(relation);
        Set<String> names = TransportEsqlStreamQueryAction.collectIndexNames(plan);
        assertEquals(Set.of("index1", "index2"), names);
    }

    public void testCollectIndexNamesFragmentExecKeepsClusterAliasQualification() {
        EsRelation relation = new EsRelation(
            Source.EMPTY,
            "remote:idx,local_idx",
            IndexMode.STANDARD,
            Map.of(),
            Map.of(),
            Map.of("remote:idx", new IndexProperties(IndexMode.STANDARD, 0), "local_idx", new IndexProperties(IndexMode.STANDARD, 0)),
            List.of()
        );
        FragmentExec plan = new FragmentExec(relation);
        Set<String> names = TransportEsqlStreamQueryAction.collectIndexNames(plan);
        assertEquals(Set.of("remote:idx", "local_idx"), names);
    }

    public void testCollectIndexNamesFragmentExecEmptyConcreteIndices() {
        EsRelation relation = new EsRelation(Source.EMPTY, "empty-index", IndexMode.STANDARD, Map.of(), Map.of(), Map.of(), List.of());
        FragmentExec plan = new FragmentExec(relation);
        Set<String> names = TransportEsqlStreamQueryAction.collectIndexNames(plan);
        assertEquals(Set.of(), names);
    }

    public void testCollectIndexNamesExternalRelationIsEmpty() {
        ReferenceAttribute col = new ReferenceAttribute(Source.EMPTY, "data_col", DataType.KEYWORD);
        List<Attribute> output = List.of(col);
        String path = "s3://bucket/data.parquet";
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(ExternalSchema.fieldsOf(output), "test", path);
        ExternalRelation relation = new ExternalRelation(Source.EMPTY, path, metadata, output, FileList.UNRESOLVED, Map.of(), "ds");
        FragmentExec plan = new FragmentExec(relation);
        Set<String> names = TransportEsqlStreamQueryAction.collectIndexNames(plan);
        assertEquals("ExternalRelation inside FragmentExec must not contribute any index names", Set.of(), names);
    }

    public void testMarkPartialFromCompletionInfoFlipsExecutionInfo() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        assertFalse("executionInfo must start as non-partial", executionInfo.isPartial());

        DriverCompletionInfo partialCompletion = new DriverCompletionInfo(
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            SearchLoadMetrics.EMPTY,
            0L,
            List.of(),
            List.of(),
            Map.of(),
            true,
            false,
            Set.of()
        );
        Result partialResult = new Result(List.of(), List.of(), Map.of(), EsqlTestUtils.TEST_CFG, partialCompletion, executionInfo, null);
        TransportEsqlStreamQueryAction.markPartialFromCompletionInfo(partialResult);
        assertTrue("is_partial must be true when completionInfo.partial() is true", executionInfo.isPartial());
    }

    public void testFooterWarningsFromCompletionInfoOnly() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        DriverCompletionInfo completionInfo = new DriverCompletionInfo(
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            SearchLoadMetrics.EMPTY,
            0L,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of("eval failure: bad value")
        );
        List<String> result = TransportEsqlStreamQueryAction.footerWarnings(threadContext, completionInfo);
        assertEquals(List.of("eval failure: bad value"), result);
    }

    public void testFooterWarningsFromThreadContextOnly() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning("No limit defined, adding default limit of [1000]"));
        List<String> result = TransportEsqlStreamQueryAction.footerWarnings(threadContext, DriverCompletionInfo.EMPTY);
        assertEquals(List.of("No limit defined, adding default limit of [1000]"), result);
    }

    public void testFooterWarningsMergedAndDeduplicated() {
        String sharedWarning = "evaluation of [to_int(x)] failed";
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning(sharedWarning));
        DriverCompletionInfo completionInfo = new DriverCompletionInfo(
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            SearchLoadMetrics.EMPTY,
            0L,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of(sharedWarning)
        );
        List<String> result = TransportEsqlStreamQueryAction.footerWarnings(threadContext, completionInfo);
        assertEquals("duplicate warning must appear only once", 1, result.size());
        assertEquals(sharedWarning, result.get(0));
    }

    public void testFooterWarningsEscapedHeaderIsDecoded() {
        String rawMessage = "field \"x\" has value 100\\200";
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning(rawMessage));
        List<String> result = TransportEsqlStreamQueryAction.footerWarnings(threadContext, DriverCompletionInfo.EMPTY);
        assertEquals(1, result.size());
        assertEquals("escaped characters in header warning must be decoded", rawMessage, result.get(0));
    }

    public void testFailureFooterOmitsClustersEvenWhenMetadataIsReportable() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.ALWAYS);
        executionInfo.swapCluster(
            RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
            (k, v) -> new EsqlExecutionInfo.Cluster(
                RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
                RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
                "test"
            )
        );
        assertTrue("precondition: execution info must have metadata to report", executionInfo.hasMetadataToReport());
        assertNotNull(
            "precondition: a success footer would include _clusters",
            TransportEsqlStreamQueryAction.footerClusters(executionInfo)
        );

        Exception ex = new ElasticsearchStatusException("boom", RestStatus.BAD_REQUEST);
        PageStreamPublisher.StreamFooter footer = TransportEsqlStreamQueryAction.failureFooter(
            ex,
            executionInfo,
            DriverCompletionInfo.EMPTY,
            0L,
            new ThreadContext(Settings.EMPTY)
        );

        assertNull("a failure footer must not report _clusters, as clusters may still look like they are running", footer.clusters());
        assertSame(ex, footer.error());
        assertEquals(RestStatus.BAD_REQUEST.getStatus(), footer.status());
        assertNull(footer.completionInfo());
        assertNull(footer.profile());
    }

    public void testFailureFooterCarriesWarningsAndPartial() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        executionInfo.markPartial();
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning("some warning"));

        PageStreamPublisher.StreamFooter footer = TransportEsqlStreamQueryAction.failureFooter(
            new RuntimeException("boom"),
            executionInfo,
            DriverCompletionInfo.EMPTY,
            0L,
            threadContext
        );

        assertTrue(footer.isPartial());
        assertEquals(List.of("some warning"), footer.warnings());
        assertNull(footer.clusters());
    }

    public void testMarkPartialFromCompletionInfoLeavesNonPartialUnchanged() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        Result nonPartialResult = new Result(
            List.of(),
            List.of(),
            Map.of(),
            EsqlTestUtils.TEST_CFG,
            DriverCompletionInfo.EMPTY,
            executionInfo,
            null
        );
        TransportEsqlStreamQueryAction.markPartialFromCompletionInfo(nonPartialResult);
        assertFalse("is_partial must remain false when completionInfo.partial() is false", executionInfo.isPartial());
    }

    public void testComputeNullColumnsDropsAbsentFieldsWhenProbeIsComplete() {
        FieldCapabilitiesResponse response = new FieldCapabilitiesResponse(new String[] { "a" }, Map.of("value", Map.of()), List.of());
        String[] fieldNames = new String[] { "value", "sparse" };
        boolean[] result = TransportEsqlStreamQueryAction.computeNullColumns(response, fieldNames);
        assertFalse("'value' is present in the response and must not be dropped", result[0]);
        assertTrue("'sparse' is absent with no failures and must be dropped", result[1]);
    }

    public void testComputeNullColumnsRetainsEverythingWhenAnIndexFailed() {
        FieldCapabilitiesFailure failure = new FieldCapabilitiesFailure(
            new String[] { "b" },
            new IllegalStateException("injected failure")
        );
        FieldCapabilitiesResponse response = new FieldCapabilitiesResponse(
            new String[] { "a" },
            Map.of("value", Map.of()),
            List.of(failure)
        );
        String[] fieldNames = new String[] { "value", "only_in_b" };
        boolean[] result = TransportEsqlStreamQueryAction.computeNullColumns(response, fieldNames);
        assertFalse("'value' must not be dropped when the probe is incomplete", result[0]);
        assertFalse("'only_in_b' must not be dropped — it may be populated in the failed index 'b'", result[1]);
    }

    public void testComputeNullColumnsRetainsEverythingWhenAllIndicesTimedOut() {
        FieldCapabilitiesFailure failure = new FieldCapabilitiesFailure(
            new String[] { "a", "b" },
            new IllegalStateException(new java.util.concurrent.TimeoutException("timed out"))
        );
        FieldCapabilitiesResponse response = new FieldCapabilitiesResponse(new String[] {}, Map.of(), List.of(failure));
        String[] fieldNames = new String[] { "value", "sparse" };
        boolean[] result = TransportEsqlStreamQueryAction.computeNullColumns(response, fieldNames);
        assertFalse("no column may be dropped when the probe timed out for all indices", result[0]);
        assertFalse("no column may be dropped when the probe timed out for all indices", result[1]);
    }

    public void testComputeNullColumnsAllEmptyWithNoFailures() {
        FieldCapabilitiesResponse response = new FieldCapabilitiesResponse(new String[] {}, Map.of(), List.of());
        String[] fieldNames = new String[] { "value", "sparse" };
        boolean[] result = TransportEsqlStreamQueryAction.computeNullColumns(response, fieldNames);
        assertTrue("'value' must be dropped when there are no values and no failures", result[0]);
        assertTrue("'sparse' must be dropped when there are no values and no failures", result[1]);
    }

    public void testComputeNullColumnsNullFieldNamesAreNeverDropped() {
        FieldCapabilitiesResponse cleanResponse = new FieldCapabilitiesResponse(new String[] { "a" }, Map.of("value", Map.of()), List.of());
        String[] fieldNames = new String[] { "value", null };
        boolean[] cleanResult = TransportEsqlStreamQueryAction.computeNullColumns(cleanResponse, fieldNames);
        assertFalse("index-backed 'value' must not be dropped when present", cleanResult[0]);
        assertFalse("null fieldName must never be dropped on a clean probe", cleanResult[1]);

        FieldCapabilitiesFailure failure = new FieldCapabilitiesFailure(new String[] { "b" }, new IllegalStateException("injected"));
        FieldCapabilitiesResponse failedResponse = new FieldCapabilitiesResponse(
            new String[] { "a" },
            Map.of("value", Map.of()),
            List.of(failure)
        );
        boolean[] failedResult = TransportEsqlStreamQueryAction.computeNullColumns(failedResponse, fieldNames);
        assertFalse("no column must be dropped on an incomplete probe", failedResult[0]);
        assertFalse("null fieldName must never be dropped on an incomplete probe", failedResult[1]);
    }

    public void testComputeNullColumnsFlagsUnreportedKey() {
        FieldCapabilitiesResponse response = responseWithField("attributes", "flattened");
        boolean[] result = TransportEsqlStreamQueryAction.computeNullColumns(response, new String[] { "attributes.host" });
        assertTrue("a key is never reported by field caps, so it is flagged here and vetted by keepFlattenedKeys", result[0]);
    }

    public void testFlattenedKeyLookupFieldsOnlyOfFlaggedColumns() {
        String[] fieldNames = new String[] { "a.b.c", "d.e", null, "plain", "f.g" };
        boolean[] nullColumns = new boolean[] { true, false, false, true, true };
        assertEquals(
            Set.of("a", "a.b", "a.b.c", "f", "f.g"),
            TransportEsqlStreamQueryAction.flattenedKeyLookupFields(nullColumns, fieldNames)
        );
    }

    public void testFlattenedKeyLookupFieldsEmptyWithoutDottedFlaggedColumn() {
        String[] fieldNames = new String[] { "plain", "d.e" };
        boolean[] nullColumns = new boolean[] { true, false };
        assertTrue(TransportEsqlStreamQueryAction.flattenedKeyLookupFields(nullColumns, fieldNames).isEmpty());
    }

    public void testKeepFlattenedKeysDropsExplicitlyMappedSubfieldOfFlattenedParent() {
        // The index maps the name itself, so it reads that mapping and not a key: the column is empty
        FieldCapabilitiesResponse mapping = unmergedResponse(
            indexMapping("a", Map.of("attributes", "flattened", "attributes.status_code", "long"))
        );
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { true },
            new String[] { "attributes.status_code" }
        );
        assertTrue("an index that maps the name does not read it as a key", result[0]);
    }

    public void testKeepFlattenedKeysKeepsKeyWhenAnotherIndexMapsTheSubfield() {
        // Index a reads the name as a key of its flattened parent, though index b maps it
        FieldCapabilitiesResponse mapping = unmergedResponse(
            indexMapping("a", Map.of("attributes", "flattened")),
            indexMapping("b", Map.of("attributes", "object", "attributes.status_code", "long"))
        );
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { true },
            new String[] { "attributes.status_code" }
        );
        assertFalse("an index that does not map the name may read it as a key", result[0]);
    }

    public void testKeepFlattenedKeysWithIndicesSharingAMapping() {
        // Indices a and b share one map, as indices with the same mapping hash do in a field caps response
        Map<String, IndexFieldCapabilities> shared = AnalyzerTestUtils.fieldResponseMap(Map.of("attributes", "flattened"));
        FieldCapabilitiesResponse mapping = unmergedResponse(
            AnalyzerTestUtils.fieldCapabilitiesIndexResponse("a", shared),
            AnalyzerTestUtils.fieldCapabilitiesIndexResponse("b", shared),
            indexMapping("c", Map.of("attributes", "object", "attributes.status_code", "long"))
        );
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { true, true },
            new String[] { "attributes.status_code", "plain.x" }
        );
        assertFalse("the shared mapping flattens the parent and does not map the name", result[0]);
        assertTrue("a name with no mapped parent is not a key", result[1]);
    }

    public void testKeepFlattenedKeysKeepsKeyOfMappedFlattenedRoot() {
        // The root has no footprint with index:false, so the emptiness probe flagged the key; the mapping has the root
        FieldCapabilitiesResponse mapping = unmergedResponse(indexMapping("a", Map.of("attributes", "flattened")));
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { true },
            new String[] { "attributes.host" }
        );
        assertFalse("a key of a flattened field that the mapping reports must be kept", result[0]);
    }

    public void testKeepFlattenedKeysKeepsDeepKeyOfMappedFlattenedRoot() {
        FieldCapabilitiesResponse mapping = unmergedResponse(indexMapping("a", Map.of("attributes", "flattened")));
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { true },
            new String[] { "attributes.host.name" }
        );
        assertFalse("a key at any depth under a flattened field must be kept", result[0]);
    }

    public void testKeepFlattenedKeysDropsChildOfNonFlattenedParent() {
        FieldCapabilitiesResponse mapping = unmergedResponse(indexMapping("a", Map.of("attributes", "keyword")));
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { true },
            new String[] { "attributes.host" }
        );
        assertTrue("only a flattened parent holds the names below it as keys", result[0]);
    }

    public void testKeepFlattenedKeysDropsWhenParentIsNotMapped() {
        // Index a has a flattened field, so the names are checked against its mapping; it does not map attributes
        FieldCapabilitiesResponse mapping = unmergedResponse(indexMapping("a", Map.of("labels", "flattened")));
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { true, true },
            new String[] { "attributes.host", "labels.env" }
        );
        assertTrue("a name with no mapped parent is not a key", result[0]);
        assertFalse("a key of the flattened field in the same mapping is kept", result[1]);
    }

    public void testKeepFlattenedKeysKeepsDottedNamesWhenMappingIsIncomplete() {
        FieldCapabilitiesFailure failure = new FieldCapabilitiesFailure(new String[] { "b" }, new IllegalStateException("injected"));
        FieldCapabilitiesResponse mapping = new FieldCapabilitiesResponse(new String[] { "a" }, Map.of(), List.of(failure));
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { true, true },
            new String[] { "attributes.host", "plain" }
        );
        assertFalse("the failed index may map a flattened parent, so a dotted name must be kept", result[0]);
        assertTrue("an undotted name can not be a key", result[1]);
    }

    public void testKeepNamesUnderOtherFieldsKeepsOnlyDottedNames() {
        // The fallback for a lookup that failed outright: the same result as for an incomplete mapping
        boolean[] result = TransportEsqlStreamQueryAction.keepNamesUnderOtherFields(
            new boolean[] { true, true, false },
            new String[] { "attributes.host", "plain", "x.y" }
        );
        assertFalse("a dotted name may be a flattened key", result[0]);
        assertTrue("an undotted name can not be a key", result[1]);
        assertFalse("a column that was not flagged stays kept", result[2]);
    }

    public void testKeepFlattenedKeysNeverFlagsAColumn() {
        FieldCapabilitiesResponse mapping = unmergedResponse(indexMapping("a", Map.of("attributes", "flattened")));
        boolean[] result = TransportEsqlStreamQueryAction.keepFlattenedKeys(
            mapping,
            new boolean[] { false, true },
            new String[] { "attributes.host", "x.y" }
        );
        assertFalse("a column that was not flagged stays kept", result[0]);
        assertTrue("a name with no flattened parent stays flagged", result[1]);
    }

    public void testParentPaths() {
        assertEquals(List.of("a", "a.b"), TransportEsqlStreamQueryAction.parentPaths("a.b.c"));
        assertEquals(List.of("a"), TransportEsqlStreamQueryAction.parentPaths("a.b"));
        assertEquals(List.of(), TransportEsqlStreamQueryAction.parentPaths("x"));
    }

    /** The mapping of one index, as the unmerged field caps of that index reports it. */
    private static FieldCapabilitiesIndexResponse indexMapping(String index, Map<String, String> fieldTypes) {
        return AnalyzerTestUtils.fieldCapabilitiesIndexResponse(index, AnalyzerTestUtils.fieldResponseMap(fieldTypes));
    }

    /** A response of unmerged field caps, which tells which index maps what. */
    private static FieldCapabilitiesResponse unmergedResponse(FieldCapabilitiesIndexResponse... indices) {
        return new FieldCapabilitiesResponse(List.of(indices), List.of());
    }

    private static FieldCapabilitiesResponse responseWithField(String name, String type) {
        return new FieldCapabilitiesResponse(
            new String[] { "a" },
            Map.of(name, Map.of(type, new FieldCapabilitiesBuilder(name, type).build())),
            List.of()
        );
    }

    public void testTookMillisUsesOverallTookWhenSet() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        executionInfo.markEndQuery();
        long expected = executionInfo.overallTook().millis();
        assertEquals(
            "tookMillis must use overallTook() when it is set",
            expected,
            TransportEsqlStreamQueryAction.tookMillis(executionInfo)
        );
    }

    public void testTookMillisFallsBackToTimeSinceStartedOnFailure() throws InterruptedException {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        assertNull("overallTook() must be null before markEndQuery()", executionInfo.overallTook());
        Thread.sleep(10);
        long took = TransportEsqlStreamQueryAction.tookMillis(executionInfo);
        assertTrue("fallback took must reflect time elapsed since the query started, got [" + took + "]", took > 0);
    }

    public void testFailureFooterCarriesStatusTookAndError() throws InterruptedException {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ElasticsearchStatusException cause = new ElasticsearchStatusException("index missing", RestStatus.NOT_FOUND);
        Thread.sleep(10);

        PageStreamPublisher.StreamFooter footer = TransportEsqlStreamQueryAction.failureFooter(
            cause,
            executionInfo,
            DriverCompletionInfo.EMPTY,
            0L,
            threadContext
        );

        assertEquals("status must come from the exception", RestStatus.NOT_FOUND.getStatus(), footer.status());
        assertTrue("took must reflect time elapsed since the query started, got [" + footer.tookMillis() + "]", footer.tookMillis() > 0);
        assertSame("error must be the supplied exception", cause, footer.error());
        assertNull("stats must be omitted on failure", footer.completionInfo());
    }

    public void testFailureFooterOmitsStatsEvenWhenCompletedWorkHasData() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        DriverCompletionInfo nonEmpty = new DriverCompletionInfo(
            42,
            10,
            5,
            1024,
            0,
            100,
            50,
            200,
            300,
            SearchLoadMetrics.EMPTY,
            0L,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of()
        );

        PageStreamPublisher.StreamFooter footer = TransportEsqlStreamQueryAction.failureFooter(
            new RuntimeException("boom"),
            executionInfo,
            nonEmpty,
            0L,
            threadContext
        );

        assertNull("stats must always be omitted from failure footers", footer.completionInfo());
    }

    /**
     * A failure footer omits the stats but keeps the highest peak memory known, of the computes that failed or of the work that
     * completed before.
     */
    public void testFailureFooterKeepsTheHighestPeakMemory() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        long completedPeak = randomLongBetween(1, 1_000_000);
        long failedPeak = randomLongBetween(1, 1_000_000);
        DriverCompletionInfo completedWork = new DriverCompletionInfo(
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            SearchLoadMetrics.EMPTY,
            completedPeak,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of()
        );

        PageStreamPublisher.StreamFooter footer = TransportEsqlStreamQueryAction.failureFooter(
            new RuntimeException("boom"),
            executionInfo,
            completedWork,
            failedPeak,
            new ThreadContext(Settings.EMPTY)
        );

        assertNull(footer.completionInfo());
        assertThat(footer.failedPeakMemoryBytes(), equalTo(Math.max(completedPeak, failedPeak)));
    }

    public void testFailureFooterMergesWarningsFromCompletedWorkAndThreadContext() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning("limit warning"));

        DriverCompletionInfo completedWork = new DriverCompletionInfo(
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            SearchLoadMetrics.EMPTY,
            0L,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of("eval warning")
        );

        PageStreamPublisher.StreamFooter footer = TransportEsqlStreamQueryAction.failureFooter(
            new RuntimeException("boom"),
            executionInfo,
            completedWork,
            0L,
            threadContext
        );

        List<String> warnings = footer.warnings();
        assertTrue("warnings must contain the driver warning from completedWork", warnings.contains("eval warning"));
        assertTrue("warnings must contain the thread-context header warning", warnings.contains("limit warning"));
    }

    public void testFailureFooterIsPartialOredWithCompletedWorkPartial() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        assertFalse(executionInfo.isPartial());

        DriverCompletionInfo partialWork = new DriverCompletionInfo(
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            SearchLoadMetrics.EMPTY,
            0L,
            List.of(),
            List.of(),
            Map.of(),
            true,
            false,
            Set.of()
        );

        PageStreamPublisher.StreamFooter footer = TransportEsqlStreamQueryAction.failureFooter(
            new RuntimeException("boom"),
            executionInfo,
            partialWork,
            0L,
            new ThreadContext(Settings.EMPTY)
        );

        assertTrue("is_partial must be true when completedWork.partial() is true", footer.isPartial());
    }

    public void testPartialSoFarReflectsAccumulatedPartialBeforeExecutionInfo() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        DriverCompletionInfo.AtomicAccumulator completedWork = new DriverCompletionInfo.AtomicAccumulator();
        BooleanSupplier supplier = TransportEsqlStreamQueryAction.partialSoFar(executionInfo, completedWork);
        assertFalse(supplier.getAsBoolean());

        completedWork.accumulate(
            new DriverCompletionInfo(
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                SearchLoadMetrics.EMPTY,
                0,
                List.of(),
                List.of(),
                Map.of(),
                true,
                false,
                Set.of()
            )
        );

        assertFalse(executionInfo.isPartial());
        assertTrue("an intermediate phase's partial work must be visible before the query ends", supplier.getAsBoolean());
    }

    /**
     * A limit footer reads the accumulator's warnings live, and a failure footer reads them from the finished accumulator.
     * Both must report the same ones, so a response that ends at a limit explains its {@code is_partial} as a failure does.
     */
    public void testAccumulatedWarningsAgreeWithFailureFooter() {
        String warning = "Line 1:1: skipped a row; results are partial";
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        DriverCompletionInfo.AtomicAccumulator completedWork = new DriverCompletionInfo.AtomicAccumulator();
        assertThat(completedWork.warnings(), equalTo(Set.of()));

        completedWork.accumulate(
            new DriverCompletionInfo(
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                SearchLoadMetrics.EMPTY,
                0,
                List.of(),
                List.of(),
                Map.of(),
                true,
                false,
                Set.of(warning)
            )
        );

        assertThat(completedWork.warnings(), equalTo(Set.of(warning)));
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        assertThat(
            TransportEsqlStreamQueryAction.footerWarnings(threadContext, completedWork.warnings()),
            equalTo(
                TransportEsqlStreamQueryAction.failureFooter(
                    new RuntimeException("boom"),
                    executionInfo,
                    completedWork.finish(),
                    0,
                    threadContext
                ).warnings()
            )
        );
    }

    public void testPartialSoFarReflectsExecutionInfo() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        BooleanSupplier supplier = TransportEsqlStreamQueryAction.partialSoFar(executionInfo, new DriverCompletionInfo.AtomicAccumulator());
        assertFalse(supplier.getAsBoolean());
        executionInfo.markPartial();
        assertTrue(supplier.getAsBoolean());
    }

    private static DriverCompletionInfo usageWithBytesRead(long bytesRead) {
        return new DriverCompletionInfo(
            0,
            0,
            0,
            bytesRead,
            0,
            0,
            0,
            0,
            0,
            SearchLoadMetrics.EMPTY,
            0L,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of()
        );
    }

    /**
     * A query that failed has done what the computes that failed and the sub-plans that completed before them did; if its final
     * compute completed, its completion info is everything it did, as it includes the intermediate computes. Its peak memory is at
     * least the one of its coordination.
     */
    public void testWorkDoneBeforeFailure() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        QueryScheduler.QueryPart coordination = new QueryScheduler(System::nanoTime).part(new TaskId("node", 1), 1);
        assertThat(workDoneBeforeFailure(executionInfo, null, coordination), equalTo(DriverCompletionInfo.EMPTY));
        coordination.breaker().addWithoutBreaking(50, "test");
        coordination.breaker().addWithoutBreaking(-50, "test");
        assertThat(workDoneBeforeFailure(executionInfo, null, coordination).peakMemoryBytes(), equalTo(50L));
        executionInfo.addFailedWork(usageWithBytesRead(1));
        executionInfo.addFailedWork(usageWithBytesRead(10));

        assertThat(workDoneBeforeFailure(executionInfo, null, coordination).bytesRead(), equalTo(11L));
        DriverCompletionInfo work = workDoneBeforeFailure(executionInfo, usageWithBytesRead(100), coordination);
        assertThat(work.bytesRead(), equalTo(100L));
        assertThat(work.peakMemoryBytes(), equalTo(50L));
    }

    /**
     * A query that succeeds without a compute, such as one stopped during its planning, reports the peak memory of its coordination.
     */
    public void testResultWithoutComputeReportsThePeakOfItsCoordination() {
        QueryScheduler.QueryPart coordination = new QueryScheduler(System::nanoTime).part(new TaskId("node", 1), 1);
        coordination.breaker().addWithoutBreaking(50, "test");
        coordination.breaker().addWithoutBreaking(-50, "test");
        Result result = new Result(List.of(), List.of(), Map.of(), EsqlTestUtils.TEST_CFG, DriverCompletionInfo.EMPTY, null, null);
        Versioned<Result> reported = TransportEsqlQueryAction.withPeakMemory(
            new Versioned<>(result, TransportVersion.current()),
            coordination
        );
        assertThat(reported.inner().completionInfo().peakMemoryBytes(), equalTo(50L));
    }
}
