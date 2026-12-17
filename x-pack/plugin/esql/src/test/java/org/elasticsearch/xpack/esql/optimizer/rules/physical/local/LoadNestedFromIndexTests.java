/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.MappedFieldType.FieldExtractPreference;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class LoadNestedFromIndexTests extends ESTestCase {

    public void testKeepsDocThroughProjectAndHashJoinForFullTextFunction() {
        FieldAttribute key = getFieldAttribute("key", DataType.KEYWORD);
        FieldAttribute country = getFieldAttribute("country", DataType.TEXT);
        Attribute info = referenceAttribute("info", DataType.KEYWORD);
        EsQueryExec query = scan(key);
        ProjectExec projectWithoutDoc = new ProjectExec(Source.EMPTY, query, List.of(key));
        LocalSourceExec right = new LocalSourceExec(Source.EMPTY, List.of(key, info), EmptyLocalSupplier.EMPTY);
        HashJoinExec join = new HashJoinExec(Source.EMPTY, projectWithoutDoc, right, List.of(key), List.of(key), List.of(info), false);
        Match match = new Match(Source.EMPTY, country, Literal.keyword(Source.EMPTY, "States"), null);
        FilterExec filter = new FilterExec(Source.EMPTY, join, match);

        PhysicalPlan optimized = new LoadNestedFromIndex().apply(filter);

        assertThat(optimized.output(), equalTo(filter.output()));
        assertThat(LoadNestedFromIndex.doc(optimized), is(nullValue()));
        ProjectExec topDrop = as(optimized, ProjectExec.class);
        FilterExec updatedFilter = as(topDrop.child(), FilterExec.class);
        assertThat(LoadNestedFromIndex.doc(updatedFilter.child()), is(notNullValue()));
        HashJoinExec updatedJoin = as(updatedFilter.child(), HashJoinExec.class);
        assertThat(LoadNestedFromIndex.doc(updatedJoin.left()), is(notNullValue()));
    }

    public void testKeepsDocThroughShadowingHashJoinForFullTextFunction() {
        FieldAttribute key = getFieldAttribute("key", DataType.KEYWORD);
        FieldAttribute country = getFieldAttribute("country", DataType.TEXT);
        Attribute shadowedDoc = referenceAttribute(EsQueryExec.DOC_ID_FIELD.getName(), DataType.KEYWORD);
        EsQueryExec query = scan(key);
        LocalSourceExec right = new LocalSourceExec(Source.EMPTY, List.of(key, shadowedDoc), EmptyLocalSupplier.EMPTY);
        HashJoinExec join = new HashJoinExec(Source.EMPTY, query, right, List.of(key), List.of(key), List.of(shadowedDoc), false);
        Match match = new Match(Source.EMPTY, country, Literal.keyword(Source.EMPTY, "States"), null);
        FilterExec filter = new FilterExec(Source.EMPTY, join, match);

        PhysicalPlan optimized = new LoadNestedFromIndex().apply(filter);

        assertThat(optimized.output(), equalTo(filter.output()));
        assertThat(LoadNestedFromIndex.doc(optimized), is(nullValue()));
        ProjectExec topDrop = as(optimized, ProjectExec.class);
        FilterExec updatedFilter = as(topDrop.child(), FilterExec.class);
        Attribute carriedDoc = LoadNestedFromIndex.doc(updatedFilter.child());
        assertThat(carriedDoc, is(notNullValue()));
        assertThat(carriedDoc.name().equals(EsQueryExec.DOC_ID_FIELD.getName()), is(false));
        assertTrue(updatedFilter.child().outputSet().contains(shadowedDoc));
    }

    public void testKeepsDocForFullTextFunctionInAggregate() {
        FieldAttribute key = getFieldAttribute("key", DataType.KEYWORD);
        FieldAttribute country = getFieldAttribute("country", DataType.TEXT);
        Attribute info = referenceAttribute("info", DataType.KEYWORD);
        EsQueryExec query = scan(key);
        ProjectExec projectWithoutDoc = new ProjectExec(Source.EMPTY, query, List.of(key));
        LocalSourceExec right = new LocalSourceExec(Source.EMPTY, List.of(key, info), EmptyLocalSupplier.EMPTY);
        HashJoinExec join = new HashJoinExec(Source.EMPTY, projectWithoutDoc, right, List.of(key), List.of(key), List.of(info), false);
        Match match = new Match(Source.EMPTY, country, Literal.keyword(Source.EMPTY, "States"), null);
        Count count = new Count(Source.EMPTY, key, match, Count.NO_WINDOW);
        AggregateExec aggregate = new AggregateExec(
            Source.EMPTY,
            join,
            List.of(),
            List.of(new Alias(Source.EMPTY, "matched", count)),
            AggregatorMode.FINAL,
            List.of(),
            null
        );

        PhysicalPlan optimized = new LoadNestedFromIndex().apply(aggregate);

        AggregateExec updatedAggregate = as(optimized, AggregateExec.class);
        assertThat(optimized.output(), equalTo(aggregate.output()));
        assertThat(LoadNestedFromIndex.doc(updatedAggregate.child()), is(notNullValue()));
    }

    public void testDoesNotKeepDocForRuntimeFullTextFunction() {
        FieldAttribute key = getFieldAttribute("key", DataType.KEYWORD);
        Attribute computed = referenceAttribute("computed", DataType.KEYWORD);
        EsQueryExec query = scan(key);
        ProjectExec projectWithoutDoc = new ProjectExec(Source.EMPTY, query, List.of(key, new Alias(Source.EMPTY, "computed", key)));
        Match runtimeMatch = new Match(Source.EMPTY, computed, Literal.keyword(Source.EMPTY, "States"), null);
        assertTrue(runtimeMatch.isRuntimeSearch());
        FilterExec filter = new FilterExec(Source.EMPTY, projectWithoutDoc, runtimeMatch);

        PhysicalPlan optimized = new LoadNestedFromIndex().apply(filter);

        assertThat(optimized, sameInstance(filter));
    }

    public void testInsertFieldExtractionCarriesDocThroughShadowingHashJoin() {
        FieldAttribute key = getFieldAttribute("key", DataType.KEYWORD);
        FieldAttribute country = getFieldAttribute("country", DataType.KEYWORD);
        Attribute shadowedDoc = referenceAttribute(EsQueryExec.DOC_ID_FIELD.getName(), DataType.KEYWORD);
        EsQueryExec query = scan(key);
        LocalSourceExec right = new LocalSourceExec(Source.EMPTY, List.of(key, shadowedDoc), EmptyLocalSupplier.EMPTY);
        HashJoinExec join = new HashJoinExec(Source.EMPTY, query, right, List.of(key), List.of(key), List.of(shadowedDoc), false);
        ProjectExec project = new ProjectExec(Source.EMPTY, join, List.of(key, country, shadowedDoc));

        PhysicalPlan optimized = InsertFieldExtraction.rule(project, FieldExtractPreference.NONE);

        assertThat(optimized.output(), equalTo(project.output()));
        ProjectExec updatedProject = as(optimized, ProjectExec.class);
        FieldExtractExec extract = as(updatedProject.child(), FieldExtractExec.class);
        assertThat(extract.attributesToExtract(), equalTo(List.of(country)));
        assertThat(LoadNestedFromIndex.doc(extract.child()), is(notNullValue()));
    }

    public void testInsertFieldExtractionDropsCarriedDocBeforeExchangeSink() {
        FieldAttribute key = getFieldAttribute("key", DataType.KEYWORD);
        FieldAttribute country = getFieldAttribute("country", DataType.KEYWORD);
        Attribute shadowedDoc = referenceAttribute(EsQueryExec.DOC_ID_FIELD.getName(), DataType.KEYWORD);
        EsQueryExec query = scan(key);
        LocalSourceExec right = new LocalSourceExec(Source.EMPTY, List.of(key, shadowedDoc), EmptyLocalSupplier.EMPTY);
        HashJoinExec join = new HashJoinExec(Source.EMPTY, query, right, List.of(key), List.of(key), List.of(shadowedDoc), false);
        FilterExec filter = new FilterExec(Source.EMPTY, join, new Equals(Source.EMPTY, country, Literal.keyword(Source.EMPTY, "us")));
        ExchangeSinkExec sink = new ExchangeSinkExec(Source.EMPTY, List.of(key, shadowedDoc), false, filter);

        PhysicalPlan optimized = InsertFieldExtraction.rule(sink, FieldExtractPreference.NONE);

        ExchangeSinkExec updatedSink = as(optimized, ExchangeSinkExec.class);
        assertThat(LoadNestedFromIndex.doc(updatedSink.child()), is(nullValue()));
        FilterExec updatedFilter = as(updatedSink.child(), FilterExec.class);
        ProjectExec dropped = as(updatedFilter.child(), ProjectExec.class);
        FieldExtractExec extract = as(dropped.child(), FieldExtractExec.class);
        assertThat(extract.attributesToExtract(), equalTo(List.of(country)));
        assertThat(LoadNestedFromIndex.doc(extract.child()), is(notNullValue()));
    }

    private static EsQueryExec scan(Attribute... attributes) {
        List<Attribute> output = new ArrayList<>(attributes.length + 1);
        output.add(new FieldAttribute(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD));
        output.addAll(List.of(attributes));
        return new EsQueryExec(Source.EMPTY, "data", IndexMode.STANDARD, output, null, null, null, List.of());
    }
}
