/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.mapper.flattened.ExtractFlattenedSubfieldConfig;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.query.TermQuery;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * What the node that holds an index does with the read of a key from a {@code flattened} field: the same as for a
 * {@code FIELD_EXTRACT} of that key, because both go through the same code.
 */
public class MapValueReadPushdownTests extends ESTestCase {

    private static final LucenePushdownPredicates PREDICATES = LucenePushdownPredicates.from(
        new EsqlTestUtils.TestSearchStats(),
        new EsqlFlags(true)
    );

    public void testIsLoadedAsAKey() {
        FieldAttribute attrs = field("attrs");
        SearchStats stats = new EsqlTestUtils.TestSearchStats();
        var pushed = read(attrs, "host.name").tryPushToFieldLoading(stats);
        assertNotNull(pushed);
        assertThat(pushed.field(), sameInstance(attrs));
        assertThat(pushed.config(), equalTo(new ExtractFlattenedSubfieldConfig("host.name")));
    }

    public void testComparisonIsAQueryOnTheKey() {
        Equals equals = new Equals(Source.EMPTY, read(field("attrs"), "host.name"), keyword("a"));
        assertThat(
            equals.asQuery(PREDICATES, TranslatorHandler.TRANSLATOR_HANDLER),
            equalTo(new TermQuery(Source.EMPTY, "attrs.host.name", "a"))
        );
        // The query finds candidates, and the comparison is checked again on the value of the key
        assertThat(equals.translatable(PREDICATES), equalTo(TranslationAware.Translatable.RECHECK));
    }

    /**
     * Every comparison that is a query for a {@code FIELD_EXTRACT} of a key is the same query for the read of that key, and is
     * checked again in the same way.
     */
    public void testComparisonsAreTheQueriesOfFieldExtract() {
        List<Function<Expression, Expression>> comparisons = List.of(
            value -> new Equals(Source.EMPTY, value, keyword("a")),
            value -> new NotEquals(Source.EMPTY, value, keyword("a")),
            value -> new GreaterThan(Source.EMPTY, value, keyword("a")),
            value -> new In(Source.EMPTY, value, List.of(keyword("a"), keyword("b"))),
            value -> new Range(Source.EMPTY, value, keyword("a"), true, keyword("z"), false, ZoneOffset.UTC)
        );
        FieldAttribute attrs = field("attrs");
        for (Function<Expression, Expression> comparison : comparisons) {
            TranslationAware overRead = (TranslationAware) comparison.apply(read(attrs, "host.name"));
            TranslationAware overExtract = (TranslationAware) comparison.apply(new FieldExtract(Source.EMPTY, attrs, keyword("host.name")));
            assertThat(overRead.toString(), overRead.translatable(PREDICATES), equalTo(TranslationAware.Translatable.RECHECK));
            assertThat(overExtract.translatable(PREDICATES), equalTo(TranslationAware.Translatable.RECHECK));
            assertThat(
                overRead.toString(),
                overRead.asQuery(PREDICATES, TranslatorHandler.TRANSLATOR_HANDLER),
                equalTo(overExtract.asQuery(PREDICATES, TranslatorHandler.TRANSLATOR_HANDLER))
            );
        }
    }

    /**
     * A map that is no field, such as a constant or a column that the query computed, has no index to read the key from.
     */
    public void testAMapThatIsNoFieldIsNotPushed() {
        SearchStats stats = new EsqlTestUtils.TestSearchStats();
        MapValueRead overLiteral = read(new Literal(Source.EMPTY, new BytesRef("{\"host\":\"a\"}"), DataType.FLATTENED), "host");
        MapValueRead overReference = read(new ReferenceAttribute(Source.EMPTY, "attrs", DataType.FLATTENED), "host");
        for (MapValueRead read : List.of(overLiteral, overReference)) {
            assertThat(read.tryPushToFieldLoading(stats), nullValue());
            Equals equals = new Equals(Source.EMPTY, read, keyword("a"));
            assertThat(equals.translatable(PREDICATES), equalTo(TranslationAware.Translatable.NO));
        }
    }

    /**
     * A name that {@code FIELD_EXTRACT} does not take as a key is read from the value.
     */
    public void testAKeyThatFieldExtractDoesNotTakeIsNotPushed() {
        MapValueRead brackets = read(field("attrs"), "a[0]");
        assertThat(brackets.tryPushToFieldLoading(new EsqlTestUtils.TestSearchStats()), nullValue());
        Equals equals = new Equals(Source.EMPTY, brackets, keyword("a"));
        assertThat(equals.translatable(PREDICATES), equalTo(TranslationAware.Translatable.NO));
    }

    private static Literal keyword(String value) {
        return Literal.keyword(Source.EMPTY, value);
    }

    private static MapValueRead read(Expression map, String path) {
        return new MapValueRead(Source.EMPTY, map, path);
    }

    private static FieldAttribute field(String name) {
        return new FieldAttribute(
            Source.EMPTY,
            name,
            new EsField(name, DataType.FLATTENED, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }
}
