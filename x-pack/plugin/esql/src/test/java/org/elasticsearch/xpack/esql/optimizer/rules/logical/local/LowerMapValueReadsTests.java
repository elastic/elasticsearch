/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.local;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.mapper.flattened.ExtractFlattenedSubfieldConfig;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.query.TermQuery;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapValueRead;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FlattenedKeyRead;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class LowerMapValueReadsTests extends ESTestCase {

    private static final LucenePushdownPredicates PREDICATES = LucenePushdownPredicates.from(
        new EsqlTestUtils.TestSearchStats(),
        new EsqlFlags(true)
    );

    public void testLowersAReadFromAFieldOfAnIndex() {
        Expression lowered = FlattenedKeyRead.lower(read(field("attrs"), "host.name"));
        assertThat(lowered, instanceOf(FlattenedKeyRead.class));
        assertThat(lowered.dataType(), equalTo(DataType.KEYWORD));
        assertThat(lowered.replaceChildren(lowered.children()), instanceOf(FlattenedKeyRead.class));
    }

    /**
     * The lowered form is not on the wire: it is written as the read it stands for, so that a plan on the wire says what is
     * read and not how.
     */
    public void testLoweredFormIsWrittenAsTheRead() {
        FlattenedKeyRead lowered = as(FlattenedKeyRead.lower(read(field("attrs"), "host.name")), FlattenedKeyRead.class);
        assertThat(lowered.getWriteableName(), equalTo(MapValueRead.ENTRY.name));
        Expression received = SerializationTestUtils.serializeDeserialize(
            lowered,
            PlanStreamOutput::writeNamedWriteable,
            in -> in.readNamedWriteable(Expression.class)
        );
        MapValueRead read = as(received, MapValueRead.class);
        assertThat(read.path(), equalTo("host.name"));
        assertThat(as(read.map(), FieldAttribute.class).name(), equalTo("attrs"));
    }

    /**
     * Where the key is not loaded from the index, the lowered form is evaluated as the read it stands for: a key that the value
     * lacks is {@code null} without a warning. A {@code FIELD_EXTRACT} of the same key warns.
     */
    public void testLoweredFormEvaluatesAsTheRead() {
        Literal map = new Literal(Source.EMPTY, new BytesRef("{\"host\":\"a\"}"), DataType.FLATTENED);
        assertThat(new FlattenedKeyRead(Source.EMPTY, map, key("host")).fold(FoldContext.small()), equalTo(new BytesRef("a")));
        assertThat(new FlattenedKeyRead(Source.EMPTY, map, key("port")).fold(FoldContext.small()), nullValue());
        // No warning up to here, or the test would have to expect it as it does for the next line
        assertThat(new FieldExtract(Source.EMPTY, map, key("port")).fold(FoldContext.small()), nullValue());
        assertWarnings(
            "Line -1:-1: evaluation of [] failed, treating result as null. Only first 20 failures recorded.",
            "Line -1:-1: java.lang.IllegalArgumentException: path [port] does not exist"
        );
    }

    /**
     * A field that the index of a shard lacks is replaced by a {@code null} of its type, and the key of that is {@code null}.
     */
    public void testLoweredFormOverAMissingField() {
        Literal missing = new Literal(Source.EMPTY, null, DataType.FLATTENED);
        assertThat(new FlattenedKeyRead(Source.EMPTY, missing, key("host")).fold(FoldContext.small()), nullValue());
    }

    /**
     * A value that is no field, such as a constant or the column of a {@code STATS} or a {@code RENAME}, has no index to read
     * the key from.
     */
    public void testKeepsAReadFromAnotherValue() {
        MapValueRead overLiteral = read(new Literal(Source.EMPTY, new BytesRef("{\"host\":\"a\"}"), DataType.FLATTENED), "host");
        assertThat(FlattenedKeyRead.lower(overLiteral), sameInstance(overLiteral));
        MapValueRead overReference = read(new ReferenceAttribute(Source.EMPTY, "attrs", DataType.FLATTENED), "host");
        assertThat(FlattenedKeyRead.lower(overReference), sameInstance(overReference));
    }

    /**
     * A name that {@code FIELD_EXTRACT} does not take as a key is read from the value.
     */
    public void testKeepsAReadOfAKeyThatFieldExtractDoesNotTake() {
        MapValueRead brackets = read(field("attrs"), "a[0]");
        assertThat(FlattenedKeyRead.lower(brackets), sameInstance(brackets));
    }

    public void testRuleLowersReadsInEveryCommand() {
        FieldAttribute attrs = field("attrs");
        LogicalPlan plan = new Eval(
            Source.EMPTY,
            new Filter(
                Source.EMPTY,
                EsqlTestUtils.relation(),
                new Equals(Source.EMPTY, read(attrs, "host"), Literal.keyword(Source.EMPTY, "a"))
            ),
            List.of(new Alias(Source.EMPTY, "p", read(attrs, "port")))
        );

        Eval eval = as(new LowerMapValueReads().apply(plan), Eval.class);
        assertThat(eval.fields().getFirst().child(), instanceOf(FlattenedKeyRead.class));
        Equals equals = as(as(eval.child(), Filter.class).condition(), Equals.class);
        assertThat(equals.left(), instanceOf(FlattenedKeyRead.class));
    }

    /**
     * What the lowering is for: the key is loaded without the rest of the field.
     */
    public void testLoweredReadIsLoadedAsAKey() {
        FieldAttribute attrs = field("attrs");
        FlattenedKeyRead lowered = as(FlattenedKeyRead.lower(read(attrs, "host.name")), FlattenedKeyRead.class);
        SearchStats stats = new EsqlTestUtils.TestSearchStats();
        var pushed = lowered.tryPushToFieldLoading(stats);
        assertNotNull(pushed);
        assertThat(pushed.field(), sameInstance(attrs));
        assertThat(pushed.config(), equalTo(new ExtractFlattenedSubfieldConfig("host.name")));
    }

    /**
     * And a comparison with it is a query on the key.
     */
    public void testComparisonWithLoweredReadIsAQueryOnTheKey() {
        Expression lowered = FlattenedKeyRead.lower(read(field("attrs"), "host.name"));
        Equals equals = new Equals(Source.EMPTY, lowered, Literal.keyword(Source.EMPTY, "a"));
        assertThat(
            equals.asQuery(PREDICATES, TranslatorHandler.TRANSLATOR_HANDLER),
            equalTo(new TermQuery(Source.EMPTY, "attrs.host.name", "a"))
        );
        // The query finds candidates, and the comparison is checked again on the value of the key
        assertThat(equals.translatable(PREDICATES), equalTo(TranslationAware.Translatable.RECHECK));
    }

    private static Literal key(String key) {
        return Literal.keyword(Source.EMPTY, key);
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
