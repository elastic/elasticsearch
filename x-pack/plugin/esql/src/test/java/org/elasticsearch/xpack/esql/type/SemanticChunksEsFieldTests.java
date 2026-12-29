/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks.HighlightTags;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.configuration;
import static org.elasticsearch.xpack.esql.type.EsFieldTestUtils.randomKeywordEsField;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class SemanticChunksEsFieldTests extends AbstractEsFieldTypeTests<SemanticChunksEsField> {
    private static final String CALL = "TOP_SNIPPETS(body, \"dragons\")";
    private static final Source CALL_SOURCE = new Source(2, 11, CALL);

    /** {@link Source} is read back against the query text of the configuration, so it must contain the call. */
    @Override
    protected Configuration config() {
        return configuration("FROM test\n| EVAL c = " + CALL);
    }

    @Override
    protected SemanticChunksEsField createTestInstance() {
        return new SemanticChunksEsField(
            randomKeywordEsField(2),
            between(1, 10),
            randomBoolean(),
            randomBoolean() ? null : randomTags(),
            randomAlphaOfLength(8),
            null,
            CALL_SOURCE
        );
    }

    private static HighlightTags randomTags() {
        return new HighlightTags(randomAlphaOfLength(4), randomAlphaOfLength(5), randomBoolean());
    }

    @Override
    protected SemanticChunksEsField mutateInstance(SemanticChunksEsField instance) {
        EsField source = instance.getExactField();
        int numChunks = instance.numChunks();
        boolean scoreOrder = instance.scoreOrder();
        HighlightTags tags = instance.tags();
        String queryText = instance.queryText();
        switch (between(0, 4)) {
            case 0 -> source = randomValueOtherThan(source, () -> randomKeywordEsField(2));
            case 1 -> numChunks++;
            case 2 -> scoreOrder = scoreOrder == false;
            case 3 -> tags = randomValueOtherThan(tags, () -> randomBoolean() ? null : randomTags());
            case 4 -> queryText = randomValueOtherThan(queryText, () -> randomAlphaOfLength(8));
            default -> throw new IllegalArgumentException();
        }
        return new SemanticChunksEsField(source, numChunks, scoreOrder, tags, queryText, null, CALL_SOURCE);
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        return new NamedWriteableRegistry(
            List.of(
                new NamedWriteableRegistry.Entry(QueryBuilder.class, MatchQueryBuilder.NAME, MatchQueryBuilder::new),
                new NamedWriteableRegistry.Entry(QueryBuilder.class, MatchNoneQueryBuilder.NAME, MatchNoneQueryBuilder::new)
            )
        );
    }

    public void testRoundTripWithBuilder() throws IOException {
        QueryBuilder builder = new MatchQueryBuilder("field", "query");
        SemanticChunksEsField field = createTestInstance().withQueryBuilder(builder);

        SemanticChunksEsField copy = copyInstance(field, TransportVersion.current());
        // A CCS remote writes the plan again, so a copy that already lost its text must round-trip too.
        SemanticChunksEsField secondHop = copyInstance(copy, TransportVersion.current());

        assertThat("the coordinator keeps its text", field.queryText(), notNullValue());
        for (SemanticChunksEsField read : List.of(copy, secondHop)) {
            assertThat(read.numChunks(), equalTo(field.numChunks()));
            assertThat(read.scoreOrder(), equalTo(field.scoreOrder()));
            assertThat(read.tags(), equalTo(field.tags()));
            assertThat("only the coordinator needs the text once the builder is resolved", read.queryText(), nullValue());
            assertThat(read.queryBuilder(), equalTo(builder));
            assertThat(read.queryBuilder(), not(sameInstance(builder)));
            assertThat(read.getDataType(), equalTo(DataType.KEYWORD));
        }
        expectThrows(IllegalArgumentException.class, () -> copy.withQueryBuilder(null));
    }

    /** The marker of a chunk column that nothing evaluates is an ordinary query on the wire, so any reader of the column gets it. */
    public void testUnevaluatedColumnMarkerSurvivesTheWire() throws IOException {
        QueryBuilder marker = new MatchNoneQueryBuilder("nothing evaluates the semantic chunks of [body]");

        SemanticChunksEsField copy = copyInstance(createTestInstance().withQueryBuilder(marker), TransportVersion.current());

        assertThat(copy.queryBuilder(), instanceOf(MatchNoneQueryBuilder.class));
    }

    public void testRoundTripCarriesTheCallSource() throws IOException {
        SemanticChunksEsField copy = copyInstance(createTestInstance(), TransportVersion.current());

        assertThat(copy.source(), equalTo(CALL_SOURCE));
        assertThat(copy.source().text(), equalTo(CALL));
    }

    /**
     * A field written twice on one stream is sent in full once; the second write is a cache reference that must
     * resolve to the same instance, with its builder and call source, and leave the stream positioned for the next value.
     */
    public void testRepeatedWriteIsACacheHit() throws IOException {
        QueryBuilder builder = new MatchQueryBuilder("field", "query");
        SemanticChunksEsField field = createTestInstance().withQueryBuilder(builder);
        String sentinel = randomAlphaOfLength(10);
        Configuration configuration = config();
        try (BytesStreamOutput out = new BytesStreamOutput(); PlanStreamOutput planOut = new PlanStreamOutput(out, configuration)) {
            planOut.setTransportVersion(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN);
            field.writeTo(planOut);
            field.writeTo(planOut);
            planOut.writeString(sentinel);

            try (PlanStreamInput in = new PlanStreamInput(out.bytes().streamInput(), getNamedWriteableRegistry(), configuration)) {
                in.setTransportVersion(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN);
                SemanticChunksEsField first = EsField.readFrom(in);
                SemanticChunksEsField second = EsField.readFrom(in);

                assertThat(second, sameInstance(first));
                assertThat(second.queryBuilder(), sameInstance(first.queryBuilder()));
                assertThat(first.queryBuilder(), equalTo(builder));
                assertThat(first.source(), equalTo(CALL_SOURCE));
                assertThat(first.source().text(), equalTo(CALL));
                assertThat(in.readString(), equalTo(sentinel));
            }
        }
    }

    public void testSourceIsNotPartOfEquality() {
        SemanticChunksEsField field = createTestInstance();
        SemanticChunksEsField withoutSource = new SemanticChunksEsField(
            field.getExactField(),
            field.numChunks(),
            field.scoreOrder(),
            field.tags(),
            field.queryText(),
            null,
            Source.EMPTY
        );
        assertThat(withoutSource, equalTo(field));
        assertThat(withoutSource.hashCode(), equalTo(field.hashCode()));
    }

    public void testWriteToOldTransportVersionThrows() throws IOException {
        TransportVersion old = TransportVersionUtils.getPreviousVersion(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN);
        try (BytesStreamOutput output = new BytesStreamOutput(); var pso = new PlanStreamOutput(output, EsqlTestUtils.TEST_CFG)) {
            pso.setTransportVersion(old);
            expectThrows(IllegalStateException.class, () -> createTestInstance().writeTo(pso));
        }
    }

    public void testWithMethodsKeepValuesAndBuilder() {
        QueryBuilder builder = new MatchQueryBuilder("field", "query");
        SemanticChunksEsField field = createTestInstance().withQueryBuilder(builder);
        assertThat(field.queryBuilder(), sameInstance(builder));
        assertThat(field.source(), sameInstance(CALL_SOURCE));

        Map<String, EsField> newProperties = Map.of("raw", randomKeywordEsField(0));
        EsField withProperties = field.withProperties(newProperties);
        assertThat(withProperties, instanceOf(SemanticChunksEsField.class));
        assertThat(withProperties.getProperties(), equalTo(newProperties));
        assertSameValues(field, (SemanticChunksEsField) withProperties);
        assertThat(((SemanticChunksEsField) withProperties).queryBuilder(), sameInstance(builder));
        assertThat(((SemanticChunksEsField) withProperties).source(), sameInstance(CALL_SOURCE));

        EsField withDataType = field.withDataType(DataType.TEXT);
        assertThat(withDataType, instanceOf(SemanticChunksEsField.class));
        assertSameValues(field, (SemanticChunksEsField) withDataType);
        assertThat(((SemanticChunksEsField) withDataType).queryBuilder(), sameInstance(builder));
        assertThat(((SemanticChunksEsField) withDataType).source(), sameInstance(CALL_SOURCE));
        assertThat(withDataType.getDataType(), equalTo(DataType.KEYWORD));
    }

    public void testDifferentBuilderInstanceNotEqual() {
        SemanticChunksEsField base = createTestInstance();
        SemanticChunksEsField one = base.withQueryBuilder(new MatchQueryBuilder("field", "query"));
        SemanticChunksEsField two = base.withQueryBuilder(new MatchQueryBuilder("field", "query"));
        assertThat(one, not(equalTo(two)));
        assertThat(one, equalTo(one.withQueryBuilder(one.queryBuilder())));
        assertThat(one, not(equalTo(base)));
    }

    /** A call in a view points into the view's query, so its source text must be read back from there and not from the main query. */
    public void testRoundTripCarriesTheSourceOfACallInAView() throws IOException {
        String view = "chunks_view";
        Source inView = CALL_SOURCE.withViewName(view);
        Configuration configuration = configuration("FROM " + view).withViewQueries(Map.of(view, config().query()));
        SemanticChunksEsField field = new SemanticChunksEsField(randomKeywordEsField(0), 3, true, null, "dragons", null, inView);

        FieldAttribute copy = roundTrip(new FieldAttribute(inView, null, null, "$$body$chunks$0", field, true), configuration);

        assertThat("the attribute drops its source", copy.source(), sameInstance(Source.EMPTY));
        Source source = ((SemanticChunksEsField) copy.field()).source();
        assertThat(source, equalTo(inView));
        assertThat(source.viewName(), equalTo(view));
        assertThat(source.text(), equalTo(CALL));
    }

    private FieldAttribute roundTrip(FieldAttribute attribute, Configuration configuration) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput(); PlanStreamOutput planOut = new PlanStreamOutput(out, configuration)) {
            attribute.writeTo(planOut);
            try (PlanStreamInput in = new PlanStreamInput(out.bytes().streamInput(), getNamedWriteableRegistry(), configuration)) {
                return FieldAttribute.readFrom(in);
            }
        }
    }

    /** The description can reach logs and error messages, so it tells columns apart without the query text or the tags. */
    public void testToStringLeavesOutTheQueryTextAndTags() {
        String queryText = "how do dragons fly";
        HighlightTags tags = new HighlightTags("<mark>", "</mark>", false);
        EsField esField = randomKeywordEsField(0);
        SemanticChunksEsField plain = new SemanticChunksEsField(esField, 3, true, null, queryText, null, CALL_SOURCE);
        SemanticChunksEsField highlighted = new SemanticChunksEsField(esField, 3, true, tags, queryText, null, CALL_SOURCE);
        SemanticChunksEsField moreChunks = new SemanticChunksEsField(esField, 4, true, null, queryText, null, CALL_SOURCE);
        SemanticChunksEsField docOrder = new SemanticChunksEsField(esField, 3, false, null, queryText, null, CALL_SOURCE);
        SemanticChunksEsField resolved = highlighted.withQueryBuilder(new MatchQueryBuilder("field", queryText));

        assertThat(highlighted.toString(), not(equalTo(plain.toString())));
        assertThat(moreChunks.toString(), not(equalTo(plain.toString())));
        assertThat(docOrder.toString(), not(equalTo(plain.toString())));
        assertThat(plain.toString(), containsString("unresolved"));
        assertThat(resolved.toString(), containsString(MatchQueryBuilder.NAME));
        for (SemanticChunksEsField field : List.of(plain, highlighted, moreChunks, docOrder, resolved)) {
            String described = field.toString();
            assertThat(described, not(containsString(queryText)));
            assertThat(described, not(containsString(tags.preTag())));
            assertThat(described, not(containsString(tags.postTag())));
        }
    }

    private static void assertSameValues(SemanticChunksEsField expected, SemanticChunksEsField actual) {
        assertThat(actual.numChunks(), equalTo(expected.numChunks()));
        assertThat(actual.scoreOrder(), equalTo(expected.scoreOrder()));
        assertThat(actual.tags(), equalTo(expected.tags()));
        assertThat(actual.queryText(), equalTo(expected.queryText()));
    }
}
