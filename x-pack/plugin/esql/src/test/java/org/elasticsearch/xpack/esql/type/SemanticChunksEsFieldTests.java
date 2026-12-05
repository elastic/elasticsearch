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
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.type.EsFieldTestUtils.randomKeywordEsField;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class SemanticChunksEsFieldTests extends AbstractEsFieldTypeTests<SemanticChunksEsField> {
    @Override
    protected SemanticChunksEsField createTestInstance() {
        return new SemanticChunksEsField(
            randomKeywordEsField(2),
            between(1, 10),
            randomBoolean(),
            between(1, 100),
            randomAlphaOfLength(8),
            null
        );
    }

    @Override
    protected SemanticChunksEsField mutateInstance(SemanticChunksEsField instance) {
        EsField source = instance.getExactField();
        int numChunks = instance.numChunks();
        boolean scoreOrder = instance.scoreOrder();
        int numWords = instance.numWords();
        String queryText = instance.queryText();
        switch (between(0, 4)) {
            case 0 -> source = randomValueOtherThan(source, () -> randomKeywordEsField(2));
            case 1 -> numChunks++;
            case 2 -> scoreOrder = scoreOrder == false;
            case 3 -> numWords++;
            case 4 -> queryText = randomValueOtherThan(queryText, () -> randomAlphaOfLength(8));
            default -> throw new IllegalArgumentException();
        }
        return new SemanticChunksEsField(source, numChunks, scoreOrder, numWords, queryText, null);
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        return new NamedWriteableRegistry(
            List.of(new NamedWriteableRegistry.Entry(QueryBuilder.class, MatchQueryBuilder.NAME, MatchQueryBuilder::new))
        );
    }

    public void testRoundTripWithBuilder() throws IOException {
        QueryBuilder builder = new MatchQueryBuilder("field", "query");
        SemanticChunksEsField field = createTestInstance().withQueryBuilder(builder);

        SemanticChunksEsField copy = copyInstance(field, TransportVersion.current());

        assertThat(copy.numChunks(), equalTo(field.numChunks()));
        assertThat(copy.scoreOrder(), equalTo(field.scoreOrder()));
        assertThat(copy.numWords(), equalTo(field.numWords()));
        assertThat(copy.queryText(), equalTo(field.queryText()));
        assertThat(copy.queryBuilder(), equalTo(builder));
        assertThat(copy.queryBuilder(), not(sameInstance(builder)));
        assertThat(copy.getDataType(), equalTo(DataType.KEYWORD));
    }

    public void testWriteToOldTransportVersionThrows() throws IOException {
        TransportVersion old = TransportVersionUtils.getPreviousVersion(SemanticChunksEsField.ESQL_TOP_SEMANTIC_CHUNKS);
        try (BytesStreamOutput output = new BytesStreamOutput(); var pso = new PlanStreamOutput(output, EsqlTestUtils.TEST_CFG)) {
            pso.setTransportVersion(old);
            expectThrows(IllegalStateException.class, () -> createTestInstance().writeTo(pso));
        }
    }

    public void testWithMethodsKeepValuesAndBuilder() {
        QueryBuilder builder = new MatchQueryBuilder("field", "query");
        SemanticChunksEsField field = createTestInstance().withQueryBuilder(builder);
        assertThat(field.queryBuilder(), sameInstance(builder));

        Map<String, EsField> newProperties = Map.of("raw", randomKeywordEsField(0));
        EsField withProperties = field.withProperties(newProperties);
        assertThat(withProperties, instanceOf(SemanticChunksEsField.class));
        assertThat(withProperties.getProperties(), equalTo(newProperties));
        assertSameValues(field, (SemanticChunksEsField) withProperties);
        assertThat(((SemanticChunksEsField) withProperties).queryBuilder(), sameInstance(builder));

        EsField withDataType = field.withDataType(DataType.TEXT);
        assertThat(withDataType, instanceOf(SemanticChunksEsField.class));
        assertSameValues(field, (SemanticChunksEsField) withDataType);
        assertThat(((SemanticChunksEsField) withDataType).queryBuilder(), sameInstance(builder));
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

    private static void assertSameValues(SemanticChunksEsField expected, SemanticChunksEsField actual) {
        assertThat(actual.numChunks(), equalTo(expected.numChunks()));
        assertThat(actual.scoreOrder(), equalTo(expected.scoreOrder()));
        assertThat(actual.numWords(), equalTo(expected.numWords()));
        assertThat(actual.queryText(), equalTo(expected.queryText()));
    }
}
