/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.inference;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.metadata.EndpointMetadata.RerankScoring;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.randomLiteral;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class RerankTests extends ESTestCase {

    public void testScoringIsUnsetUntilResolved() {
        Rerank rerank = new Rerank(
            EMPTY,
            EsqlTestUtils.emptySource(),
            randomLiteral(DataType.KEYWORD),
            randomLiteral(DataType.INTEGER),
            randomLiteral(DataType.KEYWORD),
            randomFields(),
            referenceAttribute(MetadataAttribute.SCORE, DataType.DOUBLE)
        );
        assertThat(rerank.scoring(), nullValue());
    }

    public void testWithScoring() {
        RerankScoring scoring = randomFrom(RerankScoring.values());
        Rerank rerank = rerank(scoring);

        assertSame(rerank, rerank.withScoring(scoring));

        RerankScoring newScoring = randomValueOtherThan(scoring, RerankTests::randomScoring);
        Rerank updated = rerank.withScoring(newScoring);
        assertThat(updated.scoring(), equalTo(newScoring));
        assertThat(updated, not(equalTo(rerank)));
        assertThat(updated.withScoring(scoring), equalTo(rerank));
    }

    public void testCopiesKeepScoring() {
        RerankScoring scoring = randomFrom(RerankScoring.values());
        Rerank rerank = rerank(scoring);

        assertThat(rerank.withInferenceId(randomLiteral(DataType.KEYWORD)).scoring(), equalTo(scoring));
        assertThat(rerank.withRerankFields(randomFields()).scoring(), equalTo(scoring));
        assertThat(rerank.withScoreAttribute(referenceAttribute(randomIdentifier(), DataType.DOUBLE)).scoring(), equalTo(scoring));
        assertThat(rerank.withTimeout(TimeValue.timeValueMillis(randomLongBetween(1, 300_000))).scoring(), equalTo(scoring));
        assertThat(rerank.withGeneratedNames(List.of(randomIdentifier())).scoring(), equalTo(scoring));
        assertThat(as(rerank.replaceChild(EsqlTestUtils.emptySource()), Rerank.class).scoring(), equalTo(scoring));
    }

    private static Rerank rerank(RerankScoring scoring) {
        return new Rerank(
            EMPTY,
            EsqlTestUtils.emptySource(),
            randomLiteral(DataType.KEYWORD),
            randomLiteral(DataType.INTEGER),
            randomLiteral(DataType.KEYWORD),
            randomFields(),
            referenceAttribute(MetadataAttribute.SCORE, DataType.DOUBLE),
            null,
            scoring
        );
    }

    private static List<Alias> randomFields() {
        return randomList(1, 10, () -> new Alias(EMPTY, randomIdentifier(), randomLiteral(DataType.KEYWORD)));
    }

    private static RerankScoring randomScoring() {
        return randomBoolean() ? null : randomFrom(RerankScoring.values());
    }
}
