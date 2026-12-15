/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.metadata.EndpointMetadata.RerankScoring;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.inference.RerankExec;
import org.elasticsearch.xpack.esql.session.Versioned;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.randomLiteral;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code Rerank} maps to a {@link RerankExec} that carries everything the operator needs, including how the endpoint scores.
 */
public class RerankMapperTests extends ESTestCase {

    public void testRerankMapsToRerankExec() {
        RerankScoring scoring = randomBoolean() ? null : randomFrom(RerankScoring.values());
        TimeValue timeout = randomBoolean() ? null : TimeValue.timeValueMillis(randomLongBetween(1, 300_000));
        Rerank rerank = new Rerank(
            EMPTY,
            EsqlTestUtils.emptySource(),
            randomLiteral(DataType.KEYWORD),
            randomLiteral(DataType.INTEGER),
            randomLiteral(DataType.KEYWORD),
            randomList(1, 10, () -> new Alias(EMPTY, randomIdentifier(), randomLiteral(DataType.KEYWORD))),
            referenceAttribute(MetadataAttribute.SCORE, DataType.DOUBLE),
            timeout,
            scoring
        );

        PhysicalPlan physical = new Mapper().map(new Versioned<>(rerank, TransportVersion.current()));

        RerankExec rerankExec = as(physical, RerankExec.class);
        assertThat(rerankExec.inferenceId(), equalTo(rerank.inferenceId()));
        assertThat(rerankExec.queryText(), equalTo(rerank.queryText()));
        assertThat(rerankExec.rerankFields(), equalTo(rerank.rerankFields()));
        assertThat(rerankExec.scoreAttribute(), equalTo(rerank.scoreAttribute()));
        assertThat(rerankExec.timeout(), equalTo(timeout));
        assertThat(rerankExec.scoring(), equalTo(scoring));
    }
}
