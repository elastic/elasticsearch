/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.PrunableSource;
import org.elasticsearch.xpack.esql.plan.PruningConditions;
import org.elasticsearch.xpack.esql.plan.PruningConditionsTests;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

public class EsSourceExecSerializationTests extends AbstractPhysicalPlanSerializationTests<EsSourceExec> {
    public static EsSourceExec randomEsSourceExec() {
        List<Attribute> attrs = randomFieldAttributes(1, 10, false);
        PruningConditions pruning = randomBoolean()
            ? PruningConditions.EMPTY
            : PruningConditions.of(List.of(PruningConditionsTests.eqCond(attrs.getFirst(), randomAlphaOfLength(4))));
        return new EsSourceExec(
            randomSource(),
            randomIdentifier(),
            randomFrom(IndexMode.availableModes()),
            attrs,
            new TermQueryBuilder(randomAlphaOfLength(5), randomAlphaOfLength(5)),
            pruning
        );
    }

    @Override
    protected EsSourceExec createTestInstance() {
        return randomEsSourceExec();
    }

    @Override
    protected EsSourceExec mutateInstance(EsSourceExec instance) throws IOException {
        String indexPattern = instance.indexPattern();
        IndexMode indexMode = instance.indexMode();
        List<Attribute> attributes = instance.output();
        QueryBuilder query = instance.query();
        PruningConditions pruning = instance.pruningConditionsHolder();
        switch (between(0, 4)) {
            case 0 -> indexPattern = randomValueOtherThan(indexPattern, ESTestCase::randomIdentifier);
            case 1 -> indexMode = randomValueOtherThan(indexMode, () -> randomFrom(IndexMode.availableModes()));
            case 2 -> attributes = randomValueOtherThan(attributes, () -> randomFieldAttributes(1, 10, false));
            case 3 -> query = randomValueOtherThan(query, () -> new TermQueryBuilder(randomAlphaOfLength(5), randomAlphaOfLength(5)));
            case 4 -> {
                Attribute firstAttr = attributes.getFirst();
                pruning = randomValueOtherThan(
                    pruning,
                    () -> PruningConditions.of(List.of(PruningConditionsTests.eqCond(firstAttr, randomAlphaOfLength(5))))
                );
            }
            default -> throw new IllegalStateException();
        }
        return new EsSourceExec(instance.source(), indexPattern, indexMode, attributes, query, pruning);
    }

    public void testPruningConditionsRoundTripAndDroppedOnOlderVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(PrunableSource.ESQL_SOURCE_PRUNING_CONDITIONS);
        List<Attribute> attrs = randomFieldAttributes(1, 3, false, before);
        EsSourceExec expectedOld = new EsSourceExec(PruningConditionsTests.esRel(attrs));
        EsSourceExec original = expectedOld.withPruningConditions(List.of(PruningConditionsTests.eqCond(attrs.getFirst(), "v1")));
        assertThat(copyInstance(original, TransportVersion.current()), equalTo(original));
        assertThat(copyInstance(original, before), equalTo(expectedOld));
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }
}
