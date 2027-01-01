/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;

import static org.hamcrest.Matchers.sameInstance;

/**
 * Where an {@code INNER JOIN} on a subquery gets no filter that the golden tests can't show, as no query builds such a join yet. Where
 * it does get one, and what that becomes, are in {@code LogicalPlanOptimizerSubqueryJoinGoldenTests}.
 */
public class InnerJoinKeyFilterTests extends ESTestCase {

    /**
     * A join with conditions in {@code ON} lists the columns of each comparison as keys, {@code >=} included, so it gets no filter
     * that would take them for keys that must be equal.
     */
    public void testAddToLeavesJoinOnConditionsAlone() {
        ReferenceAttribute timestamp = new ReferenceAttribute(Source.EMPTY, null, "timestamp", DataType.LONG);
        ReferenceAttribute start = new ReferenceAttribute(Source.EMPTY, null, "start", DataType.LONG);
        SubqueryJoin join = new SubqueryJoin(
            Source.EMPTY,
            relation(timestamp),
            relation(start),
            JoinTypes.INNER,
            List.of(timestamp),
            List.of(start),
            new GreaterThanOrEqual(Source.EMPTY, timestamp, start)
        );

        assertThat(InnerJoinKeyFilter.addTo(join), sameInstance(join));
    }

    private static LocalRelation relation(Attribute... output) {
        return new LocalRelation(Source.EMPTY, List.of(output), EmptyLocalSupplier.EMPTY);
    }
}
