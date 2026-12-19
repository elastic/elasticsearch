/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

public class PartitionPruningRuleTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    /**
     * The listing walk may cross an unbound NESTED_EXPAND only while it also drops the conditions on the columns the
     * expansion adds: crossing without that would let {@code WHERE items.qty == 3} narrow the listing.
     */
    public void testUnboundExpansionIsCrossedOnlyWithItsColumnsShadowed() {
        LogicalPlan expand = new NestedExpand(SRC, relation(), new UnresolvedAttribute(SRC, "items"));
        assertFalse(PartitionPruningRule.hintTransparent(expand));
        assertTrue(PartitionPruningRule.listingHintTransparent(expand));
        Predicate<String> shadowed = PartitionPruningRule.shadowed(expand);
        for (String name : List.of("items", "items.qty", "items.sku.code")) {
            assertTrue(name, shadowed.test(name));
        }
        for (String name : List.of("year", "items_total", "item")) {
            assertFalse(name, shadowed.test(name));
        }
    }

    /** A bound expansion is past the listing layer: it is not crossed. */
    public void testBoundExpansionIsNotCrossed() {
        LogicalPlan bound = new NestedExpand(SRC, relation(), null, "items", List.of(), List.of());
        assertFalse(PartitionPruningRule.listingHintTransparent(bound));
    }

    private static UnresolvedExternalRelation relation() {
        return new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, "s3://bucket/data/*.parquet"), Map.of());
    }
}
