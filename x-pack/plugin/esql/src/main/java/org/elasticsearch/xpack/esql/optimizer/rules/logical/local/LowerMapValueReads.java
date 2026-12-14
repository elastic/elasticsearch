/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.local;

import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapValueRead;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FlattenedKeyRead;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.rule.Rule;

/**
 * Replaces the read of a child from a map-like field of an index by the form that the node which holds the index can read from
 * the index, see {@link FlattenedKeyRead}. A read from any other value stays a {@link MapValueRead}, which parses the child out
 * of the value.
 * <p>
 * This is done here and not on the coordinator because how a child is best read is a matter of how the map is stored, which only
 * the node that holds it knows. The plan on the wire says what is read, not how.
 * <p>
 * A read is replaced where the map is a field in the plan of this node, which the column of a {@code LOOKUP JOIN} is, too, as
 * it is for a {@code FIELD_EXTRACT}. Whether the child is then loaded from the index is decided where a {@code FIELD_EXTRACT}
 * is planned, and a read that is not loaded that way parses the child out of the value. A read over a value that the query
 * computed stays as it is, and so does every read on the node of a lookup index, which does not run this rule.
 */
public class LowerMapValueReads extends Rule<LogicalPlan, LogicalPlan> {

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        return plan.transformExpressionsDown(MapValueRead.class, FlattenedKeyRead::lower);
    }
}
