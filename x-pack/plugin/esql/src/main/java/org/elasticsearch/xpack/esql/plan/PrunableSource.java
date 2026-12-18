/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.core.expression.Expression;

import java.util.List;

/**
 * Capability interface for source relations and source execution nodes that carry optional,
 * system-derived pruning conditions. Conditions are opportunistic and safely ignorable, and
 * {@link #withPruningConditions(List)} always appends deduplicated conditions rather than
 * overwriting. Because conditions are opaque to {@link QueryPlan} expression rewrites, references
 * may become stale across column pruning or renames; consumers must re-validate bindings against
 * current node output before applying them.
 */
public interface PrunableSource {

    TransportVersion ESQL_SOURCE_PRUNING_CONDITIONS = TransportVersion.fromName("esql_source_pruning_conditions");

    PruningConditions pruningConditionsHolder();

    default List<Expression> pruningConditions() {
        return pruningConditionsHolder().conditions();
    }

    /**
     * Returns a copy of this node with any unseen entries from {@code conditions} appended to its
     * existing pruning conditions. Appending already-present conditions is idempotent and returns
     * this node unchanged so fixpoint optimizer rules can converge.
     */
    PrunableSource withPruningConditions(List<Expression> conditions);
}
