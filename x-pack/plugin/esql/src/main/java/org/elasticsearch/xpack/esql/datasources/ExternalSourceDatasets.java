/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

/**
 * Whether a physical plan reads external data, as seen by a node that received it over the wire: any
 * {@link ExternalSourceExec} in the physical tree or {@link ExternalRelation} inside a {@link FragmentExec}'s logical
 * fragment, wherever they sit (under an exchange, in a {@code UnionAll} branch, on the right side of a join), whether
 * or not it names a registered dataset.
 */
public final class ExternalSourceDatasets {

    private ExternalSourceDatasets() {}

    /** Walks the whole tree; {@code null} stands for a plan that was not sent (an absent lookup pre-join plan). */
    public static boolean hasExternalNode(@Nullable PhysicalPlan plan) {
        if (plan == null) {
            return false;
        }
        return plan.anyMatch(
            node -> node instanceof ExternalSourceExec
                || (node instanceof FragmentExec fragment && fragment.fragment().anyMatch(ExternalRelation.class::isInstance))
        );
    }
}
