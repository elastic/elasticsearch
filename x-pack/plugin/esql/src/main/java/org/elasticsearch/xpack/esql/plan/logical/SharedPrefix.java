/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import java.util.Objects;

/**
 * A plan that several {@code FORK} branches read as their input, and that runs once for all of them. The branches do not contain
 * it: each has a {@link SharedPrefixRef} that names it, so that no rule of the optimizer can change one branch's copy and not
 * another's, and so that the plan is optimized once, for what all the branches together read from it.
 * <p>
 * It is not a node of the plan. The plans that hold a reference to it are rewritten to hold a reference to the optimized one
 * ({@link #withPlan}).
 */
public final class SharedPrefix {
    private final String id;
    private final LogicalPlan plan;

    public SharedPrefix(String id, LogicalPlan plan) {
        this.id = Objects.requireNonNull(id);
        this.plan = Objects.requireNonNull(plan);
    }

    /**
     * Names the prefix among the ones of a query. Every branch that reads the prefix has a reference with this id.
     */
    public String id() {
        return id;
    }

    public LogicalPlan plan() {
        return plan;
    }

    public SharedPrefix withPlan(LogicalPlan newPlan) {
        return new SharedPrefix(id, newPlan);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        SharedPrefix other = (SharedPrefix) obj;
        return id.equals(other.id) && (plan == other.plan || plan.equals(other.plan));
    }

    @Override
    public String toString() {
        return "SharedPrefix[" + id + "]";
    }
}
