/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * A sub-plan that has not run, put back on the right side of its {@link SubPlanJoin} in place of its {@link SubPlanHolder}, for as
 * long as a rule rewrites the plan as a whole.
 * <p>
 * A rule that only sees a holder cannot tell which columns of the sub-plan the rest of the plan reads, and a rule that only sees the
 * sub-plan has to assume all of them are read. Pruning columns needs both. This node adds nothing to the plan but the holder's
 * {@link #id()}, so that the sub-plan, which the rule may have changed, is found again and goes back under that id.
 * <p>
 * It exists only inside such a rewrite: no plan that is run, mapped or sent to another node contains one.
 */
public class PendingSubPlan extends UnaryPlan {

    private final int id;

    /**
     * @param id      the id of the holder that the sub-plan's result goes to
     * @param subPlan the right side the join had before the holder took its place
     */
    public PendingSubPlan(Source source, int id, LogicalPlan subPlan) {
        super(source, subPlan);
        this.id = id;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    public int id() {
        return id;
    }

    @Override
    public List<Attribute> output() {
        return child().output();
    }

    @Override
    protected AttributeSet computeReferences() {
        return AttributeSet.EMPTY;
    }

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    @Override
    public PendingSubPlan replaceChild(LogicalPlan newChild) {
        return new PendingSubPlan(source(), id, newChild);
    }

    @Override
    protected NodeInfo<PendingSubPlan> info() {
        return NodeInfo.create(this, PendingSubPlan::new, id, child());
    }

    @Override
    public int hashCode() {
        return Objects.hash(PendingSubPlan.class, id, child());
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        PendingSubPlan other = (PendingSubPlan) obj;
        return id == other.id && Objects.equals(child(), other.child());
    }
}
