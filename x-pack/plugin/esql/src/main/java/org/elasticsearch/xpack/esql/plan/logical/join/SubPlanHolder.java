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
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Stands on the right side of a {@link SubPlanJoin} for the result of a sub-plan that has not run yet. The sub-plan itself is kept
 * outside the plan, under the holder's {@link #id()}, so the plan names what it waits for instead of containing it. When the sub-plan
 * has run, every join that reads the holder is rewritten with the result (see {@link SubPlanJoin#withSubPlanResult}).
 * <p>
 * A holder exists only on the coordinator, between logical optimization and the mapping of the plan it is in: a plan is mapped only
 * when none of its holders is left.
 */
public class SubPlanHolder extends LeafPlan {

    private final int id;
    private final List<Attribute> output;
    private final List<Attribute> inputs;

    /**
     * @param id     names the sub-plan whose result goes here; two holders with the same id read the same result
     * @param output the output of the sub-plan
     * @param inputs the attributes of the join's left side that the sub-plan reads, which is none unless the sub-plan is built from
     *               that left side, as for {@link InlineJoin}. They are the holder's references, so a rule that runs between two
     *               sub-plans does not prune them from the left side.
     */
    public SubPlanHolder(Source source, int id, List<Attribute> output, List<Attribute> inputs) {
        super(source);
        this.id = id;
        this.output = output;
        this.inputs = inputs;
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

    public List<Attribute> inputs() {
        return inputs;
    }

    @Override
    public List<Attribute> output() {
        return output;
    }

    @Override
    protected AttributeSet computeReferences() {
        return AttributeSet.of(inputs);
    }

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    @Override
    protected NodeInfo<SubPlanHolder> info() {
        return NodeInfo.create(this, SubPlanHolder::new, id, output, inputs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(SubPlanHolder.class, id, output, inputs);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        SubPlanHolder other = (SubPlanHolder) obj;
        return id == other.id && Objects.equals(output, other.output) && Objects.equals(inputs, other.inputs);
    }
}
