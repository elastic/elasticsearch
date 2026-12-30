/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinType;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * Joins its left side's rows to the rows of local data, the build side, on equal keys.
 * <p>
 * A {@link JoinTypes#LEFT} join keeps a left row that matches nothing, with nulls for the build side's columns. A
 * {@link JoinTypes#INNER} join drops it as soon as the lookup finds no match, so it is never expanded or given values.
 * <p>
 * Never serialized: the {@code Mapper} only puts it in the coordinator's plan, never below an exchange, and a data node builds
 * its own from the logical join that reaches it inside a {@link FragmentExec}.
 */
public class HashJoinExec extends BinaryExec implements EstimatesRowSize {
    private final List<Attribute> leftFields;
    private final List<Attribute> rightFields;
    private final List<Attribute> addedFields;
    private final JoinType type;
    /** Whether the build side may repeat a key. See {@code HashJoin} for what that changes. */
    private final boolean repeatedKeys;
    private volatile List<Attribute> lazyOutput;

    public HashJoinExec(
        Source source,
        PhysicalPlan left,
        PhysicalPlan hashData,
        List<Attribute> leftFields,
        List<Attribute> rightFields,
        List<Attribute> addedFields,
        JoinType type,
        boolean repeatedKeys
    ) {
        super(source, left, hashData);
        if (type != JoinTypes.LEFT && type != JoinTypes.INNER) {
            throw new IllegalArgumentException("unsupported hash join type [" + type + "]");
        }
        this.leftFields = leftFields;
        this.rightFields = rightFields;
        this.addedFields = addedFields;
        this.type = type;
        this.repeatedKeys = repeatedKeys;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    public PhysicalPlan joinData() {
        return right();
    }

    public List<Attribute> leftFields() {
        return leftFields;
    }

    public List<Attribute> rightFields() {
        return rightFields;
    }

    public JoinType type() {
        return type;
    }

    public boolean repeatedKeys() {
        return repeatedKeys;
    }

    public List<Attribute> addedFields() {
        return addedFields;
    }

    @Override
    public PhysicalPlan estimateRowSize(State state) {
        state.add(false, addedFields);
        return this;
    }

    @Override
    public List<Attribute> output() {
        List<Attribute> output = lazyOutput;
        if (output == null) {
            output = mergeOutputAttributes(addedFields, left().output());
            lazyOutput = output;
        }
        return output;
    }

    @Override
    public AttributeSet inputSet() {
        // TODO: this is a hack until qualifiers land since the right side is always materialized
        return left().outputSet();
    }

    @Override
    protected AttributeSet computeReferences() {
        return Expressions.references(leftFields);
    }

    @Override
    public AttributeSet leftReferences() {
        return Expressions.references(leftFields);
    }

    @Override
    public AttributeSet rightReferences() {
        return Expressions.references(rightFields);
    }

    @Override
    public HashJoinExec replaceChildren(PhysicalPlan left, PhysicalPlan right) {
        return new HashJoinExec(source(), left, right, leftFields, rightFields, addedFields, type, repeatedKeys);
    }

    @Override
    protected NodeInfo<? extends PhysicalPlan> info() {
        return NodeInfo.create(this, HashJoinExec::new, left(), right(), leftFields, rightFields, addedFields, type, repeatedKeys);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (super.equals(o) == false) {
            return false;
        }
        HashJoinExec hash = (HashJoinExec) o;
        return leftFields.equals(hash.leftFields)
            && rightFields.equals(hash.rightFields)
            && addedFields.equals(hash.addedFields)
            && type == hash.type
            && repeatedKeys == hash.repeatedKeys;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), leftFields, rightFields, addedFields, type, repeatedKeys);
    }
}
