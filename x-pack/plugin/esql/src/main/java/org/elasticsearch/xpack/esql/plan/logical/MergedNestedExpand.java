/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads.BranchCollection;
import org.elasticsearch.xpack.esql.capabilities.PostOptimizationVerificationAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * {@code NESTED_EXPAND} of a collection column of a merge's rows, a {@code FORK} or a subquery. The merged rows have no nested
 * documents of their own: those of each row are in the branch it comes from. So the expansion runs in each branch, where the
 * optimizer moves it, see {@code PushCollectionReadsIntoMerges}. Its child columns are those of every branch.
 */
public final class MergedNestedExpand extends AbstractNestedExpand implements PostOptimizationVerificationAware {
    private final Attribute column;
    private final List<BranchCollection> branches;

    public MergedNestedExpand(
        Source source,
        LogicalPlan child,
        Attribute column,
        List<Attribute> expanded,
        List<String> paths,
        List<BranchCollection> branches
    ) {
        super(source, child, expanded, paths);
        this.column = column;
        this.branches = List.copyOf(branches);
    }

    /** The merged collection whose objects become the rows. */
    public Attribute column() {
        return column;
    }

    /** What the expansion reads in each branch of the merge, in the order of the branches. */
    public List<BranchCollection> branches() {
        return branches;
    }

    @Override
    public MergedNestedExpand with(List<Attribute> newExpanded, List<String> newPaths) {
        return new MergedNestedExpand(source(), child(), column, newExpanded, newPaths, branches);
    }

    @Override
    public MergedNestedExpand replaceChild(LogicalPlan newChild) {
        return new MergedNestedExpand(source(), newChild, column, expanded, paths, branches);
    }

    @Override
    protected NodeInfo<MergedNestedExpand> info() {
        return NodeInfo.create(this, MergedNestedExpand::new, child(), column, expanded, paths, branches);
    }

    @Override
    public boolean expressionsResolved() {
        return column.resolved();
    }

    @Override
    protected AttributeSet computeReferences() {
        return column.references();
    }

    /** The collection stays a column, as an index's does, see {@link NestedExpand}. */
    @Override
    protected boolean replaces(Attribute attribute) {
        return false;
    }

    /** What is left after optimization follows a command the branches cannot run for the merged rows. */
    @Override
    public void postOptimizationVerification(Failures failures) {
        failures.add(
            fail(
                this,
                "NESTED_EXPAND reads each row's nested documents, so it cannot follow [{}]",
                MergedNestedReads.blocker(child(), MergedNestedReads::movesPast)
            )
        );
    }

    /** It is moved into the branches or refused on the coordinator, before a plan is sent. */
    @Override
    public void writeTo(StreamOutput out) {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), column, branches);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        MergedNestedExpand other = (MergedNestedExpand) obj;
        return column.equals(other.column) && branches.equals(other.branches);
    }
}
