/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads.BranchCollection;
import org.elasticsearch.xpack.esql.capabilities.PostOptimizationPlanVerificationAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * A {@link NestedAny} over a collection column of a merge's rows, a {@code FORK} or a subquery. The merged rows have no nested
 * documents of their own: those of each row are in the branch it comes from. So the predicate runs in each branch, where the
 * optimizer moves it, see {@code PushCollectionReadsIntoMerges}. Its inputs are the fields of every branch's nested objects that the
 * body reads, by their path below an object.
 * <p>
 * The merged collection is its second child, so the rules that rename columns rename it too.
 */
public final class MergedNestedPredicate extends AbstractNestedPredicate implements PostOptimizationPlanVerificationAware {
    private final List<BranchCollection> branches;

    public MergedNestedPredicate(
        Source source,
        String path,
        Expression body,
        List<Attribute> inputs,
        List<String> relativePaths,
        Attribute column,
        List<BranchCollection> branches,
        Configuration configuration
    ) {
        super(source, path, List.of(body, column), inputs, relativePaths, configuration);
        this.branches = List.copyOf(branches);
    }

    /** The merged collection the predicate reads. */
    public Attribute column() {
        return (Attribute) children().get(1);
    }

    /** What the predicate reads in each branch of the merge, in the order of the branches. */
    public List<BranchCollection> branches() {
        return branches;
    }

    @Override
    public AttributeSet references() {
        return super.references().combine(column().references());
    }

    @Override
    protected NodeInfo<MergedNestedPredicate> info() {
        return NodeInfo.create(
            this,
            MergedNestedPredicate::new,
            path(),
            body(),
            inputs(),
            relativePaths(),
            column(),
            branches,
            configuration()
        );
    }

    @Override
    public MergedNestedPredicate replaceChildren(List<Expression> newChildren) {
        return new MergedNestedPredicate(
            source(),
            path(),
            newChildren.getFirst(),
            inputs(),
            relativePaths(),
            (Attribute) newChildren.get(1),
            branches,
            configuration()
        );
    }

    /** What is left after optimization follows a command the branches cannot run for the merged rows. */
    @Override
    public BiConsumer<LogicalPlan, Failures> postOptimizationPlanVerification() {
        return (plan, failures) -> failures.add(
            fail(
                this,
                "NESTED_ANY reads each row's nested documents, so it cannot follow [{}]",
                MergedNestedReads.blocker(plan.children().getFirst(), MergedNestedReads::keepsDocuments)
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
    public boolean equals(Object obj) {
        return super.equals(obj) && branches.equals(((MergedNestedPredicate) obj).branches);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), branches);
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(EvaluatorMapper.ToEvaluator toEvaluator) {
        throw new UnsupportedOperationException("NESTED_ANY over the merged collection [" + path() + "] runs in the branches of the merge");
    }
}
