/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Constraint;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.InversionOutcome;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Fail-closed walker that traces positive {@link SemiJoin} left keys down a unary operator chain to an underlying
 * {@link LeafPlan} and attaches derived pruning conditions strictly along the walked root and depth.
 * <p>
 * Only {@link Eval}, {@link Project} (including {@code Keep}, but excluding {@link ResolvingProject}), {@link Filter},
 * and {@link OrderBy} may be crossed; every other operator stops the walk fail-closed.
 */
public final class SourcePruningWalker {

    private SourcePruningWalker() {}

    /** Result of walking one or more {@link SemiJoin} keys from {@link SemiJoin#left()} toward its leaf. */
    public sealed interface WalkResult permits WalkResult.Sound, WalkResult.Empty, WalkResult.Unsupported {
        WalkResult EMPTY = new Empty();
        WalkResult UNSUPPORTED = new Unsupported();

        /** Internal unary attachment recipe bound to the walked {@code leftRoot}, {@code depth}, and {@code leaf}. */
        final class Sound implements WalkResult {
            private final LogicalPlan leftRoot;
            private final int depth;
            private final LeafPlan leaf;
            private final List<Expression> conditions;

            private Sound(LogicalPlan leftRoot, int depth, LeafPlan leaf, List<Expression> conditions) {
                this.leftRoot = leftRoot;
                this.depth = depth;
                this.leaf = leaf;
                this.conditions = List.copyOf(conditions);
            }

            public LeafPlan leaf() {
                return leaf;
            }

            public List<Expression> conditions() {
                return conditions;
            }
        }

        record Empty() implements WalkResult {}

        record Unsupported() implements WalkResult {}
    }

    /** Callback used by {@link #attach} to append derived conditions onto the walked leaf occurrence. */
    @FunctionalInterface
    public interface LeafConditionAttacher {
        LeafPlan attach(LeafPlan leaf, List<Expression> conditions);
    }

    /** Walks a single configured key ordinal of a positive {@link SemiJoin}. */
    public static WalkResult walk(SemiJoin semiJoin, int keyIndex, List<Literal> candidateValues, FilterExpressionInverter inverter) {
        if (isValidSemiJoin(semiJoin) == false || inverter == null) {
            return WalkResult.UNSUPPORTED;
        }
        if (keyIndex < 0 || keyIndex >= semiJoin.config().leftFields().size()) {
            return WalkResult.UNSUPPORTED;
        }
        return walkKey(semiJoin.left(), semiJoin.config().leftFields().get(keyIndex), candidateValues, inverter);
    }

    /** Walks all configured keys of a positive {@link SemiJoin}, grouping sound conditions into one unary recipe. */
    public static WalkResult walk(SemiJoin semiJoin, List<List<Literal>> candidateValuesPerKey, FilterExpressionInverter inverter) {
        if (isValidSemiJoin(semiJoin) == false || inverter == null || candidateValuesPerKey == null) {
            return WalkResult.UNSUPPORTED;
        }
        List<Attribute> leftFields = semiJoin.config().leftFields();
        if (candidateValuesPerKey.size() != leftFields.size()) {
            return WalkResult.UNSUPPORTED;
        }
        LogicalPlan leftRoot = semiJoin.left();
        int targetDepth = -1;
        LeafPlan targetLeaf = null;
        List<Expression> conditions = new ArrayList<>(leftFields.size());
        for (int i = 0; i < leftFields.size(); i++) {
            WalkResult keyResult = walkKey(leftRoot, leftFields.get(i), candidateValuesPerKey.get(i), inverter);
            switch (keyResult) {
                case WalkResult.Empty e -> {
                    return WalkResult.EMPTY;
                }
                case WalkResult.Unsupported u -> {
                }
                case WalkResult.Sound s -> {
                    assert targetDepth == -1 || targetDepth == s.depth : "unary walk depth mismatch";
                    assert targetLeaf == null || targetLeaf == s.leaf : "unary walk leaf mismatch";
                    targetDepth = s.depth;
                    targetLeaf = s.leaf;
                    conditions.addAll(s.conditions);
                }
            }
        }
        return conditions.isEmpty() ? WalkResult.UNSUPPORTED : new WalkResult.Sound(leftRoot, targetDepth, targetLeaf, conditions);
    }

    private static boolean isValidSemiJoin(SemiJoin semiJoin) {
        return semiJoin != null
            && semiJoin.config().type() == JoinTypes.SEMI
            && semiJoin.left() != null
            && semiJoin.config().leftFields().isEmpty() == false
            && semiJoin.config().leftFields().size() == semiJoin.config().rightFields().size();
    }

    private static WalkResult walkKey(
        LogicalPlan leftRoot,
        Attribute key,
        List<Literal> candidateValues,
        FilterExpressionInverter inverter
    ) {
        if (key == null) {
            return WalkResult.UNSUPPORTED;
        }
        var initial = FilterExpressionInverter.valueSet(key.dataType(), candidateValues);
        if (initial.isEmpty()) {
            return WalkResult.UNSUPPORTED;
        }
        return walkUnary(leftRoot, leftRoot, key, initial.get(), inverter, 0);
    }

    private static WalkResult walkUnary(
        LogicalPlan leftRoot,
        LogicalPlan plan,
        Attribute currentAttr,
        Constraint currentConstraint,
        FilterExpressionInverter inverter,
        int depth
    ) {
        if (plan instanceof LeafPlan leaf) {
            Attribute leafAttr = findById(leaf.output(), currentAttr.id());
            if (leafAttr == null || leafAttr.dataType() != currentConstraint.dataType()) {
                return WalkResult.UNSUPPORTED;
            }
            return FilterExpressionInverter.materializeTerminal(Source.EMPTY, leafAttr, currentConstraint)
                .<WalkResult>map(cond -> new WalkResult.Sound(leftRoot, depth, leaf, List.of(cond)))
                .orElse(WalkResult.UNSUPPORTED);
        }

        if (plan instanceof Filter || plan instanceof OrderBy) {
            UnaryPlan unary = (UnaryPlan) plan;
            Attribute childAttr = findMatchingChildAttr(unary.child(), currentAttr.id(), currentConstraint);
            return childAttr == null
                ? WalkResult.UNSUPPORTED
                : walkUnary(leftRoot, unary.child(), childAttr, currentConstraint, inverter, depth + 1);
        }

        if (plan instanceof Project project && (plan instanceof ResolvingProject) == false) {
            Attribute projected = resolveProjectLineage(project, currentAttr.id());
            Attribute childAttr = projected == null ? null : findMatchingChildAttr(project.child(), projected.id(), currentConstraint);
            return childAttr == null
                ? WalkResult.UNSUPPORTED
                : walkUnary(leftRoot, project.child(), childAttr, currentConstraint, inverter, depth + 1);
        }

        if (plan instanceof Eval eval) {
            Attribute target = currentAttr;
            Constraint constraint = currentConstraint;
            List<Alias> fields = eval.fields();
            // Reverse evaluation order by NameId so later aliases see earlier ones and shadowed names stay distinct.
            for (int i = fields.size() - 1; i >= 0; i--) {
                Alias field = fields.get(i);
                if (field.toAttribute().id().equals(target.id())) {
                    switch (inverter.invert(field.child(), constraint)) {
                        case InversionOutcome.Empty e -> {
                            return WalkResult.EMPTY;
                        }
                        case InversionOutcome.Unsupported u -> {
                            return WalkResult.UNSUPPORTED;
                        }
                        case InversionOutcome.Sound(Attribute nextAttr, Constraint nextConstraint) -> {
                            target = nextAttr;
                            constraint = nextConstraint;
                        }
                    }
                }
            }
            Attribute childAttr = findMatchingChildAttr(eval.child(), target.id(), constraint);
            return childAttr == null
                ? WalkResult.UNSUPPORTED
                : walkUnary(leftRoot, eval.child(), childAttr, constraint, inverter, depth + 1);
        }

        return WalkResult.UNSUPPORTED;
    }

    @Nullable
    private static Attribute resolveProjectLineage(Project project, NameId targetId) {
        for (NamedExpression ne : project.projections()) {
            if (ne.toAttribute().id().equals(targetId)) {
                if (ne instanceof Attribute attr) {
                    return attr;
                }
                if (ne instanceof Alias alias && alias.child() instanceof Attribute attr) {
                    return attr;
                }
                return null;
            }
        }
        return null;
    }

    @Nullable
    private static Attribute findMatchingChildAttr(LogicalPlan child, NameId targetId, Constraint constraint) {
        Attribute childAttr = findById(child.output(), targetId);
        return childAttr != null && childAttr.dataType() == constraint.dataType() ? childAttr : null;
    }

    @Nullable
    private static Attribute findById(List<Attribute> attributes, NameId targetId) {
        for (Attribute attr : attributes) {
            if (attr.id().equals(targetId)) {
                return attr;
            }
        }
        return null;
    }

    /**
     * Rebuilds only the walked unary path under {@code leftRoot} in one batch and passes all derived conditions to
     * {@code attacher}. Rejects if {@code leftRoot} is not the exact root bound to {@code recipe}.
     */
    public static LogicalPlan attach(LogicalPlan leftRoot, WalkResult.Sound recipe, LeafConditionAttacher attacher) {
        Objects.requireNonNull(leftRoot, "leftRoot must not be null");
        Objects.requireNonNull(recipe, "recipe must not be null");
        Objects.requireNonNull(attacher, "attacher must not be null");
        if (leftRoot != recipe.leftRoot) {
            throw new IllegalArgumentException("Pruning recipe does not belong to the supplied root");
        }
        return replaceAtDepth(leftRoot, recipe.depth, recipe.leaf, recipe.conditions, attacher);
    }

    private static LogicalPlan replaceAtDepth(
        LogicalPlan node,
        int remainingDepth,
        LeafPlan expectedLeaf,
        List<Expression> conditions,
        LeafConditionAttacher attacher
    ) {
        if (remainingDepth == 0) {
            if (node != expectedLeaf) {
                throw new IllegalStateException("Expected walked leaf at pruning depth, found [" + node.getClass().getName() + "]");
            }
            return Objects.requireNonNull(attacher.attach(expectedLeaf, conditions), "attacher must not return null");
        }
        if (node instanceof UnaryPlan unary) {
            return unary.replaceChild(replaceAtDepth(unary.child(), remainingDepth - 1, expectedLeaf, conditions, attacher));
        }
        throw new IllegalStateException("Expected UnaryPlan along pruning path, found [" + node.getClass().getName() + "]");
    }
}
