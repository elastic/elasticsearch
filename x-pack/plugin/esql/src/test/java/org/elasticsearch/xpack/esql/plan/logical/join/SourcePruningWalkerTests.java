/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.Order.NullsPosition;
import org.elasticsearch.xpack.esql.expression.Order.OrderDirection;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.RangeBounds;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.StepResult;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.ValueSet;
import org.elasticsearch.xpack.esql.plan.logical.join.SourcePruningWalker.WalkResult;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class SourcePruningWalkerTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    /** Test-only leaf container that records appended conditions without touching PrunableSource (K3). */
    private static final class TestPrunableLeaf extends LeafPlan {
        private final String relationName;
        private final List<Attribute> output;
        private final List<Expression> conditions;

        private TestPrunableLeaf(String relationName, List<Attribute> output, List<Expression> conditions) {
            super(SRC);
            this.relationName = relationName;
            this.output = output;
            this.conditions = List.copyOf(conditions);
        }

        private TestPrunableLeaf appendConditions(List<Expression> extra) {
            List<Expression> combined = new ArrayList<>(conditions.size() + extra.size());
            combined.addAll(conditions);
            combined.addAll(extra);
            return new TestPrunableLeaf(relationName, output, combined);
        }

        @Override
        public List<Attribute> output() {
            return output;
        }

        @Override
        public boolean expressionsResolved() {
            return true;
        }

        @Override
        protected NodeInfo<TestPrunableLeaf> info() {
            return NodeInfo.create(this, (s, out, conds) -> new TestPrunableLeaf(relationName, out, conds), output, conditions);
        }

        @Override
        public String getWriteableName() {
            throw new UnsupportedOperationException("test-only");
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("test-only");
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof TestPrunableLeaf that
                && Objects.equals(relationName, that.relationName)
                && Objects.equals(output, that.output)
                && Objects.equals(conditions, that.conditions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(relationName, output, conditions);
        }
    }

    private static final class UnknownUnaryPlan extends UnaryPlan {
        private UnknownUnaryPlan(LogicalPlan child) {
            super(SRC, child);
        }

        @Override
        public UnaryPlan replaceChild(LogicalPlan newChild) {
            return new UnknownUnaryPlan(newChild);
        }

        @Override
        public boolean expressionsResolved() {
            return true;
        }

        @Override
        protected NodeInfo<UnknownUnaryPlan> info() {
            return NodeInfo.create(this, (s, c) -> new UnknownUnaryPlan(c), child());
        }

        @Override
        public String getWriteableName() {
            throw new UnsupportedOperationException("test-only");
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("test-only");
        }
    }

    private static FieldAttribute fieldAttr(String name, DataType type) {
        return new FieldAttribute(SRC, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static Attribute refAttr(String name, DataType type) {
        return new ReferenceAttribute(SRC, name, type);
    }

    private static Literal longLit(long v) {
        return new Literal(SRC, v, DataType.LONG);
    }

    private static In in(Attribute attr, List<Literal> vals) {
        return new In(SRC, attr, List.copyOf(vals));
    }

    private static SemiJoin semiJoin(LogicalPlan left, Attribute... leftKeys) {
        List<Attribute> rightKeys = new ArrayList<>(leftKeys.length);
        for (int i = 0; i < leftKeys.length; i++) {
            rightKeys.add(refAttr("sub_k" + i, leftKeys[i].dataType()));
        }
        return new SemiJoin(SRC, left, new LocalRelation(SRC, rightKeys, EmptyLocalSupplier.EMPTY), List.of(leftKeys), rightKeys);
    }

    private static LogicalPlan attach(LogicalPlan root, WalkResult result) {
        assertThat(result, instanceOf(WalkResult.Sound.class));
        return SourcePruningWalker.attach(root, (WalkResult.Sound) result, (l, conds) -> ((TestPrunableLeaf) l).appendConditions(conds));
    }

    private static FilterExpressionInverter testInverter(boolean mulAsRange) {
        return FilterExpressionInverter.of((expr, constraint) -> {
            if (expr instanceof Add add
                && add.right() instanceof Literal lit
                && lit.value() instanceof Long delta
                && constraint instanceof ValueSet vs
                && vs.dataType() == DataType.LONG) {
                return StepResult.step(
                    add.left(),
                    new ValueSet(DataType.LONG, vs.values().stream().map(l -> longLit((long) l.value() - delta)).toList())
                );
            }
            if (expr instanceof Mul mul
                && mul.right() instanceof Literal lit
                && lit.value() instanceof Long k
                && constraint instanceof ValueSet vs
                && vs.dataType() == DataType.LONG) {
                if (mulAsRange) {
                    long min = vs.values().stream().mapToLong(l -> (long) l.value()).min().orElseThrow() / k;
                    long max = vs.values().stream().mapToLong(l -> (long) l.value()).max().orElseThrow() / k;
                    return StepResult.step(mul.left(), RangeBounds.between(DataType.LONG, longLit(min), true, longLit(max), true));
                }
                return StepResult.step(
                    mul.left(),
                    new ValueSet(DataType.LONG, vs.values().stream().map(l -> longLit((long) l.value() / k)).toList())
                );
            }
            return StepResult.UNSUPPORTED;
        });
    }

    public void testAllowsProjectKeepFilterOrderByAndRenames() {
        FieldAttribute raw = fieldAttr("raw_id", DataType.LONG);
        FieldAttribute other = fieldAttr("other", DataType.KEYWORD);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(raw, other), List.of());

        Alias rename1 = new Alias(SRC, "renamed_1", raw);
        Project project = new Project(SRC, leaf, List.of(rename1, other));
        Alias rename2 = new Alias(SRC, "renamed_2", rename1.toAttribute());
        Keep keep = new Keep(SRC, project, List.of(rename2));
        Attribute renamed2 = rename2.toAttribute();
        Filter filter = new Filter(SRC, keep, Literal.TRUE);
        OrderBy orderBy = new OrderBy(SRC, filter, List.of(new Order(SRC, renamed2, OrderDirection.ASC, NullsPosition.LAST)));

        SemiJoin join = semiJoin(orderBy, renamed2);
        List<Literal> vals = List.of(longLit(7L), longLit(9L));

        WalkResult result = SourcePruningWalker.walk(join, 0, vals, FilterExpressionInverter.production());
        assertThat(result, instanceOf(WalkResult.Sound.class));
        WalkResult.Sound sound = (WalkResult.Sound) result;
        assertThat(sound.leaf(), is(leaf));
        assertThat(sound.conditions(), contains(in(raw, vals)));

        OrderBy updated = (OrderBy) attach(join.left(), result);
        Filter updatedFilter = (Filter) updated.child();
        Keep updatedKeep = (Keep) updatedFilter.child();
        Project updatedProject = (Project) updatedKeep.child();
        TestPrunableLeaf updatedLeaf = (TestPrunableLeaf) updatedProject.child();
        assertThat(updatedLeaf.conditions, contains(in(raw, vals)));

        // Rebuilding Project/Keep/Filter/OrderBy preserves output attribute IDs and parent sort references.
        assertEquals(project.output().stream().map(Attribute::id).toList(), updatedProject.output().stream().map(Attribute::id).toList());
        assertEquals(keep.output().stream().map(Attribute::id).toList(), updatedKeep.output().stream().map(Attribute::id).toList());
        assertEquals(orderBy.output().stream().map(Attribute::id).toList(), updated.output().stream().map(Attribute::id).toList());
        Attribute updatedSortRef = (Attribute) updated.order().get(0).child();
        assertEquals(renamed2.id(), updatedSortRef.id());
        assertTrue(updatedFilter.outputSet().contains(updatedSortRef));
    }

    public void testDeclinesResolvingProject() {
        FieldAttribute raw = fieldAttr("raw_id", DataType.LONG);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(raw), List.of());

        ResolvingProject resolvingProject = new ResolvingProject(
            SRC,
            leaf,
            new ResolvingProject.Command(ResolvingProject.Kind.RENAME, List.of(), in -> List.of(new Alias(SRC, "renamed", in.get(0))))
        );
        Attribute renamed = resolvingProject.output().get(0);
        OrderBy orderBy = new OrderBy(SRC, resolvingProject, List.of(new Order(SRC, renamed, OrderDirection.ASC, NullsPosition.LAST)));

        SemiJoin directJoin = semiJoin(resolvingProject, renamed);
        assertThat(
            SourcePruningWalker.walk(directJoin, 0, List.of(longLit(7L)), FilterExpressionInverter.production()),
            instanceOf(WalkResult.Unsupported.class)
        );
        SemiJoin join = semiJoin(orderBy, renamed);
        WalkResult result = SourcePruningWalker.walk(join, 0, List.of(longLit(7L)), FilterExpressionInverter.production());
        assertThat(result, instanceOf(WalkResult.Unsupported.class));
    }

    public void testShadowedEvalAndPriorAliasInSameEval() {
        FieldAttribute pInner = fieldAttr("p", DataType.LONG);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(pInner), List.of());

        Alias shadowedP = new Alias(SRC, "p", new Add(SRC, pInner, longLit(10L), null));
        Alias qAlias = new Alias(SRC, "q", new Mul(SRC, shadowedP.toAttribute(), longLit(2L)));
        assertNotEquals(pInner.id(), shadowedP.toAttribute().id());
        Eval eval = new Eval(SRC, leaf, List.of(shadowedP, qAlias));
        Alias rAlias = new Alias(SRC, "r", qAlias.toAttribute());
        Eval outerEval = new Eval(SRC, eval, List.of(rAlias));

        SemiJoin join = semiJoin(outerEval, rAlias.toAttribute());
        WalkResult result = SourcePruningWalker.walk(join, 0, List.of(longLit(40L), longLit(60L)), testInverter(false));
        assertThat(result, instanceOf(WalkResult.Sound.class));
        assertThat(((WalkResult.Sound) result).conditions(), contains(new In(SRC, pInner, List.of(longLit(10L), longLit(20L)))));
    }

    public void testHalfwayFailureAndMissingLineageStopCleanly() {
        FieldAttribute col = fieldAttr("col", DataType.LONG);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(col), List.of());

        Alias a = new Alias(SRC, "a", new Add(SRC, col, longLit(1L), null));
        Alias b = new Alias(SRC, "b", new Mul(SRC, a.toAttribute(), longLit(2L)));
        Eval eval = new Eval(SRC, leaf, List.of(a, b));
        FilterExpressionInverter onlyMul = FilterExpressionInverter.of(
            (expr, c) -> expr instanceof Mul mul ? StepResult.step(mul.left(), c) : StepResult.UNSUPPORTED
        );
        assertThat(
            SourcePruningWalker.walk(semiJoin(eval, b.toAttribute()), 0, List.of(longLit(10L)), onlyMul),
            instanceOf(WalkResult.Unsupported.class)
        );

        Attribute orphan = refAttr("orphan", DataType.LONG);
        Project brokenProject = new Project(SRC, leaf, List.of(orphan));
        assertThat(
            SourcePruningWalker.walk(semiJoin(brokenProject, orphan), 0, List.of(longLit(10L)), FilterExpressionInverter.production()),
            instanceOf(WalkResult.Unsupported.class)
        );
    }

    public void testEmptyOutcomePropagatesDistinctFromUnsupported() {
        FieldAttribute col = fieldAttr("col", DataType.LONG);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(col), List.of());
        Alias alias = new Alias(SRC, "c", new Add(SRC, col, longLit(1L), null));
        Filter filter = new Filter(SRC, new Eval(SRC, leaf, List.of(alias)), Literal.TRUE);

        WalkResult result = SourcePruningWalker.walk(
            semiJoin(filter, alias.toAttribute()),
            0,
            List.of(longLit(5L)),
            FilterExpressionInverter.of((expr, c) -> StepResult.EMPTY)
        );
        assertThat(result, instanceOf(WalkResult.Empty.class));
    }

    public void testFailClosedOnDisallowedPlans() {
        FieldAttribute col = fieldAttr("col", DataType.LONG);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(col), List.of());
        List<Literal> vals = List.of(longLit(1L));
        Order order = new Order(SRC, col, OrderDirection.ASC, NullsPosition.LAST);
        Literal one = new Literal(SRC, 1, DataType.INTEGER);
        LocalRelation otherRight = new LocalRelation(SRC, List.of(refAttr("k", DataType.LONG)), EmptyLocalSupplier.EMPTY);

        List<LogicalPlan> blockedRoots = List.of(
            new Limit(SRC, one, leaf),
            new TopN(SRC, leaf, List.of(order), one, false),
            new Sample(SRC, new Literal(SRC, 0.5d, DataType.DOUBLE), leaf),
            new Aggregate(SRC, leaf, List.of(), List.of()),
            new MvExpand(SRC, leaf, col, refAttr("expanded", DataType.LONG)),
            new Fork(SRC, List.of(leaf, new TestPrunableLeaf("idx2", List.of(col), List.of())), List.of(col)),
            new UnionAll(SRC, List.of(leaf, new TestPrunableLeaf("idx2", List.of(col), List.of())), List.of(col)),
            new SemiJoin(SRC, leaf, otherRight, List.of(col), List.of(otherRight.output().get(0))),
            new AntiJoin(SRC, leaf, otherRight, List.of(col), List.of(otherRight.output().get(0))),
            new MarkJoin(SRC, leaf, otherRight, List.of(col), List.of(otherRight.output().get(0)), refAttr("mark", DataType.BOOLEAN)),
            new HashJoin(
                SRC,
                leaf,
                otherRight,
                List.of(col),
                List.of(otherRight.output().get(0)),
                List.of(),
                HashJoin.Kind.ESQL_INNER_JOIN
            ),
            new UnknownUnaryPlan(leaf)
        );
        for (LogicalPlan blocked : blockedRoots) {
            assertThat(
                "Expected walk to stop fail-closed on " + blocked.getClass().getSimpleName(),
                SourcePruningWalker.walk(semiJoin(blocked, col), 0, vals, FilterExpressionInverter.production()),
                instanceOf(WalkResult.Unsupported.class)
            );
        }
    }

    public void testMultiKeySemiJoinAndApiBoundaryRejections() {
        FieldAttribute a = fieldAttr("a", DataType.LONG);
        FieldAttribute b = fieldAttr("b", DataType.LONG);
        FieldAttribute d = fieldAttr("d", DataType.DOUBLE);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(a, b, d), List.of());

        Alias k0Alias = new Alias(SRC, "k0", new Add(SRC, a, longLit(1L), null));
        Eval eval = new Eval(SRC, leaf, List.of(k0Alias));
        Alias k1Alias = new Alias(SRC, "k1", b);
        Project project = new Project(SRC, eval, List.of(k0Alias.toAttribute(), k1Alias, d));
        SemiJoin join = semiJoin(project, k0Alias.toAttribute(), k1Alias.toAttribute());

        List<Literal> vals0 = List.of(longLit(11L), longLit(21L));
        List<Literal> vals1 = List.of(longLit(100L), longLit(200L));
        WalkResult grouped = SourcePruningWalker.walk(join, List.of(vals0, vals1), testInverter(false));
        assertThat(grouped, instanceOf(WalkResult.Sound.class));
        LogicalPlan updated = attach(join.left(), grouped);
        TestPrunableLeaf updatedLeaf = (TestPrunableLeaf) ((Eval) ((Project) updated).child()).child();
        assertThat(updatedLeaf.conditions, contains(new In(SRC, a, List.of(longLit(10L), longLit(20L))), in(b, vals1)));

        // Per-ordinal walk works individually; partial support keeps sound key; Empty key short-circuits join.
        assertThat(SourcePruningWalker.walk(join, 1, vals1, FilterExpressionInverter.production()), instanceOf(WalkResult.Sound.class));
        SemiJoin partialJoin = semiJoin(project, k0Alias.toAttribute(), d);
        WalkResult partial = SourcePruningWalker.walk(
            partialJoin,
            List.of(vals0, List.of(new Literal(SRC, 1.5d, DataType.DOUBLE))),
            testInverter(false)
        );
        assertThat(partial, instanceOf(WalkResult.Sound.class));
        assertThat(((WalkResult.Sound) partial).conditions(), contains(new In(SRC, a, List.of(longLit(10L), longLit(20L)))));
        assertThat(
            SourcePruningWalker.walk(join, List.of(vals0, vals1), FilterExpressionInverter.of((e, c) -> StepResult.EMPTY)),
            instanceOf(WalkResult.Empty.class)
        );

        // API boundary rejections: null join/inverter, out-of-range ordinals, mismatched key counts, and bad literals.
        assertThat(
            SourcePruningWalker.walk(null, 0, vals0, FilterExpressionInverter.production()),
            instanceOf(WalkResult.Unsupported.class)
        );
        assertThat(SourcePruningWalker.walk(join, 0, vals0, null), instanceOf(WalkResult.Unsupported.class));
        assertThat(
            SourcePruningWalker.walk(join, -1, vals0, FilterExpressionInverter.production()),
            instanceOf(WalkResult.Unsupported.class)
        );
        assertThat(
            SourcePruningWalker.walk(join, 2, vals0, FilterExpressionInverter.production()),
            instanceOf(WalkResult.Unsupported.class)
        );
        assertThat(SourcePruningWalker.walk(join, List.of(vals0), testInverter(false)), instanceOf(WalkResult.Unsupported.class));
        assertThat(
            SourcePruningWalker.walk(join, (List<List<Literal>>) null, testInverter(false)),
            instanceOf(WalkResult.Unsupported.class)
        );
        assertThat(
            SourcePruningWalker.walk(
                semiJoin(leaf, d),
                0,
                List.of(new Literal(SRC, Double.NaN, DataType.DOUBLE)),
                FilterExpressionInverter.production()
            ),
            instanceOf(WalkResult.Unsupported.class)
        );
        assertThat(
            SourcePruningWalker.walk(
                semiJoin(leaf, a),
                0,
                List.of(new Literal(SRC, 1.0d, DataType.LONG)),
                FilterExpressionInverter.production()
            ),
            instanceOf(WalkResult.Unsupported.class)
        );
        assertThat(
            SourcePruningWalker.walk(
                semiJoin(leaf, a),
                0,
                List.of(longLit(1L), new Literal(SRC, null, DataType.LONG)),
                FilterExpressionInverter.production()
            ),
            instanceOf(WalkResult.Unsupported.class)
        );
        assertThat(
            SourcePruningWalker.walk(semiJoin(leaf, a), 0, List.of(), FilterExpressionInverter.production()),
            instanceOf(WalkResult.Unsupported.class)
        );
    }

    public void testMismatchedRootAndSharedLeafIsolation() {
        FieldAttribute col = fieldAttr("col", DataType.LONG);
        TestPrunableLeaf sharedLeaf = new TestPrunableLeaf("idx", List.of(col), List.of());

        // Mismatched root: recipe walked on Eval(sharedLeaf) rejects Limit(sharedLeaf) and another Eval(sharedLeaf).
        Eval walkedEval = new Eval(SRC, sharedLeaf, List.of(new Alias(SRC, "k0", col)));
        SemiJoin evalJoin = semiJoin(walkedEval, walkedEval.output().get(1));
        WalkResult.Sound recipe = (WalkResult.Sound) SourcePruningWalker.walk(
            evalJoin,
            0,
            List.of(longLit(11L)),
            FilterExpressionInverter.production()
        );
        Limit forbiddenWrapper = new Limit(SRC, new Literal(SRC, 1, DataType.INTEGER), sharedLeaf);
        expectThrows(IllegalArgumentException.class, () -> attach(forbiddenWrapper, recipe));
        Eval otherEval = new Eval(SRC, sharedLeaf, List.of(new Alias(SRC, "k_other", col)));
        expectThrows(IllegalArgumentException.class, () -> attach(otherEval, recipe));

        // Shared leaf on both sides of one SemiJoin: only the left occurrence changes.
        Filter rightSide = new Filter(SRC, sharedLeaf, Literal.TRUE);
        Attribute rightKey = refAttr("sub_k", DataType.LONG);
        SemiJoin selfSharedJoin = new SemiJoin(SRC, walkedEval, rightSide, List.of(walkedEval.output().get(1)), List.of(rightKey));
        WalkResult leftWalk = SourcePruningWalker.walk(selfSharedJoin, 0, List.of(longLit(11L)), FilterExpressionInverter.production());
        SemiJoin updatedJoin = (SemiJoin) selfSharedJoin.replaceChildren(attach(selfSharedJoin.left(), leftWalk), selfSharedJoin.right());
        assertThat(((TestPrunableLeaf) ((Eval) updatedJoin.left()).child()).conditions, contains(new In(SRC, col, List.of(longLit(11L)))));
        assertThat(((TestPrunableLeaf) ((Filter) updatedJoin.right()).child()).conditions, empty());

        // Fork sibling isolation: shared leaf in sibling branch remains untouched.
        Eval branch1Eval = new Eval(SRC, sharedLeaf, List.of(new Alias(SRC, "k1", col)));
        Fork fork = new Fork(SRC, List.of(evalJoin, branch1Eval), List.of(col));
        Fork updatedFork = fork.replaceSubPlans(
            List.of(evalJoin.replaceChildren(attach(evalJoin.left(), recipe), evalJoin.right()), branch1Eval)
        );
        assertThat(
            ((TestPrunableLeaf) ((Eval) ((SemiJoin) updatedFork.children().get(0)).left()).child()).conditions,
            contains(new In(SRC, col, List.of(longLit(11L))))
        );
        assertThat(((TestPrunableLeaf) ((Eval) updatedFork.children().get(1)).child()).conditions, empty());
    }

    public void testTwoInSubqueriesAppendOnSameRelation() {
        FieldAttribute colA = fieldAttr("a", DataType.LONG);
        FieldAttribute colB = fieldAttr("b", DataType.LONG);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(colA, colB), List.of());

        SemiJoin join1 = semiJoin(new Filter(SRC, leaf, Literal.TRUE), colA);
        List<Literal> vals1 = List.of(longLit(1L), longLit(2L));
        LogicalPlan afterFirst = attach(join1.left(), SourcePruningWalker.walk(join1, 0, vals1, FilterExpressionInverter.production()));

        Alias scaledB = new Alias(SRC, "scaled_b", new Mul(SRC, colB, longLit(10L)));
        SemiJoin join2 = semiJoin(new Eval(SRC, afterFirst, List.of(scaledB)), scaledB.toAttribute());
        LogicalPlan afterSecond = attach(
            join2.left(),
            SourcePruningWalker.walk(join2, 0, List.of(longLit(20L), longLit(50L)), testInverter(true))
        );

        TestPrunableLeaf finalLeaf = (TestPrunableLeaf) ((Filter) ((Eval) afterSecond).child()).child();
        assertThat(
            finalLeaf.conditions,
            contains(
                in(colA, vals1),
                new And(SRC, new GreaterThanOrEqual(SRC, colB, longLit(2L)), new LessThanOrEqual(SRC, colB, longLit(5L)))
            )
        );
    }

    public void testCastInverterThroughWalker() {
        FieldAttribute protocol = fieldAttr("protocol", DataType.INTEGER);
        FieldAttribute rawTs = fieldAttr("raw_ts", DataType.LONG);
        FieldAttribute kw = fieldAttr("kw", DataType.KEYWORD);
        TestPrunableLeaf leaf = new TestPrunableLeaf("idx", List.of(protocol, rawTs, kw), List.of());

        Alias shadowedProtocol = new Alias(SRC, "protocol", new ToString(SRC, protocol, null));
        Eval shadowedEval = new Eval(SRC, leaf, List.of(shadowedProtocol));
        SemiJoin protocolJoin = semiJoin(shadowedEval, shadowedProtocol.toAttribute());
        Literal lit06 = new Literal(SRC, new BytesRef("06"), DataType.KEYWORD);
        Literal lit17 = new Literal(SRC, new BytesRef("17"), DataType.KEYWORD);
        LogicalPlan prunedProtocol = attach(
            protocolJoin.left(),
            SourcePruningWalker.walk(protocolJoin, 0, List.of(lit06, lit17), FilterExpressionInverter.production())
        );
        assertThat(
            ((TestPrunableLeaf) ((Eval) prunedProtocol).child()).conditions,
            contains(new In(SRC, protocol, List.of(new Literal(SRC, 17, DataType.INTEGER))))
        );
        assertThat(SourcePruningWalker.walk(protocolJoin, 0, List.of(lit06), FilterExpressionInverter.production()), is(WalkResult.EMPTY));

        Alias dtAlias = new Alias(SRC, "dt", new ToDatetime(SRC, new ToLong(SRC, protocol), null));
        Eval computedEval = new Eval(SRC, leaf, List.of(dtAlias));
        SemiJoin dtJoin = semiJoin(computedEval, dtAlias.toAttribute());
        LogicalPlan prunedDt = attach(
            dtJoin.left(),
            SourcePruningWalker.walk(
                dtJoin,
                0,
                List.of(new Literal(SRC, (long) Integer.MAX_VALUE + 1L, DataType.DATETIME), new Literal(SRC, 1_000L, DataType.DATETIME)),
                FilterExpressionInverter.production()
            )
        );
        assertThat(
            ((TestPrunableLeaf) ((Eval) prunedDt).child()).conditions,
            contains(new In(SRC, protocol, List.of(new Literal(SRC, 1_000, DataType.INTEGER))))
        );

        Alias badToInt = new Alias(SRC, "bad_i", new ToInteger(SRC, rawTs));
        Alias badParse = new Alias(SRC, "bad_l", new ToLong(SRC, kw));
        Eval declinedEval = new Eval(SRC, leaf, List.of(badToInt, badParse));
        assertThat(
            SourcePruningWalker.walk(
                semiJoin(declinedEval, badToInt.toAttribute()),
                0,
                List.of(new Literal(SRC, 1, DataType.INTEGER)),
                FilterExpressionInverter.production()
            ),
            instanceOf(WalkResult.Unsupported.class)
        );
        assertThat(
            SourcePruningWalker.walk(
                semiJoin(declinedEval, badParse.toAttribute()),
                0,
                List.of(longLit(1L)),
                FilterExpressionInverter.production()
            ),
            instanceOf(WalkResult.Unsupported.class)
        );
    }
}
