/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.datasources.FileSplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.SplitStats;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCompare;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.SplitMatch;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Classifies a filter that mentions a partition column against one split.
 * <p>
 * A subtree that only references partition columns is decided from {@code partitionValues}
 * ({@link FileSplitProvider#evaluateFilter}). A null partition value makes a bare comparison
 * UNKNOWN, and WHERE drops UNKNOWN, so that subtree is a MISS — including under {@code NOT}.
 * The serialized map omits explicit nulls, so a missing key on a file split is the same null.
 * {@code mv_in_range} and {@code mv_compare} read a null field as the empty set, so they are false.
 * {@code mv_contains} is not: the empty set contains the empty set, so a null subset is true, and a
 * subset that is not a literal stays undecided. {@code mv_intersects(p, p)} is true for the same
 * block before the null check, so a non-literal right side stays undecided too. A shape the matcher
 * does not decide (a function of the column, a kind mismatch) is AMBIGUOUS and the split is
 * scanned. Data-column subtrees use {@link SplitFilterClassifier}. A split whose data side needs
 * stats it does not have is scanned on its own; sibling folds stand.
 */
final class PartitionFilterClassification {

    private enum Tri {
        TRUE,
        FALSE,
        /** SQL UNKNOWN. WHERE keeps neither this nor FALSE. */
        UNKNOWN,
        /** Not decidable from the path. */
        UNDECIDED
    }

    private enum Outcome {
        MATCH,
        MISS,
        AMBIGUOUS,
        /** Data side needs stats that are absent. */
        ABORT
    }

    private PartitionFilterClassification() {}

    static boolean applies(Expression filter, Set<String> partitionColumns) {
        if (partitionColumns.isEmpty()) {
            return false;
        }
        for (Attribute attribute : filter.references()) {
            if (partitionColumns.contains(attribute.name())) {
                return true;
            }
        }
        return false;
    }

    /**
     * @return {@code null} when the fold must abort (the data side was consulted and {@code stats} is missing).
     *         A partition MATCH that has no stats is AMBIGUOUS: that split is scanned, and its siblings still fold.
     */
    @Nullable
    static SplitMatch classify(
        Expression filter,
        @Nullable SplitStats stats,
        Map<String, Object> partitionValues,
        Set<String> partitionColumns,
        boolean implicitNullsForAbsentColumn,
        @Nullable IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata
    ) {
        Outcome outcome = walk(filter, stats, partitionValues, partitionColumns, implicitNullsForAbsentColumn, regexAutomata);
        // No row count to fold: the data side was consulted and this split has no stats, or the
        // partition side matched but the footer is missing. Scan this split; sibling folds stand.
        if (outcome == Outcome.ABORT || (outcome == Outcome.MATCH && stats == null)) {
            return SplitMatch.AMBIGUOUS;
        }
        return switch (outcome) {
            case MATCH -> SplitMatch.MATCH;
            case MISS -> SplitMatch.MISS;
            case AMBIGUOUS -> SplitMatch.AMBIGUOUS;
            case ABORT -> null;
        };
    }

    private static Outcome walk(
        Expression expr,
        @Nullable SplitStats stats,
        Map<String, Object> partitionValues,
        Set<String> partitionColumns,
        boolean implicitNullsForAbsentColumn,
        @Nullable IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata
    ) {
        if (partitionOnly(expr, partitionColumns)) {
            return switch (eval(expr, partitionValues, regexAutomata)) {
                case TRUE -> Outcome.MATCH;
                case FALSE, UNKNOWN -> Outcome.MISS;
                case UNDECIDED -> Outcome.AMBIGUOUS;
            };
        }
        if (referencesPartition(expr, partitionColumns) == false) {
            if (stats == null) {
                return Outcome.ABORT;
            }
            // Rewrite this data subtree only. The partition side stays on the original expression, and a
            // mixed numeric/date literal (ts > 50) is AMBIGUOUS until it is in the column's domain.
            return switch (SplitFilterClassifier.classifyExpression(expr, stats, implicitNullsForAbsentColumn)) {
                case MATCH -> Outcome.MATCH;
                case MISS -> Outcome.MISS;
                case AMBIGUOUS -> Outcome.AMBIGUOUS;
            };
        }
        if (expr instanceof And and) {
            // FALSE wins even when the other side has no stats, whichever conjunct is written first.
            Outcome left = walk(and.left(), stats, partitionValues, partitionColumns, implicitNullsForAbsentColumn, regexAutomata);
            Outcome right = walk(and.right(), stats, partitionValues, partitionColumns, implicitNullsForAbsentColumn, regexAutomata);
            if (left == Outcome.MISS || right == Outcome.MISS) {
                return Outcome.MISS;
            }
            if (left == Outcome.ABORT || right == Outcome.ABORT) {
                return Outcome.ABORT;
            }
            if (left == Outcome.MATCH && right == Outcome.MATCH) {
                return Outcome.MATCH;
            }
            return Outcome.AMBIGUOUS;
        }
        if (expr instanceof Or or) {
            Outcome left = walk(or.left(), stats, partitionValues, partitionColumns, implicitNullsForAbsentColumn, regexAutomata);
            Outcome right = walk(or.right(), stats, partitionValues, partitionColumns, implicitNullsForAbsentColumn, regexAutomata);
            if (left == Outcome.MATCH || right == Outcome.MATCH) {
                return Outcome.MATCH;
            }
            if (left == Outcome.ABORT || right == Outcome.ABORT) {
                return Outcome.ABORT;
            }
            if (left == Outcome.MISS && right == Outcome.MISS) {
                return Outcome.MISS;
            }
            return Outcome.AMBIGUOUS;
        }
        if (expr instanceof Not not) {
            Outcome child = walk(not.field(), stats, partitionValues, partitionColumns, implicitNullsForAbsentColumn, regexAutomata);
            if (child == Outcome.ABORT) {
                return Outcome.ABORT;
            }
            return switch (child) {
                case MATCH -> Outcome.MISS;
                case MISS, AMBIGUOUS -> Outcome.AMBIGUOUS;
                case ABORT -> Outcome.ABORT;
            };
        }
        // Mixed leaf (date == ts, STARTS_WITH(message, date)): scan the split.
        return Outcome.AMBIGUOUS;
    }

    private static Tri eval(
        Expression expr,
        Map<String, Object> partitionValues,
        @Nullable IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata
    ) {
        IdentityHashMap<Expression, ByteRunAutomaton> automata = regexAutomata == null ? new IdentityHashMap<>() : regexAutomata;
        if (expr instanceof And and) {
            Tri left = eval(and.left(), partitionValues, automata);
            if (left == Tri.FALSE) {
                return Tri.FALSE;
            }
            Tri right = eval(and.right(), partitionValues, automata);
            if (right == Tri.FALSE) {
                return Tri.FALSE;
            }
            if (left == Tri.UNDECIDED || right == Tri.UNDECIDED) {
                return Tri.UNDECIDED;
            }
            if (left == Tri.UNKNOWN || right == Tri.UNKNOWN) {
                return Tri.UNKNOWN;
            }
            return Tri.TRUE;
        }
        if (expr instanceof Or or) {
            Tri left = eval(or.left(), partitionValues, automata);
            if (left == Tri.TRUE) {
                return Tri.TRUE;
            }
            Tri right = eval(or.right(), partitionValues, automata);
            if (right == Tri.TRUE) {
                return Tri.TRUE;
            }
            if (left == Tri.UNDECIDED || right == Tri.UNDECIDED) {
                return Tri.UNDECIDED;
            }
            if (left == Tri.UNKNOWN || right == Tri.UNKNOWN) {
                return Tri.UNKNOWN;
            }
            return Tri.FALSE;
        }
        if (expr instanceof Not not) {
            return switch (eval(not.field(), partitionValues, automata)) {
                case TRUE -> Tri.FALSE;
                case FALSE -> Tri.TRUE;
                case UNKNOWN -> Tri.UNKNOWN;
                case UNDECIDED -> Tri.UNDECIDED;
            };
        }
        Map<String, Object> values = partitionValues == null ? Map.of() : partitionValues;
        Boolean decided = FileSplitProvider.evaluateFilter(expr, values, automata);
        if (Boolean.TRUE.equals(decided)) {
            return Tri.TRUE;
        }
        if (Boolean.FALSE.equals(decided)) {
            return Tri.FALSE;
        }
        Attribute only = soleReference(expr);
        // A retained partition layout drops explicit nulls, so a missing key on a FileSplit is null.
        // A null map is not a file (no values to read); that stays undecided.
        boolean knownNull = partitionValues != null
            && only != null
            && (partitionValues.containsKey(only.name()) == false || partitionValues.get(only.name()) == null);
        if (knownNull == false) {
            return Tri.UNDECIDED;
        }
        // evaluateFilter refuses IS NULL when the key is absent. The value is null, so decide it here.
        if (expr instanceof IsNull isNull && isNull.field() instanceof Attribute) {
            return Tri.TRUE;
        }
        if (expr instanceof IsNotNull isNotNull && isNotNull.field() instanceof Attribute) {
            return Tri.FALSE;
        }
        // mv_contains(null, null) is true (empty contains empty). A non-literal subset can itself
        // be null, which is also true, so only a non-null literal is false.
        if (expr instanceof MvContains mvContains && mvContains.left() instanceof Attribute) {
            if (mvContains.right() instanceof Literal literal) {
                return literal.value() == null ? Tri.TRUE : Tri.FALSE;
            }
            return Tri.UNDECIDED;
        }
        // mv_intersects(p, p) is true (identical blocks) before the null check. A non-null literal
        // does not intersect the empty set; any other right side is scanned.
        if (expr instanceof MvIntersects mvIntersects && mvIntersects.left() instanceof Attribute) {
            if (mvIntersects.right() instanceof Literal literal && literal.value() != null && literal.value() instanceof List == false) {
                return Tri.FALSE;
            }
            return Tri.UNDECIDED;
        }
        if (mvOnAttribute(expr)) {
            return Tri.FALSE;
        }
        if (nullPropagates(expr)) {
            return Tri.UNKNOWN;
        }
        return Tri.UNDECIDED;
    }

    private static boolean partitionOnly(Expression expr, Set<String> partitionColumns) {
        boolean any = false;
        for (Attribute attribute : expr.references()) {
            any = true;
            if (partitionColumns.contains(attribute.name()) == false) {
                return false;
            }
        }
        return any;
    }

    private static boolean referencesPartition(Expression expr, Set<String> partitionColumns) {
        for (Attribute attribute : expr.references()) {
            if (partitionColumns.contains(attribute.name())) {
                return true;
            }
        }
        return false;
    }

    /** One referenced attribute, or {@code null} when there are none or several. */
    @Nullable
    private static Attribute soleReference(Expression expr) {
        Attribute only = null;
        for (Attribute attribute : expr.references()) {
            if (only != null) {
                return null;
            }
            only = attribute;
        }
        return only;
    }

    /** A comparison / IN / LIKE whose field is the partition attribute itself, not a function of it. */
    private static boolean nullPropagates(Expression expr) {
        if (expr instanceof EsqlBinaryComparison bc) {
            return bc.left() instanceof Attribute || bc.right() instanceof Attribute;
        }
        if (expr instanceof In in) {
            return in.value() instanceof Attribute;
        }
        if (expr instanceof StartsWith startsWith) {
            return startsWith.str() instanceof Attribute;
        }
        if (expr instanceof WildcardLike like) {
            return like.field() instanceof Attribute;
        }
        if (expr instanceof RLike rlike) {
            return rlike.field() instanceof Attribute;
        }
        return false;
    }

    /** {@code mv_in_range} / {@code mv_compare} are false on an empty field. */
    private static boolean mvOnAttribute(Expression expr) {
        if (expr instanceof MvInRange mvInRange) {
            return mvInRange.field() instanceof Attribute;
        }
        if (expr instanceof MvCompare mvCompare) {
            return mvCompare.field() instanceof Attribute;
        }
        return false;
    }
}
