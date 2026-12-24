/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.pushdown.StringPrefixUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.BooleanSimplification;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.CombineDisjunctions;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Walks filter predicates into {@link PartitionFilterHint}s for partition pruning during glob
 * expansion and split discovery.
 *
 * <p>{@link #extract} is the pre-analysis path: {@link UnresolvedAttribute} versus {@link Literal}
 * on {@code =}, {@code !=}, {@code >}, {@code >=}, {@code <}, {@code <=}, {@code IN}, plus
 * case-sensitive {@code LIKE} on a requested {@code _file.*} column, intersected across every
 * occurrence of a path. Both paths read an {@code OR} through {@link #extractFromDisjunction}.
 *
 * <p>{@link #fromConjuncts} is the resolved scan-relist path. See that method for operators,
 * column gating, and {@link LiteralNormalizer}.
 */
public final class PartitionFilterHintExtractor {

    private PartitionFilterHintExtractor() {}

    public enum Operator {
        EQUALS,
        NOT_EQUALS,
        GREATER_THAN,
        GREATER_THAN_OR_EQUAL,
        LESS_THAN,
        LESS_THAN_OR_EQUAL,
        IN,
        /**
         * Case-sensitive {@code LIKE} on a listing value. The hint's single value is the
         * wildcard pattern string; matching uses {@link WildcardPattern} so listing agrees
         * with the row filter. Not a glob rewrite: a pattern is not a folder spelling.
         */
        LIKE,
        /**
         * Union of per-branch ranges from an {@code OR}. Each value is a {@link BoundRange}.
         * Glob rewrite ignores this; {@link PartitionSpec#folderRangePredicate} tests a folder
         * against each range so two timestamp windows do not list the gap between them.
         */
        RANGE;

        public boolean canRewriteGlob() {
            return this == EQUALS || this == IN;
        }
    }

    /**
     * One interval in an {@link Operator#RANGE} hint. A null bound is open on that side.
     * Points from {@code ==}/{@code IN} inside an {@code OR} that also has a range become
     * a closed interval on a single value.
     */
    public record BoundRange(Object lower, boolean includeLower, Object upper, boolean includeUpper) {
        public BoundRange {
            if (lower == null) {
                includeLower = true;
            }
            if (upper == null) {
                includeUpper = true;
            }
        }

        static BoundRange point(Object value) {
            return new BoundRange(value, true, value, true);
        }

        boolean isBounded() {
            return lower != null && upper != null;
        }
    }

    public record PartitionFilterHint(
        String columnName,
        Operator operator,
        List<Object> values,
        boolean identityBind,
        boolean specProjected
    ) {
        /** A filter written on the named column. {@code identityBind} and {@code specProjected} are false. */
        public PartitionFilterHint(String columnName, Operator operator, List<Object> values) {
            this(columnName, operator, values, false, false);
        }

        public PartitionFilterHint(String columnName, Operator operator, List<Object> values, boolean identityBind) {
            this(columnName, operator, values, identityBind, false);
        }

        public PartitionFilterHint {
            if (columnName == null) {
                throw new IllegalArgumentException("columnName cannot be null");
            }
            if (operator == null) {
                throw new IllegalArgumentException("operator cannot be null");
            }
            values = values != null ? List.copyOf(values) : List.of();
        }

        /**
         * An identity projection of a filter on the physical file column. The hint is stored under the path key, but
         * a declared partition type that cannot hold the folder text must not decide it: that rounding is the virtual
         * column's value, not the file column's.
         */
        public static PartitionFilterHint identityBind(String columnName, Operator operator, List<Object> values) {
            return new PartitionFilterHint(columnName, operator, values, true, true);
        }

        /**
         * A hint projected from a physical file column via {@code partition_spec} (e.g. a temporal grain {@code IN}).
         * Unlike a direct filter on the partition column, it does not prove the partition column itself is non-null.
         */
        public static PartitionFilterHint specProjected(String columnName, Operator operator, List<Object> values) {
            return new PartitionFilterHint(columnName, operator, values, false, true);
        }

        public boolean isSingleValue() {
            return values.size() == 1;
        }
    }

    /**
     * Turns a bound {@link Literal} into the object stored on a hint.
     */
    @FunctionalInterface
    public interface LiteralNormalizer {
        Object apply(Literal literal);
    }

    /** BytesRef → String. DATETIME stays a Long of millis. */
    public static final LiteralNormalizer LISTING = PartitionFilterHintExtractor::listingValue;

    /**
     * DATETIME {@link Number} → {@link Instant} of millis; DATE_NANOS {@link Number} →
     * {@link Instant} of epoch-second plus nano-of-second. Other types match {@link #LISTING}.
     */
    public static final LiteralNormalizer TEMPORAL = PartitionFilterHintExtractor::temporalValue;

    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    public static Map<String, List<PartitionFilterHint>> extract(LogicalPlan unresolvedPlan) {
        Map<String, List<List<PartitionFilterHint>>> perOccurrence = new LinkedHashMap<>();
        collectHints(unresolvedPlan, perOccurrence);

        // Hints are keyed by path while resolution is keyed by a spec, so one path's hints must hold for every
        // spec over it: a folder may be skipped only if EVERY occurrence excludes
        // it. `FROM ds | FORK (WHERE year == 2025) (WHERE ...)` reaches the same relation twice; letting one branch's
        // hint narrow the shared listing would starve the other. An unguarded occurrence contributes no hints and so
        // vetoes the rewrite outright.
        //
        // The intersection is by exact hint equality (column, operator, values), so it keeps only hints two branches
        // spell identically. It does not reason about subsumption: `year == 2025` in one branch and `year >= 2020` in
        // another share no common hint even though the first implies the second, so the rewrite is skipped and the full
        // set is listed. That is conservative — correct, only wider — and semantic subsumption is left as a follow-up.
        Map<String, List<PartitionFilterHint>> result = new LinkedHashMap<>();
        perOccurrence.forEach((path, occurrences) -> {
            List<PartitionFilterHint> common = new ArrayList<>(occurrences.get(0));
            for (int i = 1; i < occurrences.size(); i++) {
                common.retainAll(occurrences.get(i));
            }
            if (common.isEmpty() == false) {
                result.put(path, common);
            }
        });
        return result;
    }

    /**
     * The hints in a set of conjuncts already bound to one relation occurrence, for a caller that holds the
     * filters rather than the plan they came from.
     * <p>
     * {@link #extract} exists for the phase before analysis, where one listing serves every occurrence of a path
     * and hints must therefore be intersected across them. A caller discovering files for a single occurrence has
     * no such constraint: the filters it holds are that occurrence's, and narrowing to them starves nobody.
     * <p>
     * This overload reads <em>resolved</em> columns ({@link FieldAttribute}, {@link ReferenceAttribute},
     * {@link ExternalMetadataAttribute}) against literals. Unresolved names are ignored — {@link #extract} is the
     * pre-analysis path. Comparison, {@code IN}, prefix predicates ({@code STARTS_WITH}, case-sensitive
     * {@code LIKE 'lit*'} on a partition key), case-sensitive {@code LIKE} of any shape on a requested
     * {@code _file.*} column, {@code MV_IN_RANGE}, {@code MV_GREATER}, {@code MV_LESS}, and {@code Range} emit hints
     * only for requested {@code _file.*} columns or names in {@code partitionKeys}; a data column is not a listing
     * key and must not join the listing cache identity. Prefix predicates on partition keys become a GTE/LT range.
     * {@code _file.*} {@code LIKE} becomes {@link Operator#LIKE} and is applied during listing, before
     * {@code max_discovered_files}. {@code MV_IN_RANGE} is always a closed GTE+LTE (inclusivity is not read).
     * {@code MV_GREATER}/{@code MV_LESS} are GTE/LTE ({@code include_bound} is not read). {@code Range} keeps
     * {@code includeLower}/{@code includeUpper} as written. Case-insensitive {@code LIKE}, {@code RLIKE}, and
     * {@code NOT} emit nothing. An {@code OR} emits only what {@link #extractFromDisjunction} can prove for every
     * branch. After {@code ReplaceRegexMatch}, prefix/suffix/contains
     * {@code LIKE} arrives as {@code STARTS_WITH}/{@code ENDS_WITH}/{@code CONTAINS}; those reconstruct
     * the equivalent {@link Operator#LIKE} pattern on requested {@code _file.*}. Bounds use {@link #LISTING},
     * which keeps no units, so a conjunct with a {@code date_nanos} constant emits nothing either.
     */
    public static List<PartitionFilterHint> fromConjuncts(
        List<Expression> conjuncts,
        Set<String> requestedMetadata,
        Set<String> partitionKeys
    ) {
        List<Expression> listable = new ArrayList<>(conjuncts.size());
        for (Expression conjunct : conjuncts) {
            if (conjunct.anyMatch(e -> e instanceof Literal literal && hasListingUnits(literal) == false) == false) {
                listable.add(conjunct);
            }
        }
        return fromConjuncts(listable, requestedMetadata, partitionKeys, LISTING);
    }

    /**
     * {@link #fromConjuncts(List, Set, Set)} with a bound {@link LiteralNormalizer}.
     * {@link #LISTING} is listing-cache identity (DATETIME stays a Long).
     * {@link #TEMPORAL} maps date Numbers to {@link Instant} so a spec cannot treat datetime millis as unix-seconds.
     */
    public static List<PartitionFilterHint> fromConjuncts(
        List<Expression> conjuncts,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        LiteralNormalizer normalizer
    ) {
        List<PartitionFilterHint> hints = new ArrayList<>();
        for (Expression conjunct : conjuncts) {
            extractResolvedFromExpression(conjunct, hints, requestedMetadata, partitionKeys, normalizer);
        }
        dropSubsumedPrefixFileLikes(hints);
        return hints;
    }

    /** Delegates to {@link #fromConjuncts(List, Set, Set)} with no partition keys. */
    public static List<PartitionFilterHint> fromConjuncts(List<Expression> conjuncts, Set<String> requestedMetadata) {
        return fromConjuncts(conjuncts, requestedMetadata, Set.of());
    }

    /**
     * Walks top-down (pipeline-last node first), carrying the conjuncts that guard the relations below.
     *
     * <p>Two things can disqualify a conjunct on the way down, and both are decided by {@link PartitionPruningRule}:
     *
     * <ul>
     *   <li>A node that changes the row count — a {@code LIMIT}, {@code STATS}, {@code SAMPLE}, a join. A {@code WHERE}
     *       above one of those does not commute with it, so nothing collected above may be used to narrow the listing
     *       below it. The accumulator resets.</li>
     *   <li>A node that redefines a name a conjunct depends on — {@code EVAL year = ...} or {@code RENAME x AS year}.
     *       That {@code year} is a row value, not the {@code year=2024/} folder the row came from, so a hint on it must
     *       be dropped before it can rewrite the glob.</li>
     * </ul>
     *
     * <p>Shadowing is judged at the moment the walk passes the redefining node, not accumulated and applied at the
     * relation. The direction matters and is easy to get backwards: a conjunct is only endangered by a node
     * <em>between</em> it and the relation, which — walking top-down — is a node visited <em>after</em> the conjunct was
     * collected. A generating node above the filter is irrelevant. Dropping at the pass-through moment gets both right,
     * and in particular keeps the hint in {@code WHERE year == 2025 | EVAL year = 9}, where the filter reads the
     * partition column and the {@code EVAL} only affects what comes after it.
     */
    private static void collectHints(LogicalPlan plan, Map<String, List<List<PartitionFilterHint>>> result) {
        forEachGuardedRelation(plan, node -> node instanceof UnresolvedExternalRelation, (node, guardingConjuncts) -> {
            UnresolvedExternalRelation rel = (UnresolvedExternalRelation) node;
            String path = extractPath(rel);
            if (path != null) {
                Set<String> requestedMetadata = requestedMetadataNames(rel);
                List<PartitionFilterHint> hints = new ArrayList<>();
                for (Expression conjunct : guardingConjuncts) {
                    extractFromExpression(conjunct, hints, requestedMetadata);
                }
                // Registered even when empty: an occurrence with no usable hint must veto the rewrite, not be ignored.
                result.computeIfAbsent(path, k -> new ArrayList<>()).add(hints);
            }
        });
    }

    /** Receives a relation of the plan together with the conjuncts that guard its rows. */
    @FunctionalInterface
    public interface GuardedRelationConsumer {
        void accept(LogicalPlan relation, List<Expression> guardingConjuncts);
    }

    /**
     * The walk of {@link #collectHints}, for any kind of relation: hands each node that {@code isRelation} accepts to
     * {@code consumer} with the conjuncts that guard it, and does not look below it.
     */
    public static void forEachGuardedRelation(LogicalPlan plan, Predicate<LogicalPlan> isRelation, GuardedRelationConsumer consumer) {
        walk(plan, List.of(), isRelation, consumer);
    }

    private static void walk(
        LogicalPlan node,
        List<Expression> guardingConjuncts,
        Predicate<LogicalPlan> isRelation,
        GuardedRelationConsumer consumer
    ) {
        if (isRelation.test(node)) {
            consumer.accept(node, guardingConjuncts);
            return;
        }

        List<Expression> conjuncts = PartitionPruningRule.hintTransparent(node) ? guardingConjuncts : List.of();

        Set<String> shadowed = PartitionPruningRule.shadowedNames(node);
        if (shadowed.isEmpty() == false && conjuncts.isEmpty() == false) {
            conjuncts = conjuncts.stream().filter(c -> referencesAny(c, shadowed) == false).toList();
        }

        if (node instanceof Filter filter) {
            List<Expression> extended = new ArrayList<>(conjuncts);
            extended.addAll(Predicates.splitAnd(filter.condition()));
            conjuncts = List.copyOf(extended);
        }

        for (LogicalPlan child : node.children()) {
            walk(child, conjuncts, isRelation, consumer);
        }
    }

    /** Whether {@code expression} reads any of {@code names} — matched on the attribute name, all a hint has pre-resolution. */
    private static boolean referencesAny(Expression expression, Set<String> names) {
        return expression.anyMatch(e -> e instanceof Attribute attr && names.contains(attr.name()));
    }

    /**
     * Names from the relation's {@code METADATA} clause that listing may treat as engine values.
     */
    private static Set<String> requestedMetadataNames(UnresolvedExternalRelation rel) {
        Set<String> names = new LinkedHashSet<>();
        for (NamedExpression field : rel.metadataFields()) {
            names.add(MetadataAttribute.metadataName(field));
        }
        return names;
    }

    private static void extractFromExpression(Expression expr, List<PartitionFilterHint> hints, Set<String> requestedMetadata) {
        for (Expression conjunct : Predicates.splitAnd(expr)) {
            if (conjunct instanceof EsqlBinaryComparison comparison) {
                extractFromComparison(comparison, hints, requestedMetadata);
            } else if (conjunct instanceof In in) {
                extractFromIn(in, hints, requestedMetadata);
            } else if (conjunct instanceof WildcardLike like && like.caseInsensitive() == false) {
                extractFromFileLike(like, hints, requestedMetadata);
            } else if (conjunct instanceof Or or) {
                extractFromDisjunction(or, hints, branch -> {
                    List<PartitionFilterHint> branchHints = new ArrayList<>();
                    extractFromExpression(branch, branchHints, requestedMetadata);
                    return branchHints;
                });
            }
        }
    }

    /**
     * Reads an {@code OR} as the one thing every branch agrees on: a column that every branch pins to a finite set of
     * values, with {@code ==} or {@code IN}, becomes {@code column IN (the union of those sets)}, or {@code ==} when the
     * union holds one value. A column that every branch bounds with a range (or a mix of ranges and points) becomes
     * {@link Operator#RANGE}. A column that some branch leaves open gets nothing. Each branch is read by
     * {@code branchHints}, the caller's own extraction, so an {@code AND} or a nested {@code OR} inside a branch counts.
     * <p>
     * The hint is a superset of the disjunction, never the disjunction itself: {@code (day == 17 AND hour == 23) OR
     * (day == 18 AND hour == 0)} becomes {@code day IN (17, 18) AND hour IN (23, 0)}, which lists four hours for the two
     * the query reads. That is safe because every file is still filtered by the full predicate after listing. Adding
     * each branch's hints as they are would instead AND them, and keep only files that satisfy every branch at once.
     * <p>
     * This is not {@link CombineDisjunctions} or the common-factor rewrite in {@link BooleanSimplification}, for two
     * reasons. Both rewrite a predicate into an equivalent one, and the
     * {@code OR} above has no equivalent made of per-column filters: no simplification reaches it, only a superset
     * does. And {@link #extract} runs before analysis, where {@code CombineDisjunctions} cannot run, because it reads
     * {@code dataType()} from the field and an {@link UnresolvedAttribute} throws there. Where those rules do apply,
     * this method gives the same hints: {@code hour == 5 OR hour == 7} becomes {@code hour IN (5, 7)}, and
     * {@code (day == 18 AND hour == 5) OR (day == 18 AND hour == 7)} becomes {@code day == 18} and
     * {@code hour IN (5, 7)}. On the resolved path the optimizer has usually folded a same-column {@code OR} into an
     * {@code IN} already, and this method handles whatever {@code OR} is left.
     * <p>
     * Values keep their first-seen order, so the same {@code OR} always yields the same hint: hints join the listing
     * cache key and are intersected across {@code FORK} branches by equality. Per-branch ranges are stored as one
     * {@link Operator#RANGE} hint whose {@link BoundRange}s are sorted and deduplicated for the same reason. A
     * bounded hull ({@code >=} min and {@code <=} max) is emitted next to that when every branch is closed, for
     * plain partition columns that still use the AND-of-hints model. A wraparound such as {@code hour >= 22 OR
     * hour <= 1} has no hull. A branch that leaves a column open still emits nothing for it.
     */
    private static void extractFromDisjunction(
        Or or,
        List<PartitionFilterHint> hints,
        Function<Expression, List<PartitionFilterHint>> branchHints
    ) {
        List<List<PartitionFilterHint>> branches = new ArrayList<>();
        for (Expression branch : Predicates.splitOr(or)) {
            branches.add(branchHints.apply(branch));
        }
        Map<String, Set<Object>> union = null;
        for (List<PartitionFilterHint> branch : branches) {
            Map<String, Set<Object>> pinned = pinnedValues(branch);
            if (union == null) {
                union = pinned;
            } else {
                union.keySet().retainAll(pinned.keySet());
                for (Map.Entry<String, Set<Object>> column : union.entrySet()) {
                    column.getValue().addAll(pinned.get(column.getKey()));
                }
            }
        }
        Set<String> pinnedColumns = union == null ? Set.of() : union.keySet();
        if (union != null) {
            for (Map.Entry<String, Set<Object>> column : union.entrySet()) {
                List<Object> values = List.copyOf(column.getValue());
                hints.add(new PartitionFilterHint(column.getKey(), values.size() == 1 ? Operator.EQUALS : Operator.IN, values));
            }
        }
        Map<String, List<BoundRange>> rangeUnion = null;
        for (List<PartitionFilterHint> branch : branches) {
            Map<String, List<BoundRange>> branchRanges = boundRanges(branch);
            branchRanges.keySet().removeAll(pinnedColumns);
            if (rangeUnion == null) {
                rangeUnion = branchRanges;
            } else {
                rangeUnion.keySet().retainAll(branchRanges.keySet());
                for (Map.Entry<String, List<BoundRange>> column : rangeUnion.entrySet()) {
                    column.getValue().addAll(branchRanges.get(column.getKey()));
                }
            }
        }
        if (rangeUnion == null) {
            return;
        }
        for (Map.Entry<String, List<BoundRange>> column : rangeUnion.entrySet()) {
            List<BoundRange> ranges = sortAndDedup(column.getValue());
            hints.add(new PartitionFilterHint(column.getKey(), Operator.RANGE, List.<Object>copyOf(ranges)));
            emitHull(hints, column.getKey(), ranges);
        }
    }

    /**
     * The values one {@code OR} branch allows for each column it pins with {@code ==} or {@code IN}. When the branch pins
     * a column more than once, the smallest set wins: each one already covers every value the branch can match. The sets
     * are not intersected, because {@code equals} is not the listing's equality. {@link PartitionValueMatcher} matches
     * {@code 2025} and {@code 2025.0} to the same folder, so {@code year == 2025 AND year == 2025.0} has an empty
     * intersection yet matches rows.
     * <p>
     * A column the branch restricts only by a range, {@code !=}, or a pattern is absent, because that branch can match a
     * value no finite set names.
     */
    private static Map<String, Set<Object>> pinnedValues(List<PartitionFilterHint> branchHints) {
        Map<String, Set<Object>> pinned = new LinkedHashMap<>();
        for (PartitionFilterHint hint : branchHints) {
            if ((hint.operator() != Operator.EQUALS && hint.operator() != Operator.IN) || hint.values().isEmpty()) {
                continue;
            }
            Set<Object> previous = pinned.get(hint.columnName());
            if (previous == null || hint.values().size() < previous.size()) {
                pinned.put(hint.columnName(), new LinkedHashSet<>(hint.values()));
            }
        }
        return pinned;
    }

    /**
     * Per-column intervals one {@code OR} branch allows. {@code ==}/{@code IN} and nested {@link Operator#RANGE}
     * become a union of intervals; conjunctive {@code >}/{@code >=}/{@code <}/{@code <=} collapse to one interval.
     * A nested {@code RANGE} whose values are not all {@link BoundRange}s omits the column: keeping only the
     * convertible branches would drop folders the omitted interval still matches. {@code _file.*} is skipped:
     * an OR of prefix ranges must not become an AND of GTE/LT in the file matcher.
     */
    private static Map<String, List<BoundRange>> boundRanges(List<PartitionFilterHint> branchHints) {
        Map<String, List<BoundRange>> disjuncts = new LinkedHashMap<>();
        Map<String, MutableBound> ands = new LinkedHashMap<>();
        Set<String> omit = new LinkedHashSet<>();
        for (PartitionFilterHint hint : branchHints) {
            if (FileMetadataColumns.isFileMetadataColumn(hint.columnName())) {
                continue;
            }
            switch (hint.operator()) {
                case RANGE -> {
                    List<BoundRange> nested = new ArrayList<>(hint.values().size());
                    boolean allRanges = true;
                    for (Object value : hint.values()) {
                        if (value instanceof BoundRange range) {
                            nested.add(range);
                        } else {
                            allRanges = false;
                            break;
                        }
                    }
                    if (allRanges && nested.isEmpty() == false) {
                        disjuncts.computeIfAbsent(hint.columnName(), key -> new ArrayList<>()).addAll(nested);
                    } else {
                        omit.add(hint.columnName());
                    }
                }
                case EQUALS -> {
                    if (hint.values().isEmpty() == false && hint.values().get(0) != null) {
                        disjuncts.computeIfAbsent(hint.columnName(), key -> new ArrayList<>()).add(BoundRange.point(hint.values().get(0)));
                    }
                }
                case IN -> {
                    for (Object value : hint.values()) {
                        if (value != null) {
                            disjuncts.computeIfAbsent(hint.columnName(), key -> new ArrayList<>()).add(BoundRange.point(value));
                        }
                    }
                }
                case GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> ands.computeIfAbsent(
                    hint.columnName(),
                    key -> new MutableBound()
                ).tighten(hint);
                case NOT_EQUALS, LIKE -> {
                    // A single excluded value, or a file-name pattern, does not bound a folder interval.
                }
            }
        }
        Map<String, List<BoundRange>> ranges = new LinkedHashMap<>(disjuncts);
        ranges.keySet().removeAll(omit);
        for (Map.Entry<String, MutableBound> column : ands.entrySet()) {
            if (omit.contains(column.getKey()) || ranges.containsKey(column.getKey())) {
                continue;
            }
            BoundRange range = column.getValue().toBoundRange();
            if (range != null) {
                ranges.put(column.getKey(), new ArrayList<>(List.of(range)));
            }
        }
        return ranges;
    }

    private static List<BoundRange> sortAndDedup(List<BoundRange> ranges) {
        TreeSet<BoundRange> ordered = new TreeSet<>(BOUND_RANGE_ORDER);
        ordered.addAll(ranges);
        return List.copyOf(ordered);
    }

    /**
     * Order consistent with {@link BoundRange#equals}: class then matcher value, so {@code Integer 5} and
     * {@code Double 5.0} stay two intervals. A comparator that treated them as equal would drop one based
     * on insertion order and split the FORK / listing identity of {@code hour >= 5 OR hour >= 5.0}.
     */
    private static final Comparator<BoundRange> BOUND_RANGE_ORDER = Comparator.comparing(
        BoundRange::lower,
        (a, b) -> compareBoundEndpoint(a, b, true)
    )
        .thenComparing(BoundRange::includeLower)
        .thenComparing(BoundRange::upper, (a, b) -> compareBoundEndpoint(a, b, false))
        .thenComparing(BoundRange::includeUpper);

    /**
     * Closed hull of {@code ranges} as {@code >=} min and {@code <=} max, omitted when any range is
     * one-sided, temporal, mixed integral/float, or not comparable. Inclusive vs exclusive follows
     * the winning bound. Temporal bounds stay on {@link Operator#RANGE}: a string-ordered hull of
     * quoted timestamps can invert once {@link PartitionSpec} reads it as UTC and clip every window.
     */
    private static void emitHull(List<PartitionFilterHint> hints, String column, List<BoundRange> ranges) {
        Object minLower = null;
        boolean includeLower = true;
        Object maxUpper = null;
        boolean includeUpper = true;
        Boolean integral = null;
        for (BoundRange range : ranges) {
            if (range.isBounded() == false || isTemporalBound(range.lower()) || isTemporalBound(range.upper())) {
                return;
            }
            Boolean lowerIntegral = integralKind(range.lower());
            Boolean upperIntegral = integralKind(range.upper());
            if (lowerIntegral != null) {
                if (integral == null) {
                    integral = lowerIntegral;
                } else if (integral.equals(lowerIntegral) == false) {
                    return;
                }
            }
            if (upperIntegral != null) {
                if (integral == null) {
                    integral = upperIntegral;
                } else if (integral.equals(upperIntegral) == false) {
                    return;
                }
            }
            Integer lowerCmp = compareValues(range.lower(), minLower);
            if (minLower == null || (lowerCmp != null && lowerCmp < 0)) {
                minLower = range.lower();
                includeLower = range.includeLower();
            } else if (lowerCmp != null && lowerCmp == 0 && range.includeLower()) {
                includeLower = true;
            } else if (lowerCmp == null) {
                return;
            }
            Integer upperCmp = compareValues(range.upper(), maxUpper);
            if (maxUpper == null || (upperCmp != null && upperCmp > 0)) {
                maxUpper = range.upper();
                includeUpper = range.includeUpper();
            } else if (upperCmp != null && upperCmp == 0 && range.includeUpper()) {
                includeUpper = true;
            } else if (upperCmp == null) {
                return;
            }
        }
        if (minLower == null || maxUpper == null) {
            return;
        }
        hints.add(
            new PartitionFilterHint(column, includeLower ? Operator.GREATER_THAN_OR_EQUAL : Operator.GREATER_THAN, List.of(minLower))
        );
        hints.add(new PartitionFilterHint(column, includeUpper ? Operator.LESS_THAN_OR_EQUAL : Operator.LESS_THAN, List.of(maxUpper)));
    }

    private static int compareBoundEndpoint(Object a, Object b, boolean nullsFirst) {
        if (a == null && b == null) {
            return 0;
        }
        if (a == null) {
            return nullsFirst ? -1 : 1;
        }
        if (b == null) {
            return nullsFirst ? 1 : -1;
        }
        int byClass = a.getClass().getName().compareTo(b.getClass().getName());
        if (byClass != 0) {
            return byClass;
        }
        Integer cmp = compareValues(a, b);
        return cmp != null ? cmp : Objects.toString(a).compareTo(Objects.toString(b));
    }

    /**
     * Matcher-aligned three-valued compare so a hull {@code >=}/{@code <=} agrees with
     * {@link PartitionValueMatcher} on the folders it drops. Integrals stay {@code long}
     * (not {@code double} above 2^53); keywords order by UTF-8 bytes. Mixed kinds and
     * {@link Instant} vs a number are incomparable ({@code null}) so the hull is omitted.
     */
    private static Integer compareValues(Object a, Object b) {
        if (a == null || b == null) {
            return a == b ? 0 : null;
        }
        if (a instanceof Instant ia && b instanceof Instant ib) {
            return ia.compareTo(ib);
        }
        return PartitionValueMatcher.orderedCompare(a, b);
    }

    /**
     * {@link Instant} or a quoted ISO date/time. Keyword folders such as {@code eu} are not.
     */
    private static boolean isTemporalBound(Object value) {
        if (value instanceof Instant || value instanceof OffsetDateTime || value instanceof ZonedDateTime) {
            return true;
        }
        String text = value instanceof BytesRef bytesRef ? bytesRef.utf8ToString() : value instanceof String s ? s : null;
        if (text == null) {
            return false;
        }
        try {
            Instant.parse(text);
            return true;
        } catch (DateTimeParseException ignored) {
            // try offset / date-only below
        }
        try {
            OffsetDateTime.parse(text);
            return true;
        } catch (DateTimeParseException ignored) {
            // try local date-time below
        }
        try {
            LocalDateTime.parse(text);
            return true;
        } catch (DateTimeParseException ignored) {
            // try date-only below
        }
        try {
            LocalDate.parse(text);
            return true;
        } catch (DateTimeParseException ignored) {
            return false;
        }
    }

    @Nullable
    private static Boolean integralKind(Object value) {
        if (value instanceof Number number) {
            return number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte;
        }
        return null;
    }

    private static final class MutableBound {
        private Object lower;
        private boolean includeLower = true;
        private Object upper;
        private boolean includeUpper = true;
        private boolean failed;

        void tighten(PartitionFilterHint hint) {
            if (failed || hint.values().isEmpty() || hint.values().get(0) == null) {
                return;
            }
            Object value = hint.values().get(0);
            switch (hint.operator()) {
                case GREATER_THAN, GREATER_THAN_OR_EQUAL -> tightenLower(value, hint.operator() == Operator.GREATER_THAN_OR_EQUAL);
                case LESS_THAN, LESS_THAN_OR_EQUAL -> tightenUpper(value, hint.operator() == Operator.LESS_THAN_OR_EQUAL);
                case EQUALS, NOT_EQUALS, IN, LIKE, RANGE -> {
                    // Not a conjunctive bound. RANGE / == / IN are collected separately.
                }
            }
        }

        private void tightenLower(Object value, boolean inclusive) {
            if (lower == null) {
                lower = value;
                includeLower = inclusive;
                return;
            }
            Integer cmp = compareValues(value, lower);
            if (cmp == null) {
                failed = true;
                return;
            }
            if (cmp > 0 || (cmp == 0 && inclusive == false)) {
                lower = value;
                includeLower = inclusive;
            }
        }

        private void tightenUpper(Object value, boolean inclusive) {
            if (upper == null) {
                upper = value;
                includeUpper = inclusive;
                return;
            }
            Integer cmp = compareValues(value, upper);
            if (cmp == null) {
                failed = true;
                return;
            }
            if (cmp < 0 || (cmp == 0 && inclusive == false)) {
                upper = value;
                includeUpper = inclusive;
            }
        }

        BoundRange toBoundRange() {
            if (failed || (lower == null && upper == null)) {
                return null;
            }
            return new BoundRange(lower, includeLower, upper, includeUpper);
        }
    }

    private static void extractFromComparison(
        EsqlBinaryComparison comparison,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata
    ) {
        Expression left = comparison.left();
        Expression right = comparison.right();

        String columnName = null;
        Object literalValue = null;
        boolean reversed = false;

        if (left instanceof UnresolvedAttribute attr && right instanceof Literal lit && hasListingUnits(lit)) {
            columnName = attr.name();
            literalValue = lit.value();
        } else if (left instanceof Literal lit && right instanceof UnresolvedAttribute attr && hasListingUnits(lit)) {
            columnName = attr.name();
            literalValue = lit.value();
            reversed = true;
        }

        // A null literal compares unknown against every row, so it names no folder to list.
        if (columnName == null || literalValue == null) {
            return;
        }
        if (isUnrequestedFileMetadata(columnName, requestedMetadata)) {
            return;
        }

        Operator operator = toOperator(comparison, reversed);
        if (operator != null) {
            hints.add(new PartitionFilterHint(columnName, operator, List.of(normalizeValue(literalValue))));
        }
    }

    private static void extractFromIn(In in, List<PartitionFilterHint> hints, Set<String> requestedMetadata) {
        Expression value = in.value();
        if (value instanceof UnresolvedAttribute == false) {
            return;
        }
        UnresolvedAttribute attr = (UnresolvedAttribute) value;
        String columnName = attr.name();
        if (isUnrequestedFileMetadata(columnName, requestedMetadata)) {
            return;
        }

        List<Object> literalValues = new ArrayList<>();
        for (Expression listItem : in.list()) {
            if (listItem instanceof Literal lit && hasListingUnits(lit)) {
                // A null item never makes the IN true, so leaving it out keeps the same rows.
                if (lit.value() != null) {
                    literalValues.add(normalizeValue(lit.value()));
                }
            } else {
                return;
            }
        }

        if (literalValues.isEmpty() == false) {
            hints.add(new PartitionFilterHint(columnName, Operator.IN, literalValues));
        }
    }

    /**
     * Pre-analysis {@code LIKE} on a requested {@code _file.*} column. Schema listing runs before
     * analysis, so this is the only chance to apply the filename filter to that listing.
     * Partition-key {@code LIKE} stays a comparison/{@code IN} concern of {@link #fromConjuncts}.
     */
    private static void extractFromFileLike(WildcardLike like, List<PartitionFilterHint> hints, Set<String> requestedMetadata) {
        if (like.field() instanceof UnresolvedAttribute == false) {
            return;
        }
        String columnName = ((UnresolvedAttribute) like.field()).name();
        if (FileMetadataColumns.isFileMetadataColumn(columnName) == false || requestedMetadata.contains(columnName) == false) {
            return;
        }
        hints.add(new PartitionFilterHint(columnName, Operator.LIKE, List.of(like.pattern().pattern())));
    }

    /**
     * Resolved conjuncts for a scan re-list. Does not call {@link #extractFromComparison} —
     * that helper requires {@link UnresolvedAttribute}.
     */
    private static void extractResolvedFromExpression(
        Expression expr,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        LiteralNormalizer normalizer
    ) {
        for (Expression conjunct : Predicates.splitAnd(expr)) {
            if (conjunct instanceof EsqlBinaryComparison comparison) {
                extractResolvedFromComparison(comparison, hints, requestedMetadata, partitionKeys, normalizer);
            } else if (conjunct instanceof In in) {
                extractResolvedFromIn(in, hints, requestedMetadata, partitionKeys, normalizer);
            } else if (conjunct instanceof StartsWith startsWith) {
                if (extractResolvedFileAffixLike(
                    startsWith.str(),
                    startsWith.prefix(),
                    "",
                    "*",
                    hints,
                    requestedMetadata,
                    normalizer
                ) == false) {
                    extractResolvedPrefix(startsWith.str(), startsWith.prefix(), hints, requestedMetadata, partitionKeys, normalizer);
                }
            } else if (conjunct instanceof Contains contains) {
                extractResolvedFileAffixLike(contains.str(), contains.substr(), "*", "*", hints, requestedMetadata, normalizer);
            } else if (conjunct instanceof EndsWith endsWith) {
                extractResolvedFileAffixLike(endsWith.str(), endsWith.suffix(), "*", "", hints, requestedMetadata, normalizer);
            } else if (conjunct instanceof WildcardLike like && like.caseInsensitive() == false) {
                if (extractResolvedFileLike(like, hints, requestedMetadata) == false
                    && like.pattern().shape() instanceof WildcardPattern.Shape.Prefix prefix) {
                    // Partition keys still take the prefix range; _file.* already emitted LIKE above.
                    extractResolvedPrefix(like.field(), prefix.literal(), hints, requestedMetadata, partitionKeys);
                }
            } else if (conjunct instanceof MvInRange mvInRange) {
                extractResolvedMvInRange(mvInRange, hints, requestedMetadata, partitionKeys, normalizer);
            } else if (conjunct instanceof MvGreater mvGreater) {
                extractResolvedMvCompare(
                    mvGreater.field(),
                    mvGreater.bound(),
                    Operator.GREATER_THAN_OR_EQUAL,
                    hints,
                    requestedMetadata,
                    partitionKeys,
                    normalizer
                );
            } else if (conjunct instanceof MvLess mvLess) {
                extractResolvedMvCompare(
                    mvLess.field(),
                    mvLess.bound(),
                    Operator.LESS_THAN_OR_EQUAL,
                    hints,
                    requestedMetadata,
                    partitionKeys,
                    normalizer
                );
            } else if (conjunct instanceof Range range) {
                extractResolvedRange(range, hints, requestedMetadata, partitionKeys, normalizer);
            } else if (conjunct instanceof Or or) {
                extractFromDisjunction(or, hints, branch -> {
                    List<PartitionFilterHint> branchHints = new ArrayList<>();
                    extractResolvedFromExpression(branch, branchHints, requestedMetadata, partitionKeys, normalizer);
                    return branchHints;
                });
            }
        }
    }

    private static void extractResolvedFromComparison(
        EsqlBinaryComparison comparison,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        LiteralNormalizer normalizer
    ) {
        Expression left = comparison.left();
        Expression right = comparison.right();

        String columnName = resolvedColumnName(left);
        Literal bound = null;
        boolean reversed = false;
        if (columnName != null && right instanceof Literal lit) {
            bound = lit;
        } else {
            columnName = resolvedColumnName(right);
            if (columnName != null && left instanceof Literal lit) {
                bound = lit;
                reversed = true;
            }
        }

        if (columnName == null || bound == null || bound.value() == null) {
            return;
        }
        if (isPrefixHintColumn(columnName, requestedMetadata, partitionKeys) == false) {
            return;
        }

        Operator operator = toOperator(comparison, reversed);
        if (operator != null) {
            hints.add(new PartitionFilterHint(columnName, operator, List.of(normalizer.apply(bound))));
        }
    }

    private static void extractResolvedFromIn(
        In in,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        LiteralNormalizer normalizer
    ) {
        String columnName = resolvedColumnName(in.value());
        if (columnName == null || isPrefixHintColumn(columnName, requestedMetadata, partitionKeys) == false) {
            return;
        }

        List<Object> literalValues = new ArrayList<>();
        for (Expression listItem : in.list()) {
            if (listItem instanceof Literal lit) {
                literalValues.add(normalizer.apply(lit));
            } else {
                return;
            }
        }

        if (literalValues.isEmpty() == false) {
            hints.add(new PartitionFilterHint(columnName, Operator.IN, literalValues));
        }
    }

    /**
     * Closed GTE+LTE. Inclusivity is not read: a closed interval is a superset of a
     * half-open one, so the inclusive bound prunes fewer folders and never drops a live one.
     */
    private static void extractResolvedMvInRange(
        MvInRange mvInRange,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        LiteralNormalizer normalizer
    ) {
        String columnName = resolvedColumnName(mvInRange.field());
        if (columnName == null || isPrefixHintColumn(columnName, requestedMetadata, partitionKeys) == false) {
            return;
        }
        Literal lower = scalarBound(mvInRange.lower());
        Literal upper = scalarBound(mvInRange.upper());
        if (lower == null || upper == null) {
            return;
        }
        hints.add(new PartitionFilterHint(columnName, Operator.GREATER_THAN_OR_EQUAL, List.of(normalizer.apply(lower))));
        hints.add(new PartitionFilterHint(columnName, Operator.LESS_THAN_OR_EQUAL, List.of(normalizer.apply(upper))));
    }

    /** GTE or LTE. {@code include_bound} is not read — same closed-superset stance as {@code MV_IN_RANGE}. */
    private static void extractResolvedMvCompare(
        Expression field,
        Expression bound,
        Operator operator,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        LiteralNormalizer normalizer
    ) {
        String columnName = resolvedColumnName(field);
        if (columnName == null || isPrefixHintColumn(columnName, requestedMetadata, partitionKeys) == false) {
            return;
        }
        Literal scalar = scalarBound(bound);
        if (scalar == null) {
            return;
        }
        hints.add(new PartitionFilterHint(columnName, operator, List.of(normalizer.apply(scalar))));
    }

    /** BETWEEN-shaped plans: inclusivity as written. */
    private static void extractResolvedRange(
        Range range,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        LiteralNormalizer normalizer
    ) {
        String columnName = resolvedColumnName(range.value());
        if (columnName == null || isPrefixHintColumn(columnName, requestedMetadata, partitionKeys) == false) {
            return;
        }
        Literal lower = scalarBound(range.lower());
        Literal upper = scalarBound(range.upper());
        if (lower == null || upper == null) {
            return;
        }
        hints.add(
            new PartitionFilterHint(
                columnName,
                range.includeLower() ? Operator.GREATER_THAN_OR_EQUAL : Operator.GREATER_THAN,
                List.of(normalizer.apply(lower))
            )
        );
        hints.add(
            new PartitionFilterHint(
                columnName,
                range.includeUpper() ? Operator.LESS_THAN_OR_EQUAL : Operator.LESS_THAN,
                List.of(normalizer.apply(upper))
            )
        );
    }

    /**
     * A single non-null value. An ordered bound may be a list literal of the field's type
     * ({@code mv_in_range}, {@code MvCompare}); a list is not a bound a folder comparison can use.
     */
    private static Literal scalarBound(Expression bound) {
        if (bound instanceof Literal lit && lit.value() != null && lit.value() instanceof List == false) {
            return lit;
        }
        return null;
    }

    private static void extractResolvedPrefix(
        Expression column,
        Expression prefixExpr,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        LiteralNormalizer normalizer
    ) {
        if (prefixExpr instanceof Literal lit && lit.value() != null) {
            Object normalized = normalizer.apply(lit);
            if (normalized instanceof String prefix) {
                extractResolvedPrefix(column, prefix, hints, requestedMetadata, partitionKeys);
            }
        }
    }

    /**
     * Case-sensitive {@code LIKE} on a requested {@code _file.*} column. The pattern is stored as-is;
     * {@link PartitionValueMatcher} matches with
     * {@link WildcardPattern} so listing cannot drop a file the row filter would keep. Returns
     * {@code true} when a hint was added, so prefix {@code LIKE} on a partition key can still become
     * a GTE/LT range.
     */
    private static boolean extractResolvedFileLike(WildcardLike like, List<PartitionFilterHint> hints, Set<String> requestedMetadata) {
        String columnName = resolvedColumnName(like.field());
        if (columnName == null || FileMetadataColumns.isFileMetadataColumn(columnName) == false) {
            return false;
        }
        if (requestedMetadata.contains(columnName) == false) {
            return false;
        }
        hints.add(new PartitionFilterHint(columnName, Operator.LIKE, List.of(like.pattern().pattern())));
        return true;
    }

    /**
     * {@code ReplaceRegexMatch} rewrites {@code LIKE "a-*z"} to {@code STARTS_WITH("a-") AND LIKE "a-*z"}.
     * The prefix LIKE is a superset of the remaining pattern; drop it so listing compiles one automaton
     * and the cache key names one pattern.
     */
    private static void dropSubsumedPrefixFileLikes(List<PartitionFilterHint> hints) {
        if (hints.size() < 2) {
            return;
        }
        hints.removeIf(hint -> isSubsumedPrefixFileLike(hint, hints));
    }

    private static boolean isSubsumedPrefixFileLike(PartitionFilterHint candidate, List<PartitionFilterHint> hints) {
        if (candidate.operator() != Operator.LIKE || candidate.values().isEmpty()) {
            return false;
        }
        String pattern = String.valueOf(candidate.values().get(0));
        String prefix = prefixLikeLiteral(pattern);
        if (prefix == null) {
            return false;
        }
        for (PartitionFilterHint other : hints) {
            if (other == candidate
                || other.operator() != Operator.LIKE
                || candidate.columnName().equals(other.columnName()) == false
                || other.values().isEmpty()) {
                continue;
            }
            String otherPattern = String.valueOf(other.values().get(0));
            if (otherPattern.equals(pattern) == false && otherPattern.startsWith(StringUtils.escapeWildcardLiteral(prefix))) {
                return true;
            }
        }
        return false;
    }

    /** Literal of a trailing-star {@code LIKE} with no other wildcards, or {@code null}. */
    private static String prefixLikeLiteral(String pattern) {
        return switch (new WildcardPattern(pattern).shape()) {
            case WildcardPattern.Shape.Prefix(String literal) -> literal;
            case WildcardPattern.Shape.Suffix ignored -> null;
            case WildcardPattern.Shape.Contains ignored -> null;
            // Affix (foo*bar / foo*x*bar) is not a listing prefix range.
            case WildcardPattern.Shape.Affix ignored -> null;
            case WildcardPattern.Shape.General ignored -> null;
        };
    }

    /**
     * {@code STARTS_WITH}/{@code CONTAINS}/{@code ENDS_WITH} that {@code ReplaceRegexMatch} emits
     * for affix {@code LIKE}. Reconstruct the equivalent wildcard so listing uses the same automaton
     * as the original {@code LIKE}. Literal metacharacters are escaped. Returns {@code true} when
     * this is a requested {@code _file.*} column so a prefix {@code STARTS_WITH} does not also
     * become a GTE/LT range.
     */
    private static boolean extractResolvedFileAffixLike(
        Expression field,
        Expression literalExpr,
        String patternPrefix,
        String patternSuffix,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        LiteralNormalizer normalizer
    ) {
        String columnName = resolvedColumnName(field);
        if (columnName == null || FileMetadataColumns.isFileMetadataColumn(columnName) == false) {
            return false;
        }
        if (requestedMetadata.contains(columnName) == false) {
            return true;
        }
        if (literalExpr instanceof Literal lit && lit.value() != null) {
            Object normalized = normalizer.apply(lit);
            if (normalized instanceof String literal && literal.isEmpty() == false) {
                hints.add(
                    new PartitionFilterHint(
                        columnName,
                        Operator.LIKE,
                        List.of(patternPrefix + StringUtils.escapeWildcardLiteral(literal) + patternSuffix)
                    )
                );
            }
        }
        return true;
    }

    private static void extractResolvedPrefix(
        Expression column,
        String prefix,
        List<PartitionFilterHint> hints,
        Set<String> requestedMetadata,
        Set<String> partitionKeys
    ) {
        String columnName = resolvedColumnName(column);
        if (columnName == null || prefix.isEmpty() || isPrefixHintColumn(columnName, requestedMetadata, partitionKeys) == false) {
            return;
        }
        hints.add(new PartitionFilterHint(columnName, Operator.GREATER_THAN_OR_EQUAL, List.of(prefix)));
        BytesRef upper = StringPrefixUtils.nextPrefixUpperBound(new BytesRef(prefix));
        if (upper != null) {
            hints.add(new PartitionFilterHint(columnName, Operator.LESS_THAN, List.of(upper.utf8ToString())));
        }
    }

    /**
     * Resolved column on one side of a listing predicate. External data and hive partitions are
     * {@link ReferenceAttribute}; {@code _file.*} is {@link ExternalMetadataAttribute}. Unresolved
     * names and aliases are ignored.
     */
    private static String resolvedColumnName(Expression expr) {
        return switch (expr) {
            case FieldAttribute fa -> fa.name();
            case ExternalMetadataAttribute ema -> ema.name();
            case ReferenceAttribute ra -> ra.name();
            default -> null;
        };
    }

    /** Prefix ranges are listing keys only: requested {@code _file.*}, or a known partition column. */
    private static boolean isPrefixHintColumn(String columnName, Set<String> requestedMetadata, Set<String> partitionKeys) {
        if (FileMetadataColumns.isFileMetadataColumn(columnName)) {
            return requestedMetadata.contains(columnName);
        }
        return partitionKeys.contains(columnName);
    }

    /**
     * A {@code _file.*} predicate is a listing hint only when that name is in the relation's
     * {@code METADATA} clause. Without the clause the name is an ordinary data column.
     */
    private static boolean isUnrequestedFileMetadata(String columnName, Set<String> requestedMetadata) {
        return FileMetadataColumns.isFileMetadataColumn(columnName) && requestedMetadata.contains(columnName) == false;
    }

    /**
     * Whether a literal can be a hint value of the listing. A hint carries the bare value and the listing reads
     * a {@code Long} as milliseconds since the epoch, so a {@code date_nanos} constant would be taken for a time a
     * million times later and prune files that match. Such a comparison is left to the query.
     */
    private static boolean hasListingUnits(Literal literal) {
        return literal.dataType() != DataType.DATE_NANOS;
    }

    private static Object listingValue(Literal literal) {
        return normalizeValue(literal.value());
    }

    private static Object temporalValue(Literal literal) {
        Object value = literal.value();
        if (value instanceof Number n) {
            DataType type = literal.dataType();
            if (type == DataType.DATETIME) {
                return Instant.ofEpochMilli(n.longValue());
            }
            if (type == DataType.DATE_NANOS) {
                long nanos = n.longValue();
                return Instant.ofEpochSecond(Math.floorDiv(nanos, NANOS_PER_SECOND), Math.floorMod(nanos, NANOS_PER_SECOND));
            }
        }
        return listingValue(literal);
    }

    private static Object normalizeValue(Object value) {
        return value instanceof BytesRef br ? BytesRefs.toString(br) : value;
    }

    private static Operator toOperator(EsqlBinaryComparison comparison, boolean reversed) {
        return switch (comparison) {
            case Equals ignored -> Operator.EQUALS;
            case NotEquals ignored -> Operator.NOT_EQUALS;
            case GreaterThan ignored -> reversed ? Operator.LESS_THAN : Operator.GREATER_THAN;
            case GreaterThanOrEqual ignored -> reversed ? Operator.LESS_THAN_OR_EQUAL : Operator.GREATER_THAN_OR_EQUAL;
            case LessThan ignored -> reversed ? Operator.GREATER_THAN : Operator.LESS_THAN;
            case LessThanOrEqual ignored -> reversed ? Operator.GREATER_THAN_OR_EQUAL : Operator.LESS_THAN_OR_EQUAL;
            default -> null;
        };
    }

    private static String extractPath(UnresolvedExternalRelation rel) {
        Expression tablePath = rel.tablePath();
        if (tablePath instanceof Literal literal && literal.value() != null) {
            return BytesRefs.toString(literal.value());
        }
        return null;
    }
}
