/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.expression.function.scalar.ip.CIDRMatch;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCompare;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.expression.Foldables.literalValueOf;

/**
 * Parquet-specific filter pushdown support that validates ESQL filter expressions
 * for pushdown eligibility and collects them into a {@link ParquetPushedExpressions}
 * wrapper for deferred translation at read time.
 * <p>
 * Translation to Parquet {@link org.apache.parquet.filter2.predicate.FilterPredicate}
 * is deferred because DATETIME columns can have different physical representations
 * across files (INT32 DATE, INT64 TIMESTAMP_MILLIS/MICROS/NANOS, INT96). The actual
 * file schema is needed for correct value conversion.
 * <p>
 * When set on {@link org.apache.parquet.ParquetReadOptions}, parquet-java automatically
 * applies four levels of filtering:
 * <ol>
 *   <li>Statistics (min/max) — skips row groups where value is outside range</li>
 *   <li>Dictionary — skips row groups where dictionary-encoded column doesn't contain value</li>
 *   <li>Bloom filter — skips row groups where bloom filter says value definitely absent</li>
 *   <li>Page index (ColumnIndex/OffsetIndex) — skips individual pages within row groups using
 *       per-page min/max statistics (active by default via {@code useColumnIndexFilter=true}
 *       since parquet-mr 1.12.0)</li>
 * </ol>
 * <p>
 * <b>Pushability semantics.</b> Most pushed filters use {@link Pushability#RECHECK}: the original
 * filter remains in {@code FilterExec} for per-row correctness because the per-row evaluator
 * (see {@link ParquetPushedExpressions#evaluateFilter}) is two-valued for compound shapes —
 * nulls and unknowns map to bit {@code 0}, which is correct for the predicate itself but not
 * for arbitrary enclosing negations or disjunctions.
 * <p>
 * Two families push as {@link Pushability#YES} so {@code FilterExec} can be dropped entirely:
 * <ul>
 *   <li>The LIKE family ({@link WildcardLike}, {@link StartsWith}, {@link EndsWith},
 *       {@link Contains}), {@code Not} over it, and {@code And} thereof, provided every
 *       {@link WildcardLike} pattern determinizes at plan time.</li>
 *   <li>Single-column scalar comparisons ({@link EsqlBinaryComparison}) and null-free {@link In}
 *       over {@code INTEGER}, {@code LONG}, {@code DOUBLE}, {@code KEYWORD}, {@code BOOLEAN},
 *       {@code DATETIME}, and {@code DATE_NANOS}, {@code Not} over those, and {@code And} thereof.</li>
 * </ul>
 * The late-mat evaluator handles {@code Not} over both families with SQL three-valued logic by
 * AND-ing out null and multivalued positions before negating (see
 * {@link ParquetPushedExpressions#evaluateNot}'s LIKE-family branches and {@code tvlNegate} via
 * {@code valueColumnBlockForNot}), and maps missing physical columns to an all-zero survivor mask
 * (never {@code null} / all-survive) for both bare and negated forms. Dropping {@code FilterExec}
 * avoids duplicate per-row evaluation across surviving rows.
 */
public class ParquetFilterPushdownSupport implements FilterPushdownSupport {

    private static final Logger logger = LogManager.getLogger(ParquetFilterPushdownSupport.class);

    private final Set<String> multivaluedColumns;

    public ParquetFilterPushdownSupport() {
        this(Set.of());
    }

    ParquetFilterPushdownSupport(Set<String> multivaluedColumns) {
        this.multivaluedColumns = multivaluedColumns == null || multivaluedColumns.isEmpty() ? Set.of() : Set.copyOf(multivaluedColumns);
    }

    @Override
    public FilterPushdownSupport withMultivaluedColumns(Set<String> multivaluedColumns) {
        if (multivaluedColumns == null || multivaluedColumns.isEmpty()) {
            return this.multivaluedColumns.isEmpty() ? this : new ParquetFilterPushdownSupport();
        }
        return new ParquetFilterPushdownSupport(multivaluedColumns);
    }

    static final Predicate<DataType> TYPE_SUPPORTED = dt -> dt == DataType.INTEGER
        || dt == DataType.LONG
        || dt == DataType.UNSIGNED_LONG
        || dt == DataType.DOUBLE
        || dt == DataType.KEYWORD
        || dt == DataType.BOOLEAN
        || dt == DataType.DATETIME
        || dt == DataType.DATE_NANOS
        || dt == DataType.IP;

    @Override
    public PushdownResult pushFilters(List<Expression> filters) {
        List<Expression> pushed = new ArrayList<>();
        // Only RECHECK conjuncts need to remain in FilterExec; YES conjuncts are guaranteed
        // TVL-correct by the late-mat evaluator and can be dropped from the plan entirely
        // (see canPush for the per-expression rule and the class-level Javadoc for the
        // motivation: avoiding double LIKE evaluation on every surviving row).
        List<Expression> remainder = new ArrayList<>();
        for (Expression filter : filters) {
            // Rewrite only the pushed side so late-mat / FilterPredicate see column-typed bounds.
            // Remainder keeps the original expression — FilterExec re-checks the user's predicate.
            Expression rewritten = PushdownLiteralConversion.rewrite(filter);
            Pushability p = pushabilityOfRewritten(rewritten, multivaluedColumns);
            if (p == Pushability.YES) {
                pushed.add(rewritten);
            } else if (p == Pushability.RECHECK) {
                pushed.add(rewritten);
                remainder.add(filter);
            } else {
                remainder.add(filter);
            }
        }

        if (pushed.isEmpty()) {
            return PushdownResult.none(filters);
        }

        logger.debug(
            "Parquet filter pushdown: pushed {} of {} expressions ({} need re-check in FilterExec)",
            pushed.size(),
            filters.size(),
            remainder.size()
        );
        return new PushdownResult(new ParquetPushedExpressions(pushed, multivaluedColumns), pushed, remainder);
    }

    @Override
    public Pushability canPush(Expression expr) {
        return pushabilityOfRewritten(PushdownLiteralConversion.rewrite(expr), multivaluedColumns);
    }

    /** Pushability for an expression that has already been through {@link PushdownLiteralConversion#rewrite}. */
    static Pushability pushabilityOfRewritten(Expression expr) {
        return pushabilityOfRewritten(expr, Set.of());
    }

    /**
     * Pushability for an already-rewritten expression, excluding predicates that reference known
     * physically multivalued / {@code LIST}-backed columns from {@link Pushability#YES} promotion
     * so {@code FilterExec} stays in the plan and preserves ES|QL multi-value warnings.
     */
    static Pushability pushabilityOfRewritten(Expression expr, Set<String> multivaluedColumns) {
        if (canConvert(expr) == false) {
            return Pushability.NO;
        }
        if (isFullyEvaluable(expr) == false || referencesAnyColumn(expr, multivaluedColumns)) {
            return Pushability.RECHECK;
        }
        // YES requires the late-mat evaluator to be exactly equivalent to FilterExec for this
        // expression. If a WildcardLike inside the tree fails to determinize at runtime, the
        // evaluator returns null ("all rows survive"), which without FilterExec means false
        // positives. Probe every WildcardLike now so any TooComplexToDeterminize is caught at
        // plan time and we can fall back to RECHECK before FilterExec is removed from the plan.
        // The probe cost is negligible — it is a single per-pattern automaton build done once
        // per query at plan time, and the result is cached for runtime via the evaluator's
        // own per-instance cache (different cache, same cost class).
        return canCompileAllPatterns(expr) ? Pushability.YES : Pushability.RECHECK;
    }

    private static boolean referencesAnyColumn(Expression expr, Set<String> columns) {
        return columns.isEmpty() == false && expr.references().stream().anyMatch(a -> columns.contains(a.name()));
    }

    /**
     * Nested-predicate pushability for a child conjunct that has already been through
     * {@link PushdownLiteralConversion#rewrite}. Preserves the pre-scalar-promotion rule where
     * only the LIKE family (and {@code Not}/{@code And} thereof) is {@link Pushability#YES} on
     * repeated nested element blocks.
     */
    static Pushability canPushForNested(Expression expr) {
        if (canConvert(expr) == false) {
            return Pushability.NO;
        }
        if (isLikeFullyEvaluable(expr) == false) {
            return Pushability.RECHECK;
        }
        return canCompileAllPatterns(expr) ? Pushability.YES : Pushability.RECHECK;
    }

    private static boolean canCompileAllPatterns(Expression expr) {
        if (expr instanceof WildcardLike wl) {
            try {
                wl.pattern().createAutomaton(wl.caseInsensitive());
                return true;
            } catch (IllegalArgumentException | TooComplexToDeterminizeException e) {
                logger.debug(
                    "WildcardLike pattern [{}] cannot be determinized at plan time; falling back to RECHECK",
                    wl.pattern().pattern(),
                    e
                );
                return false;
            }
        }
        if (expr instanceof Not not) {
            return canCompileAllPatterns(not.field());
        }
        if (expr instanceof And and) {
            return canCompileAllPatterns(and.left()) && canCompileAllPatterns(and.right());
        }
        return true;
    }

    /**
     * Returns {@code true} when the late-mat evaluator produces a survivor mask that is
     * <em>SQL three-valued-logic correct</em> for {@code expr}, i.e. equivalent to what
     * {@code FilterExec} would compute for the same expression. Such expressions can be
     * dropped from {@code FilterExec} (pushed as {@link Pushability#YES}); others must be
     * re-checked downstream ({@link Pushability#RECHECK}).
     *
     * <p>The two-valued bitmask path is TVL-correct by construction for predicates that map
     * nulls to bit {@code 0}. Both the LIKE-family — {@link WildcardLike}, {@link StartsWith},
     * {@code EndsWith}, {@code Contains} — and single-column scalar predicates
     * ({@link EsqlBinaryComparison} and null-free {@link In} over supported types) satisfy this on
     * the positive side and negate with SQL TVL in {@link ParquetPushedExpressions#evaluateNot}:
     * LIKE-family via its {@code tvlNegate} helpers, and scalar comparisons / {@code In} via
     * {@code valueColumnBlockForNot} + {@code tvlNegate}, which AND-s out null and multivalued
     * positions before negating. Missing physical columns map to an all-zero survivor mask for
     * both bare and negated forms.
     *
     * <p>{@code Range} (including {@code Not(Range)}), {@code UNSIGNED_LONG}, {@code IP},
     * {@code CIDRMatch}, {@code mv_*}, {@code IsNull}/{@code IsNotNull}, null-bearing {@code In},
     * {@code Not(Not(...))}, and {@code Not(And(...))} stay {@link Pushability#RECHECK}:
     * {@code IsNull}/{@code IsNotNull} have no single-column null/MV gate, {@code UNSIGNED_LONG}/
     * {@code IP}/{@code Range} have distinct representation or bounds semantics, null-bearing
     * {@code In} can turn {@code Not(In(..., null))} into SQL-UNKNOWN even when the non-null
     * items do not match, and {@code Not(And)} De Morgan-expands to an {@code Or} of Nots,
     * inheriting OR's hazard that an unevaluable arm at runtime yields all-survive.
     *
     * <p>{@code AND} of YES-eligible predicates is YES (a {@code 0} on either side blocks the
     * row regardless of provenance). {@code OR} is excluded: {@code evaluateExpression}'s
     * {@code Or} branch returns {@code null} ("all rows survive") when an arm is unevaluable,
     * which is fine under RECHECK but unsafe under YES. Do not promote {@code Not(And)} to YES
     * because De Morgan is exact when both arms evaluate; the unevaluable-arm case is not.
     */
    static boolean isFullyEvaluable(Expression expr) {
        if (isLikeFamily(expr) || isExactScalarPredicate(expr)) {
            return true;
        }
        if (expr instanceof Not not) {
            return isLikeFamily(not.field()) || isExactScalarPredicate(not.field());
        }
        if (expr instanceof And and) {
            return isFullyEvaluable(and.left()) && isFullyEvaluable(and.right());
        }
        return false;
    }

    private static boolean isLikeFullyEvaluable(Expression expr) {
        if (isLikeFamily(expr)) {
            return true;
        }
        if (expr instanceof Not not) {
            return isLikeFamily(not.field());
        }
        if (expr instanceof And and) {
            return isLikeFullyEvaluable(and.left()) && isLikeFullyEvaluable(and.right());
        }
        return false;
    }

    /**
     * Returns {@code true} when {@code e} is a single-column scalar comparison or null-free
     * {@link In} over a type whose late-mat evaluator is guaranteed non-null and TVL-exact for both
     * {@code e} and {@code Not(e)}.
     */
    static boolean isExactScalarPredicate(Expression e) {
        if (e instanceof In in && in.list().stream().anyMatch(item -> item instanceof Literal == false)) {
            return false;
        }
        if (canConvert(e) == false) {
            return false;
        }
        if (e instanceof EsqlBinaryComparison bc && bc.left() instanceof NamedExpression ne) {
            if (PushdownPredicates.isVirtualColumn(ne) || isExactScalarType(ne.dataType()) == false || bc.right().foldable() == false) {
                return false;
            }
            return isCompatibleNonNullLiteral(ne.dataType(), literalValueOf(bc.right()));
        }
        if (e instanceof In in && in.value() instanceof NamedExpression ne) {
            if (PushdownPredicates.isVirtualColumn(ne) || isExactScalarType(ne.dataType()) == false || in.list().isEmpty()) {
                return false;
            }
            for (Expression item : in.list()) {
                if (item instanceof Literal lit) {
                    if (isCompatibleNonNullLiteral(ne.dataType(), lit.value()) == false) {
                        return false;
                    }
                } else {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    private static boolean isExactScalarType(DataType dt) {
        return dt == DataType.INTEGER
            || dt == DataType.LONG
            || dt == DataType.DOUBLE
            || dt == DataType.KEYWORD
            || dt == DataType.BOOLEAN
            || dt == DataType.DATETIME
            || dt == DataType.DATE_NANOS;
    }

    private static boolean isCompatibleNonNullLiteral(DataType dt, Object value) {
        if (value == null || value instanceof List<?>) {
            return false;
        }
        return switch (dt) {
            case INTEGER, LONG, DOUBLE, DATETIME, DATE_NANOS -> value instanceof Number;
            case BOOLEAN -> value instanceof Boolean;
            case KEYWORD -> true;
            default -> false;
        };
    }

    /**
     * Returns {@code true} when {@code e} is a LIKE-family expression ({@link WildcardLike},
     * {@link StartsWith}, {@link Contains}, or {@link EndsWith}) whose field is a non-virtual
     * {@link NamedExpression}.
     *
     * <p>The virtual-column guard mirrors the equivalent check in {@link #canConvert}: virtual
     * columns ({@code _file.*}) are materialized downstream by {@code VirtualColumnIterator} with
     * real values, not nulls. They never receive a predicate block in the late-mat evaluator, so a
     * conjunct on such a column must not be promoted to
     * {@link org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability#YES}
     * — doing so drops the {@code FilterExec} while the evaluator silently passes all rows.
     * {@link #canConvert}'s {@code And} arm is disjunctive ({@code left || right}), so
     * {@code And(realColLike, virtualColLike)} passes {@code canConvert} via the left arm even
     * though the right arm fails it; {@code isFullyEvaluable}'s {@code And} arm is conjunctive
     * ({@code left && right}), so without this guard the whole {@code And} would reach YES and
    * drop {@code FilterExec} for the virtual-column conjunct.
     */
    private static boolean isLikeFamily(Expression e) {
        Expression field;
        if (e instanceof WildcardLike wl) {
            field = wl.field();
        } else if (e instanceof StartsWith sw) {
            field = sw.singleValueField();
        } else if (e instanceof Contains c) {
            field = c.singleValueField();
        } else if (e instanceof EndsWith ew) {
            field = ew.singleValueField();
        } else {
            return false;
        }
        return field instanceof NamedExpression ne && PushdownPredicates.isVirtualColumn(ne) == false;
    }

    /**
     * Validates whether an expression can be converted to a Parquet FilterPredicate.
     * For AND, partial pushdown is safe (at least one side convertible).
     * For OR and NOT, all children must be convertible.
     * <p>
     * Structural convertibility for an expression that is already column-typed on every
     * convertible mixed leaf (see {@link PushdownLiteralConversion#rewrite}). Callers that hold
     * a raw plan expression must rewrite first.
     */
    static boolean canConvert(Expression expr) {
        return canConvert(expr, TYPE_SUPPORTED);
    }

    /** True if {@code expr} was already admissible before {@link DataType#IP} support. */
    static boolean canConvertWithoutIp(Expression expr) {
        return canConvert(expr, dt -> dt != DataType.IP && TYPE_SUPPORTED.test(dt));
    }

    /** True when {@code expr} is structurally a bare {@code CIDR_MATCH} or {@code NOT(CIDR_MATCH)}. */
    static boolean isRootCidrStructure(Expression expr) {
        return (expr instanceof Not not ? not.field() : expr) instanceof CIDRMatch;
    }

    /** True when {@code expr} is a root {@code CIDR_MATCH} or {@code NOT(CIDR_MATCH)} with valid intervals. */
    static boolean isRootCidr(Expression expr) {
        Expression inner = expr instanceof Not not ? not.field() : expr;
        return inner instanceof CIDRMatch cm && ParquetPushedExpressions.parseCidrIntervals(cm) != null;
    }

    private static boolean canConvert(Expression expr, Predicate<DataType> typeSupported) {
        return canConvert(expr, typeSupported, true);
    }

    private static boolean canConvert(Expression expr, Predicate<DataType> typeSupported, boolean atRoot) {
        if (PushdownPredicates.allPushdownLiteralsAgree(expr) == false) {
            return false;
        }
        // CIDR_MATCH is pushed only at a conjunct root (bare or direct NOT) so nested CIDR leaves
        // inside compounds stay RECHECK without pulling extra columns into earlier cast stages.
        if (atRoot && isRootCidr(expr)) {
            return typeSupported.test(DataType.IP);
        }
        if (expr instanceof EsqlBinaryComparison bc) {
            if (PushdownPredicates.isComparison(bc, typeSupported) == false) {
                return false;
            }
            // SQL null comparisons are always UNKNOWN — only IsNull/IsNotNull handle nulls
            if (bc.right().foldable() && literalValueOf(bc.right()) == null) {
                return false;
            }
            // BooleanColumn doesn't implement SupportsLtGt — only eq/notEq are valid
            if (bc.left() instanceof NamedExpression ne && ne.dataType() == DataType.BOOLEAN) {
                return bc instanceof Equals || bc instanceof NotEquals;
            }
            return true;
        }
        if (expr instanceof In inExpr) {
            return PushdownPredicates.isIn(inExpr, typeSupported);
        }
        if (expr instanceof IsNull isNull) {
            return PushdownPredicates.isIsNull(isNull, typeSupported);
        }
        if (expr instanceof IsNotNull isNotNull) {
            return PushdownPredicates.isIsNotNull(isNotNull, typeSupported);
        }
        if (expr instanceof Range range) {
            if (declinesRange(range.value())) {
                return false;
            }
            return PushdownPredicates.isRange(range, typeSupported);
        }
        // The multivalue comparison functions are any-value existentials, so each carries the same statistics bound as
        // its scalar sibling and pushes as RECHECK. isFullyEvaluable rejects mv_* forms, so canPush answers
        // RECHECK and the exact predicate stays in the retained FilterExec.
        if (expr instanceof MvContains mvContains) {
            return PushdownPredicates.isMvContains(mvContains, typeSupported);
        }
        if (expr instanceof MvIntersects mvIntersects) {
            return PushdownPredicates.isMvIntersects(mvIntersects, typeSupported);
        }
        if (expr instanceof MvInRange mvInRange) {
            if (declinesRange(mvInRange.field())) {
                return false;
            }
            return PushdownPredicates.isMvInRange(mvInRange, typeSupported);
        }
        if (expr instanceof MvCompare mvCompare) {
            if (declinesOrderedBoolean(mvCompare.field())) {
                return false;
            }
            return PushdownPredicates.isMvCompare(mvCompare, typeSupported);
        }
        if (expr instanceof And and) {
            return canConvert(and.left(), typeSupported, false) || canConvert(and.right(), typeSupported, false);
        }
        if (expr instanceof Or or) {
            return canConvert(or.left(), typeSupported, false) && canConvert(or.right(), typeSupported, false);
        }
        if (expr instanceof Not not) {
            return canConvert(not.field(), typeSupported, false);
        }
        if (expr instanceof StartsWith sw) {
            return PushdownPredicates.isStartsWith(sw, dt -> dt == DataType.KEYWORD) && literalValueOf(sw.prefix()) != null;
        }
        if (expr instanceof EndsWith ew) {
            return PushdownPredicates.isEndsWith(ew, dt -> dt == DataType.KEYWORD) && literalValueOf(ew.suffix()) != null;
        }
        if (expr instanceof Contains c) {
            return PushdownPredicates.isContains(c, dt -> dt == DataType.KEYWORD) && literalValueOf(c.substr()) != null;
        }
        if (expr instanceof WildcardLike wl) {
            // Parquet has no native LIKE support; this pushdown evaluates the pattern during late
            // materialization (see ParquetPushedExpressions#evaluateWildcardLike) so the reader can
            // skip decoding projection columns for non-matching rows. Only KEYWORD-typed fields with
            // a non-null pattern qualify; the dictionary short-circuit collapses the per-row automaton
            // run to one run per dictionary entry. The wl.pattern() != null check is structurally
            // unreachable today (WildcardLike's constructor takes a non-null WildcardPattern), but is
            // kept as a cheap boundary guard so an upstream regression cannot turn into an NPE in the
            // per-batch evaluator. Mirrors the prefix() != null guard on StartsWith above.
            // Virtual columns (e.g. {@code _file.*}) live outside the parquet schema and the late-mat
            // evaluator has no column block to walk for them, so accepting them as YES would drop
            // the post-source FilterExec without ever actually evaluating the pattern - silently
            // returning all rows (see github.com/elastic/elasticsearch/issues/149393).
            return wl.field() instanceof NamedExpression ne
                && PushdownPredicates.isVirtualColumn(ne) == false
                && ne.dataType() == DataType.KEYWORD
                && wl.pattern() != null;
        }
        return false;
    }

    /** BooleanColumn implements SupportsEqNotEq but not SupportsLtGt, so an ordered bound on it cannot be built. */
    private static boolean declinesOrderedBoolean(Expression field) {
        return field instanceof NamedExpression ne && ne.dataType() == DataType.BOOLEAN;
    }

    /**
     * Range / mv_in_range decline BOOLEAN (BooleanColumn has no SupportsLtGt) and IP (late-mat
     * {@code evaluateRange} returns {@code null} for {@code BytesRefBlock}, so pushing would trigger
     * two-phase I/O without skipping any projection pages).
     */
    private static boolean declinesRange(Expression field) {
        return field instanceof NamedExpression ne && (ne.dataType() == DataType.BOOLEAN || ne.dataType() == DataType.IP);
    }
}
