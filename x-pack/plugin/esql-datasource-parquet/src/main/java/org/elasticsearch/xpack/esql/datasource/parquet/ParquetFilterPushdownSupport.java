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
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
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
 * (see {@link ParquetPushedExpressions#evaluateFilter}) is two-valued — nulls and unknowns map
 * to bit {@code 0}, which is correct for the predicate itself but not for a wrapping {@code Not}.
 * <p>
 * {@link WildcardLike} (and {@code Not(WildcardLike)}, and conjunctions thereof) are exceptions:
 * they push as {@link Pushability#YES} so {@code FilterExec} can be dropped entirely. The late-mat
 * evaluator handles {@code NOT (col LIKE p)} with three-valued logic by AND-ing out nulls before
 * negation (see {@link ParquetPushedExpressions#evaluateNot}'s {@code Not(WildcardLike)}
 * special case), so removing the safety net does not change result semantics. The motivation: with
 * {@code RECHECK}, every surviving row pays the LIKE cost twice — once in the reader's late-mat
 * filter, once again in {@code FilterExec}. On large keyword scans (e.g. {@code URL LIKE
 * "*google*"} on the public hits dataset) this duplicate evaluation is the dominant CPU cost.
 */
public class ParquetFilterPushdownSupport implements FilterPushdownSupport {

    private static final Logger logger = LogManager.getLogger(ParquetFilterPushdownSupport.class);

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
        List<ParquetNestedQuery> nested = new ArrayList<>();
        List<Expression> pushed = new ArrayList<>();
        // Only RECHECK conjuncts need to remain in FilterExec; YES conjuncts are guaranteed
        // TVL-correct by the late-mat evaluator and can be dropped from the plan entirely
        // (see canPush for the per-expression rule and the class-level Javadoc for the
        // motivation: avoiding double LIKE evaluation on every surviving row).
        List<Expression> remainder = new ArrayList<>();
        for (Expression filter : filters) {
            ParquetNestedQuery.Translation translation = translateNested(filter);
            if (translation != null) {
                // Only an exact translation is taken: a recheck would leave it in a FilterExec that cannot evaluate it.
                if (translation.pushability() == Pushability.YES) {
                    nested.add(translation.filter());
                } else {
                    remainder.add(filter);
                }
                continue;
            }
            // Rewrite only the pushed side so late-mat / FilterPredicate see column-typed bounds.
            // Remainder keeps the original expression — FilterExec re-checks the user's predicate.
            Expression rewritten = PushdownLiteralConversion.rewrite(filter);
            Pushability p = pushabilityOfRewritten(rewritten);
            if (p == Pushability.YES) {
                pushed.add(rewritten);
            } else if (p == Pushability.RECHECK) {
                pushed.add(rewritten);
                remainder.add(filter);
            } else {
                remainder.add(filter);
            }
        }

        if (pushed.isEmpty() && nested.isEmpty()) {
            return PushdownResult.none(filters);
        }

        logger.debug(
            "Parquet filter pushdown: pushed {} of {} expressions ({} need re-check in FilterExec)",
            pushed.size(),
            filters.size(),
            remainder.size()
        );
        ParquetPushedExpressions pushedFilter = new ParquetPushedExpressions(pushed);
        // Kept out of the pushed expressions, which are re-translated per file and carry no element fields.
        return new PushdownResult(nested.isEmpty() ? pushedFilter : pushedFilter.withNestedQueries(nested), pushed, remainder);
    }

    @Override
    public Pushability canPush(Expression expr) {
        ParquetNestedQuery.Translation translation = translateNested(expr);
        if (translation != null) {
            return translation.pushability();
        }
        return pushabilityOfRewritten(PushdownLiteralConversion.rewrite(expr));
    }

    /**
     * The translation of a bare or negated {@code NESTED_ANY}, or {@code null} for any other expression. A body holding
     * another one is left alone: the reader runs one evaluator per element, and an inner predicate has no elements there.
     */
    private static ParquetNestedQuery.Translation translateNested(Expression expr) {
        Expression inner = expr instanceof Not not ? not.field() : expr;
        if (inner instanceof NestedPredicate predicate && predicate.body().anyMatch(NestedPredicate.class::isInstance) == false) {
            return ParquetNestedQuery.translate(predicate, expr instanceof Not);
        }
        return null;
    }

    /** Pushability for an expression that has already been through {@link PushdownLiteralConversion#rewrite}. */
    private static Pushability pushabilityOfRewritten(Expression expr) {
        if (canConvert(expr) == false) {
            return Pushability.NO;
        }
        if (isFullyEvaluable(expr) == false) {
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
     * nulls to bit {@code 0}. The LIKE-family — {@link WildcardLike}, {@link StartsWith},
     * {@code EndsWith}, {@code Contains} — satisfies this on the positive side and is also
     * routed through a TVL-aware {@code Not} branch in
     * {@link ParquetPushedExpressions#evaluateNot} that AND-s out the null mask before
     * negating, so both bare and negated forms are YES.
     *
     * <p>{@code Not(EsqlBinaryComparison)}, {@code Not(In)}, and {@code Not(Range)} on a single
     * column are now also TVL-correct: {@code valueColumnBlockForNot} extracts the column block
     * so that {@code tvlNegate} can AND-out null/MV positions before negating, exactly as the
     * LIKE-family does. These predicates could therefore be promoted to {@link Pushability#YES}
     * (dropping the double-evaluation RECHECK cost), but that promotion is left as a follow-up.
     * {@code IsNull}/{@code IsNotNull} and {@code Not(And(...))} stay {@link Pushability#RECHECK}:
     * the null/MV gate can't be derived from a single column block for those forms, and
     * {@code Not(And)} De Morgan-expands to an {@code Or} of Nots, inheriting OR's hazard that
     * an unevaluable arm at runtime (e.g. {@code Range} over keyword) yields all-survive.
     *
     * <p>{@code AND} of YES-eligible predicates is YES (a {@code 0} on either side blocks the
     * row regardless of provenance). {@code OR} is excluded: {@code evaluateExpression}'s
     * {@code Or} branch returns {@code null} ("all rows survive") when an arm is unevaluable,
     * which is fine under RECHECK but unsafe under YES. Do not promote {@code Not(And)} to YES
     * because De Morgan is exact when both arms evaluate; the unevaluable-arm case is not.
     */
    static boolean isFullyEvaluable(Expression expr) {
        if (isLikeFamily(expr)) {
            return true;
        }
        if (expr instanceof Not not) {
            // LIKE-family is TVL-correct in evaluateNot. Comparisons use valueColumnBlockForNot
            // + tvlNegate. Promoting those to YES is a follow-up TODO. Not(And) must stay
            // RECHECK: De Morgan inherits Or's unevaluable-arm hazard (see method javadoc).
            return isLikeFamily(not.field());
        }
        if (expr instanceof And and) {
            return isFullyEvaluable(and.left()) && isFullyEvaluable(and.right());
        }
        return false;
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
        // its scalar sibling and pushes as RECHECK. isFullyEvaluable accepts only the LIKE family, Not over it and And
        // of those, so it rejects these and canPush answers RECHECK. The exact predicate stays in the retained
        // FilterExec.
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
