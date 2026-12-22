/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.elasticsearch.common.network.CIDRUtils;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.BytesRefVectorBlock;
import org.elasticsearch.compute.data.ConstantDoubleVector;
import org.elasticsearch.compute.data.ConstantIntVector;
import org.elasticsearch.compute.data.ConstantLongVector;
import org.elasticsearch.compute.data.DirectBytesRefVector;
import org.elasticsearch.compute.data.DoubleArrayVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.DoubleVectorBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.IntVectorBlock;
import org.elasticsearch.compute.data.LongArrayVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.LongVectorBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.UninitializedArrays;
import org.elasticsearch.compute.data.Utf8Sanitizer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.ByteMatchers;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.pushdown.StringPrefixUtils;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.expression.function.scalar.ip.CIDRMatch;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCompare;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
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
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.expression.Foldables.literalValueOf;

/**
 * Holds validated ESQL filter expressions whose translation to Parquet {@link FilterPredicate}s
 * is deferred until read time when the per-file physical schema is available.
 * <p>
 * This two-level approach (validate at optimize time, translate at read time) follows Spark's
 * ParquetFilters design (SPARK-24716). It is necessary because DATETIME columns can have
 * different physical representations across Parquet files in the same glob:
 * <ul>
 *   <li>INT32 with DATE annotation (days since epoch)</li>
 *   <li>INT64 with TIMESTAMP_MILLIS/MICROS/NANOS annotation</li>
 *   <li>INT96 (deprecated, not pushable)</li>
 * </ul>
 * Using ESQL's epoch millis directly against non-millis statistics would cause incorrect
 * row group skipping — a correctness issue, not just suboptimal performance.
 */
final class ParquetPushedExpressions {

    private static final Logger logger = LogManager.getLogger(ParquetPushedExpressions.class);

    static final String MULTI_VALUE_WARNING = "single-value function encountered multi-value";
    private static final int MAX_EVALUATION_WARNINGS = 20;

    private static String multiValueWarningLocation(Source source) {
        if (source.viewName() == null) {
            return "Line " + source.lineNumber() + ":" + source.columnNumber() + ": ";
        }
        return "Line " + source.lineNumber() + ":" + source.columnNumber() + " (in view [" + source.viewName() + "]): ";
    }

    static String formatMultiValueWarningHeader(Source source) {
        return multiValueWarningLocation(source)
            + "evaluation of ["
            + source.text()
            + "] failed, treating result as null. Only first "
            + MAX_EVALUATION_WARNINGS
            + " failures recorded.";
    }

    static String formatMultiValueWarningDetail(Source source) {
        return multiValueWarningLocation(source) + IllegalArgumentException.class.getName() + ": " + MULTI_VALUE_WARNING;
    }

    static final long MILLIS_PER_DAY = Duration.ofDays(1).toMillis();

    private final List<Expression> expressions;
    private final Set<String> recheckMultivaluedColumns;
    /**
     * Cache of compiled {@link CompiledWildcard} forms per {@link WildcardLike} expression.
     * Building a {@link ByteRunAutomaton} from a wildcard pattern (in particular the determinize
     * step in {@link org.apache.lucene.util.automaton.Operations#determinize}) is non-trivial —
     * well into tens of microseconds for moderately complex patterns — and the same expression
     * instance is reused across every batch of every row group. {@link IdentityHashMap} is
     * intentional: ESQL shares expression nodes by reference, so identity is the correct equality.
     * The {@link CompiledWildcard#FAILED} sentinel marks expressions that could not be compiled
     * (e.g. too complex to determinize) so we do not retry on every batch.
     *
     * <p>Synchronized via the cache field as the lock object. The same
     * {@link ParquetPushedExpressions} instance is shared by every iterator created from a
     * {@link ParquetFormatReader}, and iterators for different files may run on different driver
     * threads. The lock is held only across the cache lookup and (on miss) the automaton build —
     * one build per pattern per query — so contention is negligible compared to the per-batch
     * automaton run, which executes outside the lock against the immutable {@link ByteRunAutomaton}.
     */
    private final IdentityHashMap<WildcardLike, CompiledWildcard> automatonCache = new IdentityHashMap<>();
    private static final IpIntervalSetPredicate INVALID_CIDR_PREDICATE = IpIntervalSetPredicate.empty();
    static final int MAX_NATIVE_CIDR_INTERVALS = 64;
    private static final byte[] IPV4_MAPPED_MIN = { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xFF, (byte) 0xFF, 0, 0, 0, 0 };
    private static final byte[] IPV4_MAPPED_MAX = {
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF };
    private final IdentityHashMap<CIDRMatch, IpIntervalSetPredicate> cidrIntervalCache = new IdentityHashMap<>();

    /**
     * Literal sets of the {@link In} and {@link MvIntersects} expressions, built once instead of on every batch. Keyed and
     * locked like {@link #automatonCache}, so it holds one entry per such expression of this instance. A file whose
     * filters are reminted gets its own instance, hence its own cache.
     */
    private final IdentityHashMap<Expression, InLiterals> inLiteralsCache = new IdentityHashMap<>();
    private final IdentityHashMap<Expression, Boolean> yesPushedCache = new IdentityHashMap<>();
    private int yesPushabilityComputations;

    private boolean isYesPushed(Expression expr) {
        synchronized (yesPushedCache) {
            Boolean cached = yesPushedCache.get(expr);
            if (cached != null) {
                return cached;
            }
            yesPushabilityComputations++;
            boolean yes = ParquetFilterPushdownSupport.pushabilityOfRewritten(
                expr,
                recheckMultivaluedColumns
            ) == FilterPushdownSupport.Pushability.YES;
            yesPushedCache.put(expr, yes);
            return yes;
        }
    }

    int yesPushabilityComputationsForTesting() {
        synchronized (yesPushedCache) {
            return yesPushabilityComputations;
        }
    }

    /**
     * Compiled form of a {@link WildcardLike}: the runnable matcher, a flag indicating that the
     * source automaton accepts every input, and optional UTF-8 affix slices mapped once from
     * {@link WildcardPattern#shape()}. The {@link #matchesAll} flag is computed against the
     * case-aware automaton (the same one passed to {@link ByteRunAutomaton}), so the fast path
     * in {@link #evaluateWildcardLike} is consistent with the runtime case-sensitivity setting
     * — it does not silently fall through to the per-row loop just because the pattern's
     * internal case-insensitive cache disagrees with the requested flag.
     *
     * <p>{@code matcher} is {@code null} when the pattern failed to determinize; the caller treats
     * that as "fall back to FilterExec" (return {@code null} from evaluateWildcardLike).
     *
     * <p>{@code shape} is non-null only for case-sensitive patterns that {@code shape()} classifies
     * as prefix/suffix/contains/affix. When present, {@link #evaluateWildcardLike} dispatches to
     * {@link ByteMatchers#affixContains} instead of the per-byte automaton: short JDK-intrinsified
     * affix equality checks reject the bulk of non-matching values cheaply, and the SIMD-backed
     * substring scan handles the literal middle. Byte-substring against UTF-8 is codepoint-correct
     * because UTF-8 is self-synchronizing on valid inputs (the KEYWORD contract).
     */
    private record CompiledWildcard(ByteRunAutomaton matcher, boolean matchesAll, @Nullable AffixBytes shape) {
        static final CompiledWildcard FAILED = new CompiledWildcard(null, false, null);
    }

    /**
     * UTF-8 slices for {@link ByteMatchers#affixContains}. Empty pattern segments are
     * {@code null} so the matcher skips them. Built once per compiled pattern.
     */
    private record AffixBytes(@Nullable BytesRef prefix, @Nullable BytesRef literal, @Nullable BytesRef suffix) {}

    /**
     * Map {@link WildcardPattern#shape()} onto UTF-8 affix slices. {@link WildcardPattern.Shape.General}
     * has no fast path. The case-insensitive gate stays in the caller.
     */
    @Nullable
    private static AffixBytes affixBytes(WildcardPattern.Shape shape) {
        return switch (shape) {
            case WildcardPattern.Shape.Prefix(String lit) -> new AffixBytes(emptyToNull(lit), null, null);
            case WildcardPattern.Shape.Suffix(String lit) -> new AffixBytes(null, null, emptyToNull(lit));
            case WildcardPattern.Shape.Contains(String lit) -> new AffixBytes(null, emptyToNull(lit), null);
            case WildcardPattern.Shape.Affix(String prefix, String middle, String suffix) -> new AffixBytes(
                emptyToNull(prefix),
                emptyToNull(middle),
                emptyToNull(suffix)
            );
            case WildcardPattern.Shape.General ignored -> null;
        };
    }

    @Nullable
    private static BytesRef emptyToNull(String s) {
        return s.isEmpty() ? null : new BytesRef(s);
    }

    /**
     * @param expressions already rewritten by
     *                    {@link org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion#rewrite}
     *                    at the {@link ParquetFilterPushdownSupport#pushFilters} entry point (or by tests)
     */
    ParquetPushedExpressions(List<Expression> expressions) {
        this(expressions, Set.of());
    }

    ParquetPushedExpressions(List<Expression> expressions, Set<String> recheckMultivaluedColumns) {
        this.expressions = expressions;
        this.recheckMultivaluedColumns = recheckMultivaluedColumns == null || recheckMultivaluedColumns.isEmpty()
            ? Set.of()
            : Set.copyOf(recheckMultivaluedColumns);
    }

    List<Expression> expressions() {
        return expressions;
    }

    /** Whether a conjunct was pushed as {@code YES}, so only this reader evaluates it ({@code FilterExec} no longer does). */
    boolean evaluatedOnlyHere() {
        return expressions.stream()
            .anyMatch(
                e -> ParquetFilterPushdownSupport.pushabilityOfRewritten(
                    e,
                    recheckMultivaluedColumns
                ) == FilterPushdownSupport.Pushability.YES
            );
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o instanceof ParquetPushedExpressions other) {
            return Objects.equals(expressions, other.expressions)
                && Objects.equals(recheckMultivaluedColumns, other.recheckMultivaluedColumns);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(expressions, recheckMultivaluedColumns);
    }

    @Override
    public String toString() {
        return "ParquetPushedExpressions[expressions=" + expressions + ", recheckMultivaluedColumns=" + recheckMultivaluedColumns + "]";
    }

    record TranslatedFilter(
        @Nullable FilterPredicate predicate,
        boolean allConjunctsExact,
        Set<ColumnPath> temporalBoundsColumns,
        Set<ColumnPath> nonNegativeLongColumns
    ) {}

    private record TranslatedExpr(@Nullable FilterPredicate predicate, boolean exact) {
        private static final TranslatedExpr NONE = new TranslatedExpr(null, false);
    }

    /**
     * Translates the held expressions to a combined Parquet {@link FilterPredicate} using
     * the actual file schema for type-correct value conversion.
     *
     * @param schema the Parquet file's MessageType schema (from footer metadata)
     * @return a combined FilterPredicate, or null if no expressions could be translated
     */
    FilterPredicate toFilterPredicate(MessageType schema) {
        return toTranslatedFilter(schema, Map.of()).predicate();
    }

    /**
     * @param declaredDateFormats physical-name-keyed declared date formats. A declared format makes a column's unit a
     *                            property of the DECLARATION rather than of the file, so the annotation alone no
     *                            longer says what unit the scan emits — and the row-group statistics these predicates
     *                            are compared against stay in the file's RAW unit. Without this the temporal arms
     *                            push a decoded-unit bound at raw stats and prune row groups the query matches.
     */
    FilterPredicate toFilterPredicate(MessageType schema, Map<String, String> declaredDateFormats) {
        return toTranslatedFilter(schema, declaredDateFormats).predicate();
    }

    @Nullable
    FilterPredicate toPruningFilterPredicate(
        MessageType schema,
        Map<String, String> declaredDateFormats,
        @Nullable Set<String> boundColumns,
        @Nullable Map<String, String[]> boundPhysicalPaths
    ) {
        return toTranslatedFilterInner(
            schema,
            declaredDateFormats == null ? Map.of() : declaredDateFormats,
            Set.of(),
            false,
            boundColumns,
            boundPhysicalPaths
        ).predicate();
    }

    /**
     * Translates the held expressions to a combined Parquet {@link FilterPredicate} and reports in
     * the same pass whether every conjunct translated with exact decoded-domain row semantics (no
     * dropped expressions, no dropped {@code AND} arms, and no looser pruning bounds or unmodeled
     * decode coercions). When {@code allConjunctsExact} is {@code true}:
     * <ul>
     *   <li>{@code temporalBoundsColumns} carries any decode-nullable temporal columns (such as
     *       {@code TIMESTAMP(MICROS)} read as {@code DATE_NANOS}) whose row-group bounds must be
     *       verified non-overflowing per row group before taking the trivially-passes shortcut.</li>
     *   <li>{@code nonNegativeLongColumns} carries any plain/signed {@code INT64} columns read as
     *       {@code UNSIGNED_LONG}, whose row-group minimum must be verified {@code >= 0} per row
     *       group before taking the trivially-passes shortcut.</li>
     * </ul>
     */
    TranslatedFilter toTranslatedFilter(MessageType schema, Map<String, String> declaredDateFormats) {
        return toTranslatedFilter(schema, declaredDateFormats, Set.of());
    }

    TranslatedFilter toTranslatedFilter(MessageType schema, Map<String, String> declaredDateFormats, Set<String> declaredTypeColumns) {
        return toTranslatedFilterInner(
            schema,
            declaredDateFormats == null ? Map.of() : declaredDateFormats,
            declaredTypeColumns == null ? Set.of() : declaredTypeColumns,
            true,
            null,
            null
        );
    }

    /**
     * The declared formats are THREADED, never stored on a MUTABLE field: this instance is shared by every iterator
     * created from one {@code ParquetFormatReader}, and iterators for different files may run on different driver
     * threads (the same reason {@code automatonCache} is lock-guarded). A per-translation mutable field would be a
     * race whose failure mode is precisely the bug this translation exists to prevent — a thread reading another
     * translation's map, missing the lookup, and pushing a raw-unit bound. (An immutable final field set once in
     * {@code withDeclaredDateFormats} would be race-free too; threading keeps the map off this object's identity.)
     */
    private TranslatedFilter toTranslatedFilterInner(
        MessageType schema,
        Map<String, String> formats,
        Set<String> declaredTypeColumns,
        boolean allowBinary,
        @Nullable Set<String> boundColumns,
        @Nullable Map<String, String[]> boundPhysicalPaths
    ) {
        if (expressions.isEmpty()) {
            return new TranslatedFilter(null, false, Set.of(), Set.of());
        }
        List<FilterPredicate> translated = new ArrayList<>();
        Set<ColumnPath> temporalBoundsColumns = new HashSet<>();
        Set<ColumnPath> nonNegativeLongColumns = new HashSet<>();
        boolean allExact = true;
        for (Expression expr : expressions) {
            if (ParquetFilterPushdownSupport.canConvert(expr) == false) {
                allExact = false;
                continue;
            }
            TranslatedExpr te = translateExpressionWithExactness(
                expr,
                schema,
                formats,
                declaredTypeColumns,
                false,
                allowBinary,
                boundColumns,
                boundPhysicalPaths,
                temporalBoundsColumns,
                nonNegativeLongColumns
            );
            if (te.predicate() != null) {
                translated.add(te.predicate());
            }
            allExact &= te.exact();
        }
        if (translated.isEmpty()) {
            return new TranslatedFilter(null, false, Set.of(), Set.of());
        }
        FilterPredicate combined = translated.get(0);
        for (int i = 1; i < translated.size(); i++) {
            combined = FilterApi.and(combined, translated.get(i));
        }
        return new TranslatedFilter(
            combined,
            allExact,
            allExact ? Set.copyOf(temporalBoundsColumns) : Set.of(),
            allExact ? Set.copyOf(nonNegativeLongColumns) : Set.of()
        );
    }

    private enum BinaryCheckMode {
        /** Null-only checks ({@code IS NULL}, {@code IS NOT NULL}), or non-binary predicates. */
        NONE,
        /**
         * Positive equality / membership / prefix ({@code EQ}, {@code IN}, {@code MV_CONTAINS},
         * {@code MV_INTERSECTS}, {@code STARTS_WITH}): exact when literals are well-formed UTF-8,
         * including {@code U+FFFD}, because raw bytes equal to a valid encoding decode unchanged.
         */
        POSITIVE_EXACT,
        /**
         * Negated equality / membership / prefix ({@code NOT_EQ}, {@code NOT(EQ)}, {@code NOT IN},
         * {@code NOT STARTS_WITH}): requires well-formed UTF-8 without {@code U+FFFD}, because
         * sanitization can map malformed bytes to {@code U+FFFD} and flip truth values.
         */
        NO_REPLACEMENT_CHAR,
        /**
         * Ordered comparisons ({@code GT}, {@code GTE}, {@code LT}, {@code LTE}, {@code Range},
         * inclusive {@code MV_GREATER}/{@code MV_LESS}, closed {@code MV_IN_RANGE}): exact when
         * every bound literal is pure ASCII, because sanitization preserves ASCII prefixes and maps
         * bytes {@code >= 0x80} to sequences starting with {@code >= 0xC2}.
         */
        ASCII_ONLY
    }

    private static boolean differsOnlyInLastByte(BytesRef prefix, @Nullable BytesRef upper) {
        if (upper == null || upper.length != prefix.length || prefix.length == 0) {
            return false;
        }
        int last = prefix.length - 1;
        return Arrays.equals(prefix.bytes, prefix.offset, prefix.offset + last, upper.bytes, upper.offset, upper.offset + last)
            && prefix.bytes[prefix.offset + last] != upper.bytes[upper.offset + last];
    }

    private static boolean containsNullLiteral(In in) {
        for (Expression item : in.list()) {
            if (item.foldable() && literalValueOf(item) == null) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsReplacementChar(@Nullable Object value) {
        if (value instanceof BytesRef bytesRef) {
            return bytesRef.utf8ToString().indexOf('\uFFFD') >= 0;
        }
        return value != null && value.toString().indexOf('\uFFFD') >= 0;
    }

    private static boolean isWellFormedBinaryLiteral(@Nullable Object value) {
        if (value instanceof BytesRef bytesRef) {
            return Utf8Sanitizer.isWellFormed(bytesRef.bytes, bytesRef.offset, bytesRef.length);
        }
        return value != null;
    }

    private static boolean isAsciiBinaryLiteral(@Nullable Object value) {
        if (value instanceof BytesRef bytesRef) {
            return Utf8Sanitizer.isAllAscii(bytesRef.bytes, bytesRef.offset, bytesRef.length);
        }
        if (value == null) {
            return false;
        }
        String s = value.toString();
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) >= 0x80) {
                return false;
            }
        }
        return true;
    }

    private static boolean isBinaryLiteralValid(Object val, BinaryCheckMode mode) {
        return switch (mode) {
            case NONE -> true;
            case POSITIVE_EXACT -> isWellFormedBinaryLiteral(val);
            case NO_REPLACEMENT_CHAR -> isWellFormedBinaryLiteral(val) && containsReplacementChar(val) == false;
            case ASCII_ONLY -> isAsciiBinaryLiteral(val);
        };
    }

    private static boolean binaryLiteralsExact(
        BinaryCheckMode mode,
        @Nullable Object literal1,
        @Nullable Object literal2,
        @Nullable List<?> literalList
    ) {
        if (mode == BinaryCheckMode.NONE) {
            return true;
        }
        if (literal1 != null && isBinaryLiteralValid(literal1, mode) == false) {
            return false;
        }
        if (literal2 != null && isBinaryLiteralValid(literal2, mode) == false) {
            return false;
        }
        if (literalList != null) {
            for (Object item : literalList) {
                Object val = item instanceof Expression e ? (e.foldable() ? literalValueOf(e) : null) : item;
                if (val != null && isBinaryLiteralValid(val, mode) == false) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Returns {@code true} when decoding {@code ne} in {@code schema} preserves the exact truth set
     * of a pushed {@link FilterPredicate}:
     * <ul>
     *   <li>No declared date format is applied (format parsing can fail or coerce).</li>
     *   <li>For temporal columns ({@code DATETIME} / {@code DATE_NANOS}), {@code INT64} columns follow
     *       {@link ParquetColumnDecoding#rawDecodeRelation}: total {@code Identity} and
     *       {@code ScaleDown} relations (including plain {@code INT64} or {@code TIMESTAMP(MICROS)}
     *       declared {@code date}) keep exactness; {@code ScaleUp} keeps exactness only for inferred
     *       {@code DATE_NANOS} value predicates with {@link ParquetColumnDecoding#hasTemporalStatEncoding}
     *       (recording the column in {@code temporalBoundsColumns} for per-row-group overflow checks),
     *       while {@code IS NOT NULL} declines; {@code INT32} requires matching inferred type with
     *       non-nulling decode.</li>
     *   <li>For {@code BINARY} value predicates on {@code KEYWORD}/{@code TEXT} columns (checked only
     *       for {@code BINARY}-backed string columns, never numeric/temporal {@code IN} lists):
     *       positive {@code EQ}, {@code IN}, {@code MV_CONTAINS}, {@code MV_INTERSECTS}, and
     *       {@code STARTS_WITH} stay exact for any well-formed UTF-8 literal (including {@code U+FFFD});
     *       negated {@code NOT_EQ}, {@code NOT(EQ)}, {@code NOT IN}, and {@code NOT STARTS_WITH}
     *       decline when a literal contains {@code U+FFFD}; ordered comparisons ({@code GT}, {@code GTE},
     *       {@code LT}, {@code LTE}, {@code Range}, inclusive {@code MV_GREATER}/{@code MV_LESS}, and
     *       closed {@code MV_IN_RANGE}) stay exact iff every literal is pure ASCII.</li>
     *   <li>For non-temporal columns, the decoded type agrees with the file's inferred type (allowing
     *       lossless {@code INTEGER -> LONG} widening, {@code KEYWORD <-> TEXT}, and plain/signed
     *       {@code INT64 -> UNSIGNED_LONG} when recorded in {@code nonNegativeLongColumns} for
     *       per-row-group {@code min >= 0} checks).</li>
     * </ul>
     */
    private static boolean exactDecodedDomain(
        NamedExpression ne,
        MessageType schema,
        Map<String, String> formats,
        Set<String> declaredTypeColumns,
        boolean valuePredicate,
        BinaryCheckMode binaryCheckMode,
        @Nullable Object binaryLiteral1,
        @Nullable Object binaryLiteral2,
        @Nullable List<?> binaryLiteralList,
        Set<ColumnPath> temporalBoundsColumns,
        Set<ColumnPath> nonNegativeLongColumns
    ) {
        if (formats.get(ne.name()) != null) {
            return false;
        }
        PrimitiveType ptype = resolveNestedPrimitive(schema, ne.name());
        if (ptype == null) {
            return false;
        }
        DataType declaredType = ne.dataType();
        DataType fileType = ParquetFormatReader.convertParquetTypeToEsql(ptype);
        boolean isDeclared = declaredTypeColumns.contains(ne.name());
        if (declaredType == DataType.DATETIME || declaredType == DataType.DATE_NANOS) {
            if (ptype.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.INT64) {
                DeclaredTypeCoercions.RawDecodeRelation relation = ParquetColumnDecoding.rawDecodeRelation(ptype, declaredType, null);
                if (relation instanceof DeclaredTypeCoercions.RawDecodeRelation.Identity
                    || relation instanceof DeclaredTypeCoercions.RawDecodeRelation.ScaleDown) {
                    return fileType == declaredType || isDeclared;
                }
                if (relation instanceof DeclaredTypeCoercions.RawDecodeRelation.ScaleUp) {
                    if (fileType == declaredType && valuePredicate && ParquetColumnDecoding.hasTemporalStatEncoding(ptype)) {
                        temporalBoundsColumns.add(ColumnPath.get(filterPath(schema, ne.name())));
                        return true;
                    }
                    return false;
                }
                return false;
            }
            if (fileType != declaredType) {
                return false;
            }
            return ParquetColumnDecoding.decodeCanNull(ptype, declaredType, null) == false;
        }
        if (fileType == DataType.INTEGER && declaredType == DataType.LONG) {
            return true;
        }
        if (isDeclared
            && fileType == DataType.LONG
            && declaredType == DataType.UNSIGNED_LONG
            && ptype.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.INT64) {
            nonNegativeLongColumns.add(ColumnPath.get(filterPath(schema, ne.name())));
            return true;
        }
        if ((fileType == DataType.KEYWORD || fileType == DataType.TEXT)
            && (declaredType == DataType.KEYWORD || declaredType == DataType.TEXT)) {
            if (valuePredicate
                && ptype.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY
                && binaryLiteralsExact(binaryCheckMode, binaryLiteral1, binaryLiteral2, binaryLiteralList) == false) {
                return false;
            }
            return true;
        }
        return fileType == declaredType;
    }

    /**
     * Returns {@code true} when {@code expr} translates to a Parquet {@link FilterPredicate}
     * with no silent-drop branch — i.e. the resulting predicate has the same matching set as
     * {@code expr} (modulo three-valued logic on nulls). Used by
     * {@link #translateExpressionWithExactness}'s {@code Not} branch to refuse pushing a negation
     * over an expression that would silently drop a sub-arm: negation flips a looser-than-truth
     * predicate into a STRICTER-than-truth one, which leaks rows during stats-based pruning.
     *
     * <p>Today this whitelist mirrors the leaf cases handled directly in
     * {@link #translateExpressionWithExactness} (no recursion into {@code And}/{@code Or}/{@code Not}).
     * That keeps the rule simple and obviously correct; it can be relaxed later (e.g. allow
     * {@code Not(And(translatable, translatable))}) once we have explicit test coverage for
     * the additional shapes.
     */
    private static boolean isExactlyTranslatable(Expression expr) {
        if (expr instanceof EsqlBinaryComparison bc && bc.left() instanceof NamedExpression && bc.right().foldable()) {
            return true;
        }
        if (expr instanceof In in && in.value() instanceof NamedExpression) {
            return true;
        }
        if (expr instanceof IsNull isNull && isNull.field() instanceof NamedExpression) {
            return true;
        }
        if (expr instanceof IsNotNull isNotNull && isNotNull.field() instanceof NamedExpression) {
            return true;
        }
        if (expr instanceof Range range && range.value() instanceof NamedExpression) {
            return true;
        }
        // StartsWith is a leaf (no child sub-expressions that could untranslatably drop); its
        // translation path produces a pure prefix-range FilterPredicate, so Not(StartsWith)
        // can safely push as FilterApi.not(range) for row-group/page pruning instead of relying
        // solely on the late-mat evaluator. EndsWith/Contains/WildcardLike are NOT exactly
        // translatable (they have no native FilterPredicate form at all).
        if (expr instanceof StartsWith sw && sw.singleValueField() instanceof NamedExpression && sw.prefix().foldable()) {
            return true;
        }
        return false;
    }

    /**
     * True when {@code expr} is a leaf comparison / {@code IN} / range against a DOUBLE column.
     * Those invert unsafely under {@code FilterApi.not}: Parquet min/max omit NaN, so
     * {@code NOT (d > 5)} rewritten as {@code d <= 5} can drop a {@code {6.0, NaN}} group.
     */
    private static boolean isDoubleColumnPredicate(Expression expr) {
        if (expr instanceof EsqlBinaryComparison bc && bc.left() instanceof NamedExpression ne) {
            return ne.dataType() == DataType.DOUBLE;
        }
        if (expr instanceof In in && in.value() instanceof NamedExpression ne) {
            return ne.dataType() == DataType.DOUBLE;
        }
        if (expr instanceof Range range && range.value() instanceof NamedExpression ne) {
            return ne.dataType() == DataType.DOUBLE;
        }
        return false;
    }

    private static boolean isBound(@Nullable Set<String> boundColumns, NamedExpression ne) {
        return boundColumns == null || boundColumns.contains(ne.name());
    }

    /** Defensive guard for unanalyzed/unit-test expressions where implicit casting has not run. */
    private static boolean isIncompatibleIpLiteral(DataType fieldType, Expression literal) {
        return fieldType == DataType.IP && literal.dataType() != DataType.IP;
    }

    private TranslatedExpr translateExpressionWithExactness(
        Expression expr,
        MessageType schema,
        Map<String, String> formats,
        Set<String> declaredTypeColumns,
        boolean underNot,
        boolean allowBinary,
        @Nullable Set<String> boundColumns,
        @Nullable Map<String, String[]> boundPhysicalPaths,
        Set<ColumnPath> temporalBoundsColumns,
        Set<ColumnPath> nonNegativeLongColumns
    ) {
        if (expr instanceof EsqlBinaryComparison bc && bc.left() instanceof NamedExpression ne && bc.right().foldable()) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            String name = ne.name();
            DataType dataType = ne.dataType();
            if (isIncompatibleIpLiteral(dataType, bc.right())) {
                return TranslatedExpr.NONE;
            }
            Object value = literalValueOf(bc.right());

            if (value == null) {
                return TranslatedExpr.NONE;
            }

            FilterPredicate fp = switch (bc) {
                case Equals ignored -> buildPredicate(
                    name,
                    dataType,
                    value,
                    PredicateOp.EQ,
                    schema,
                    formats,
                    allowBinary,
                    boundPhysicalPaths
                );
                case NotEquals ignored -> buildPredicate(
                    name,
                    dataType,
                    value,
                    PredicateOp.NOT_EQ,
                    schema,
                    formats,
                    allowBinary,
                    boundPhysicalPaths
                );
                case GreaterThan ignored -> buildPredicate(
                    name,
                    dataType,
                    value,
                    PredicateOp.GT,
                    schema,
                    formats,
                    allowBinary,
                    boundPhysicalPaths
                );
                case GreaterThanOrEqual ignored -> buildPredicate(
                    name,
                    dataType,
                    value,
                    PredicateOp.GTE,
                    schema,
                    formats,
                    allowBinary,
                    boundPhysicalPaths
                );
                case LessThan ignored -> buildPredicate(
                    name,
                    dataType,
                    value,
                    PredicateOp.LT,
                    schema,
                    formats,
                    allowBinary,
                    boundPhysicalPaths
                );
                case LessThanOrEqual ignored -> buildPredicate(
                    name,
                    dataType,
                    value,
                    PredicateOp.LTE,
                    schema,
                    formats,
                    allowBinary,
                    boundPhysicalPaths
                );
                default -> null;
            };
            BinaryCheckMode checkMode = switch (bc) {
                case Equals ignored -> underNot ? BinaryCheckMode.NO_REPLACEMENT_CHAR : BinaryCheckMode.POSITIVE_EXACT;
                case NotEquals ignored -> BinaryCheckMode.NO_REPLACEMENT_CHAR;
                default -> BinaryCheckMode.ASCII_ONLY;
            };
            boolean exact = fp != null
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    true,
                    checkMode,
                    value,
                    null,
                    null,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (expr instanceof In inExpr && inExpr.value() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            FilterPredicate fp = translateIn(
                ne.name(),
                ne.dataType(),
                inExpr.list(),
                schema,
                formats,
                allowBinary,
                boundPhysicalPaths,
                underNot
            );
            BinaryCheckMode checkMode = underNot ? BinaryCheckMode.NO_REPLACEMENT_CHAR : BinaryCheckMode.POSITIVE_EXACT;
            boolean exact = fp != null
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    true,
                    checkMode,
                    null,
                    null,
                    inExpr.list(),
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (expr instanceof IsNull isNull && isNull.field() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            FilterPredicate fp = buildPredicate(
                ne.name(),
                ne.dataType(),
                null,
                PredicateOp.EQ,
                schema,
                formats,
                allowBinary,
                boundPhysicalPaths
            );
            boolean exact = fp != null
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    false,
                    BinaryCheckMode.NONE,
                    null,
                    null,
                    null,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (expr instanceof IsNotNull isNotNull && isNotNull.field() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            FilterPredicate fp = buildPredicate(
                ne.name(),
                ne.dataType(),
                null,
                PredicateOp.NOT_EQ,
                schema,
                formats,
                allowBinary,
                boundPhysicalPaths
            );
            boolean exact = fp != null
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    false,
                    BinaryCheckMode.NONE,
                    null,
                    null,
                    null,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (expr instanceof Range range && range.value() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            FilterPredicate fp = translateRange(ne.name(), ne.dataType(), range, schema, formats, allowBinary, boundPhysicalPaths);
            boolean exact = fp != null
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    true,
                    BinaryCheckMode.ASCII_ONLY,
                    literalValueOf(range.lower()),
                    literalValueOf(range.upper()),
                    null,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        // ---- multivalue comparison functions -------------------------------------------------
        // STATISTICS path. Each bound here is the scalar sibling's, pushed inclusive where the form is one-sided or
        // ranged: a superset prunes fewer units and never drops a matching one, and nothing negates it, because
        // isExactlyTranslatable lists no mv_ form. The row evaluator reads the same forms exactly instead — see
        // evaluateExpression. All are collected by collectColumnNames, which also drives the dictionary and bloom
        // pre-warm.
        if (expr instanceof MvContains mvContains && mvContains.left() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            if (isIncompatibleIpLiteral(ne.dataType(), mvContains.right())) {
                return TranslatedExpr.NONE;
            }
            Object value = scalarBoundOf(mvContains.right());
            if (value == null || value instanceof List) {
                return TranslatedExpr.NONE; // a list-valued mv_contains is "contains all of these" — not the equality bound
            }
            // resolveNestedPrimitive inside buildPredicate rejects repeated/list columns, so on a flat
            // non-null column scalar equality matches mv_contains identically.
            FilterPredicate fp = buildPredicate(
                ne.name(),
                ne.dataType(),
                value,
                PredicateOp.EQ,
                schema,
                formats,
                allowBinary,
                boundPhysicalPaths
            );
            boolean exact = fp != null
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    true,
                    BinaryCheckMode.POSITIVE_EXACT,
                    value,
                    null,
                    null,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (expr instanceof MvIntersects mvIntersects && mvIntersects.left() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            if (isIncompatibleIpLiteral(ne.dataType(), mvIntersects.right())) {
                return TranslatedExpr.NONE;
            }
            // The value set arrives as ONE list-valued Literal, unlike In, which carries a list of literals.
            Object value = literalValueOrNull(mvIntersects.right());
            List<Object> rawValues = new ArrayList<>();
            if (value instanceof List<?> values) {
                for (Object v : values) {
                    if (v != null) {
                        rawValues.add(v);
                    }
                }
            } else if (value != null) {
                rawValues.add(value);
            }
            if (rawValues.isEmpty()) {
                return TranslatedExpr.NONE;
            }
            FilterPredicate fp = translateRawIn(
                ne.name(),
                ne.dataType(),
                rawValues,
                schema,
                formats,
                allowBinary,
                boundPhysicalPaths,
                false
            );
            boolean exact = fp != null
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    true,
                    BinaryCheckMode.POSITIVE_EXACT,
                    null,
                    null,
                    rawValues,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (expr instanceof MvInRange mvInRange && mvInRange.field() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            if (ne.dataType() == DataType.IP) {
                return TranslatedExpr.NONE;
            }
            // Both bounds pushed INCLUSIVE regardless of the include_lower / include_upper options: a closed interval
            // is a superset of a half-open one, so it prunes strictly fewer units and never drops a matching row,
            // and the retained FilterExec computes the exact answer.
            Object lower = scalarBoundOf(mvInRange.lower());
            Object upper = scalarBoundOf(mvInRange.upper());
            if (lower == null || upper == null) {
                return TranslatedExpr.NONE;
            }
            FilterPredicate lowerBound = buildPredicate(
                ne.name(),
                ne.dataType(),
                lower,
                PredicateOp.GTE,
                schema,
                formats,
                allowBinary,
                boundPhysicalPaths
            );
            FilterPredicate upperBound = buildPredicate(
                ne.name(),
                ne.dataType(),
                upper,
                PredicateOp.LTE,
                schema,
                formats,
                allowBinary,
                boundPhysicalPaths
            );
            // Mirrors translateRange: if either bound declines, the whole range declines.
            if (lowerBound != null && upperBound != null) {
                boolean exact = mvInRange.includeLower()
                    && mvInRange.includeUpper()
                    && exactDecodedDomain(
                        ne,
                        schema,
                        formats,
                        declaredTypeColumns,
                        true,
                        BinaryCheckMode.ASCII_ONLY,
                        lower,
                        upper,
                        null,
                        temporalBoundsColumns,
                        nonNegativeLongColumns
                    );
                return new TranslatedExpr(FilterApi.and(lowerBound, upperBound), exact);
            }
            return TranslatedExpr.NONE;
        }
        if (expr instanceof MvGreater mvGreater && mvGreater.field() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            if (isIncompatibleIpLiteral(ne.dataType(), mvGreater.bound())) {
                return TranslatedExpr.NONE;
            }
            Object bound = scalarBoundOf(mvGreater.bound());
            FilterPredicate fp = bound == null
                ? null
                : buildPredicate(ne.name(), ne.dataType(), bound, PredicateOp.GTE, schema, formats, allowBinary, boundPhysicalPaths);
            boolean exact = fp != null
                && mvGreater.includeBound()
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    true,
                    BinaryCheckMode.ASCII_ONLY,
                    bound,
                    null,
                    null,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (expr instanceof MvLess mvLess && mvLess.field() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            if (isIncompatibleIpLiteral(ne.dataType(), mvLess.bound())) {
                return TranslatedExpr.NONE;
            }
            Object bound = scalarBoundOf(mvLess.bound());
            FilterPredicate fp = bound == null
                ? null
                : buildPredicate(ne.name(), ne.dataType(), bound, PredicateOp.LTE, schema, formats, allowBinary, boundPhysicalPaths);
            boolean exact = fp != null
                && mvLess.includeBound()
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    true,
                    BinaryCheckMode.ASCII_ONLY,
                    bound,
                    null,
                    null,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (expr instanceof And and) {
            // For AND, dropping an arm produces a LOOSER predicate (one that admits at least
            // as many rows). That is safe for stats pruning and RowRanges (where downstream
            // FilterExec re-checks), though NOT for the trivially-passes shortcut, which is
            // gated by allConjunctsExact.
            TranslatedExpr left = translateExpressionWithExactness(
                and.left(),
                schema,
                formats,
                declaredTypeColumns,
                underNot,
                allowBinary,
                boundColumns,
                boundPhysicalPaths,
                temporalBoundsColumns,
                nonNegativeLongColumns
            );
            TranslatedExpr right = translateExpressionWithExactness(
                and.right(),
                schema,
                formats,
                declaredTypeColumns,
                underNot,
                allowBinary,
                boundColumns,
                boundPhysicalPaths,
                temporalBoundsColumns,
                nonNegativeLongColumns
            );
            if (left.predicate() != null && right.predicate() != null) {
                return new TranslatedExpr(FilterApi.and(left.predicate(), right.predicate()), left.exact() && right.exact());
            }
            FilterPredicate kept = left.predicate() != null ? left.predicate() : right.predicate();
            return new TranslatedExpr(kept, false);
        }
        if (expr instanceof Or or) {
            // For OR, BOTH arms must translate or the predicate is unsafe. Dropping one OR
            // arm yields a STRICTER predicate (the surviving arm alone), which would prune
            // rows the original would have matched via the dropped arm. Return null so the
            // shortcut/RowRanges path skips this expression entirely.
            TranslatedExpr left = translateExpressionWithExactness(
                or.left(),
                schema,
                formats,
                declaredTypeColumns,
                underNot,
                allowBinary,
                boundColumns,
                boundPhysicalPaths,
                temporalBoundsColumns,
                nonNegativeLongColumns
            );
            TranslatedExpr right = translateExpressionWithExactness(
                or.right(),
                schema,
                formats,
                declaredTypeColumns,
                underNot,
                allowBinary,
                boundColumns,
                boundPhysicalPaths,
                temporalBoundsColumns,
                nonNegativeLongColumns
            );
            if (left.predicate() != null && right.predicate() != null) {
                return new TranslatedExpr(FilterApi.or(left.predicate(), right.predicate()), left.exact() && right.exact());
            }
            return TranslatedExpr.NONE;
        }
        if (expr instanceof Not not) {
            // Negation flips the looser/stricter polarity of any silent drop in the inner
            // expression: an inner AND that silently dropped an untranslatable arm produces a
            // looser inner predicate; NOT of looser is STRICTER, which prunes rows the
            // original would have matched (e.g. NOT(AND(LIKE, id<N)) becomes NOT(id<N), which
            // wrongly drops rows where LIKE doesn't match and id<N). To stay safe we require
            // the inner translation to be EXACT — i.e. it must contain no untranslatable
            // sub-expression at all. Practically this means the inner must be a leaf
            // comparator/range/equality that the translator handles directly. Anything more
            // complex returns null so the predicate is not pushed, leaving the row to the
            // late-mat evaluator (which evaluates the original ESQL expression, including
            // the conjuncts under the inner AND, with TVL-correct semantics).
            //
            // DO NOT REMOVE the isExactlyTranslatable guard — without it, NOT over a
            // silent-drop AND produces a stricter-than-truth predicate that silently loses
            // rows during stats-based row-group / page pruning. There is no FilterExec safety
            // net at the row-group/page level (FilterExec runs per-row on what survives).
            // Regression tests live in {@code ParquetReaderFilterDifferentialTests} (see the
            // randomized {@code NOT(AND(LIKE, ...))} cases that surfaced this bug).
            if (isExactlyTranslatable(not.field()) == false) {
                return TranslatedExpr.NONE;
            }
            if (not.field() instanceof IsNotNull isNotNull) {
                // NOT (x IS NOT NULL) inverts FilterApi.notEq(null) into FilterApi.eq(null),
                // bypassing buildDatetimePredicate / nullPredicateOrDecline's decodeCanNull gate.
                // Translate as IsNull so the decodeCanNull gate applies symmetrically.
                return translateExpressionWithExactness(
                    new IsNull(not.source(), isNotNull.field()),
                    schema,
                    formats,
                    declaredTypeColumns,
                    underNot,
                    allowBinary,
                    boundColumns,
                    boundPhysicalPaths,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            }
            // parquet-java inverts FilterApi.not via LogicalInverseRewriter. For DOUBLE,
            // inversion of eq/gt/range/in becomes notEq/lte/... which can drop a
            // {finite, NaN} group because Parquet min/max omit NaN. IEEE NaN
            // comparisons are all false, so NOT (d > 5) must keep NaN rows.
            if (isDoubleColumnPredicate(not.field())) {
                return TranslatedExpr.NONE;
            }
            TranslatedExpr inner = translateExpressionWithExactness(
                not.field(),
                schema,
                formats,
                declaredTypeColumns,
                true,
                allowBinary,
                boundColumns,
                boundPhysicalPaths,
                temporalBoundsColumns,
                nonNegativeLongColumns
            );
            if (inner.predicate() == null) {
                return TranslatedExpr.NONE;
            }
            boolean exact = inner.exact() && (not.field() instanceof In in && containsNullLiteral(in)) == false;
            return new TranslatedExpr(FilterApi.not(inner.predicate()), exact);
        }
        if (allowBinary && expr instanceof StartsWith sw && sw.singleValueField() instanceof NamedExpression ne && sw.prefix().foldable()) {
            if (isBound(boundColumns, ne) == false) {
                return TranslatedExpr.NONE;
            }
            Object prefixValue = literalValueOf(sw.prefix());
            if (prefixValue == null) {
                return TranslatedExpr.NONE;
            }
            BytesRef prefix = (BytesRef) prefixValue;
            if (binaryStatsHoldKeyword(schema, ne.name()) == false) {
                return TranslatedExpr.NONE; // declared keyword over a non-string physical: decline, let FilterExec re-apply
            }
            var col = binaryColumn(schema, ne.name());
            FilterPredicate lower = FilterApi.gtEq(col, toBinary(prefix));
            BytesRef upper = StringPrefixUtils.nextPrefixUpperBound(prefix);
            FilterPredicate fp = upper != null ? FilterApi.and(lower, FilterApi.lt(col, toBinary(upper))) : lower;
            // Positive STARTS_WITH is exact only when [prefix, upper) admits strictly raw byte strings
            // starting with prefix. When nextPrefixUpperBound returns null (trailing U+10FFFF) or
            // changes length/earlier bytes (e.g. "\x7F" -> C2 80, "¿" C2 BF -> C3 80), malformed
            // byte sequences inside [prefix, upper) sanitize to U+FFFD and fail startsWith; decline
            // exactness so FilterExec re-checks.
            BinaryCheckMode checkMode = underNot ? BinaryCheckMode.NO_REPLACEMENT_CHAR : BinaryCheckMode.POSITIVE_EXACT;
            boolean exact = (underNot || differsOnlyInLastByte(prefix, upper))
                && exactDecodedDomain(
                    ne,
                    schema,
                    formats,
                    declaredTypeColumns,
                    true,
                    checkMode,
                    prefix,
                    null,
                    null,
                    temporalBoundsColumns,
                    nonNegativeLongColumns
                );
            return new TranslatedExpr(fp, exact);
        }
        if (underNot == false && expr instanceof CIDRMatch cm && cm.ipField() instanceof NamedExpression ne) {
            if (isBound(boundColumns, ne) == false || ne.dataType() != DataType.IP) {
                return TranslatedExpr.NONE;
            }
            ResolvedLeaf resolved = resolvePushableLeaf(schema, ne.name(), DataType.IP, formats, allowBinary, boundPhysicalPaths);
            if (resolved == null) {
                return TranslatedExpr.NONE;
            }
            if (isNumericIpLeaf(resolved.type())) {
                FilterPredicate fp = buildNumericCidrPredicate(ne.name(), resolved.type(), schema, cm);
                return fp != null ? new TranslatedExpr(fp, false) : TranslatedExpr.NONE;
            }
            if (allowBinary == false) {
                return TranslatedExpr.NONE;
            }
            ParquetColumnDecoding.IpDecode ipDecode = ParquetColumnDecoding.ipDecodeFor(resolved.type());
            if (ipDecode == ParquetColumnDecoding.IpDecode.STRING_CAST) {
                if (isStringBackedIpLeaf(resolved.type()) == false) {
                    return TranslatedExpr.NONE;
                }
                IpIntervalSetPredicate udp = cachedCidrPredicate(cm);
                if (udp == null) {
                    return TranslatedExpr.NONE;
                }
                return new TranslatedExpr(FilterApi.userDefined(binaryColumn(schema, ne.name()), udp), false);
            }
            FilterPredicate fp = buildRawBinaryCidrPredicate(ne.name(), cm, ipDecode, schema);
            return fp == null ? TranslatedExpr.NONE : new TranslatedExpr(fp, false);
        }
        // WildcardLike has no native Parquet FilterPredicate translation: Parquet only supports
        // ordered comparisons, equality, and IN. The pattern is evaluated during late materialization
        // by evaluateWildcardLike. A future enhancement could derive a prefix range from
        // WildcardPattern#extractPrefix to enable row-group skipping for patterns like "https*google*".
        return TranslatedExpr.NONE;
    }

    // -----------------------------------------------------------------------------------
    // Predicate building — type dispatch happens once, operations are applied generically
    // -----------------------------------------------------------------------------------

    enum PredicateOp {
        EQ,
        NOT_EQ,
        GT,
        GTE,
        LT,
        LTE;

        boolean isOrdered() {
            return this == GT || this == GTE || this == LT || this == LTE;
        }
    }

    private FilterPredicate buildPredicate(
        String columnName,
        DataType dataType,
        Object value,
        PredicateOp op,
        MessageType schema,
        Map<String, String> formats,
        boolean allowBinary,
        @Nullable Map<String, String[]> boundPhysicalPaths
    ) {
        if (value == null && op.isOrdered()) {
            return null;
        }
        // IS NULL / IS NOT NULL (null-valued EQ/NOT_EQ) over a list must decline: a 3-level LIST
        // attribute is a group (resolver returns null); a 2-level repeated leaf is a primitive that
        // parquet-mr still rejects (maxRepLevel > 0). resolvePushableLeaf covers both.
        // FilterExec's MV-safe evaluator answers instead of a false footer null_count.
        ResolvedLeaf resolved = resolvePushableLeaf(schema, columnName, dataType, formats, allowBinary, boundPhysicalPaths);
        if (resolved == null) {
            return null;
        }
        return switch (dataType) {
            case INTEGER -> buildIntPredicate(columnName, value, op, schema);
            case LONG -> buildLongPredicate(columnName, value, op, schema);
            case UNSIGNED_LONG -> buildUnsignedLongPredicate(columnName, value, op, schema);
            case DOUBLE -> {
                if (isPhysicalDouble(schema, columnName) == false) {
                    yield null;
                }
                Double boxed = value != null ? ((Number) value).doubleValue() : null;
                // parquet-java statistics/dictionary/bloom filters order doubles with Double.compare
                // (signed zeros unequal, NaN greatest). ES|QL uses IEEE operators. A ±0.0 or NaN
                // literal can drop a matching row group. NotEq of a finite literal can drop a
                // {literal, NaN} group because Parquet min/max omit NaN. Leave those to late-mat.
                // IS NOT NULL (boxed == null && NOT_EQ) is still pushed: null_count is IEEE-safe.
                if (boxed != null && (op == PredicateOp.NOT_EQ || parquetDoubleStatsDisagreeWithIeee(boxed))) {
                    yield null;
                }
                yield orderedPredicate(doubleColumn(schema, columnName), boxed, op);
            }
            // IS NULL / IS NOT NULL (value == null) only reads the null count, so the leaf's annotation is irrelevant.
            case KEYWORD -> (allowBinary
                && (value == null
                    ? physicalPrimitiveIs(schema, columnName, PrimitiveType.PrimitiveTypeName.BINARY)
                    : binaryStatsHoldKeyword(schema, columnName)))
                        ? orderedPredicate(binaryColumn(schema, columnName), value != null ? toBinary(value) : null, op)
                        : null;
            case BOOLEAN -> {
                if (physicalPrimitiveIs(schema, columnName, PrimitiveType.PrimitiveTypeName.BOOLEAN) == false) {
                    yield null;
                }
                var col = booleanColumn(schema, columnName);
                Boolean v = value != null ? (Boolean) value : null;
                yield switch (op) {
                    case EQ -> FilterApi.eq(col, v);
                    case NOT_EQ -> FilterApi.notEq(col, v);
                    default -> null;
                };
            }
            case DATETIME -> buildDatetimePredicate(columnName, value, op, schema, formats);
            case DATE_NANOS -> buildDateNanosPredicate(columnName, value, op, schema, formats);
            case IP -> buildIpPredicate(columnName, value, op, resolved.type(), schema, allowBinary);
            default -> null;
        };
    }

    /**
     * Single source of truth for whether a resolved physical leaf stores string-encoded IP text
     * compatible with {@link IpIntervalSetPredicate} (excludes {@code FIXED_LEN_BYTE_ARRAY},
     * {@code UUID}, {@code DECIMAL}, {@code BSON}, {@code FLOAT16}, {@code INTERVAL}, etc.).
     */
    static boolean isStringBackedIpLeaf(PrimitiveType ptype) {
        if (ptype.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.BINARY) {
            return false;
        }
        LogicalTypeAnnotation logical = ptype.getLogicalTypeAnnotation();
        return logical == null
            || logical instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation
            || logical instanceof LogicalTypeAnnotation.EnumLogicalTypeAnnotation
            || logical instanceof LogicalTypeAnnotation.JsonLogicalTypeAnnotation;
    }

    private static boolean isUnsignedInt32IpLeaf(PrimitiveType ptype) {
        return ptype.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.INT32 && ParquetColumnDecoding.isUnsignedInt32(ptype);
    }

    private static boolean isInt64IpLeaf(PrimitiveType ptype) {
        if (ptype.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT64) {
            return false;
        }
        LogicalTypeAnnotation logical = ptype.getLogicalTypeAnnotation();
        return logical == null
            || (logical instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation il && il.isSigned() && il.getBitWidth() == 64);
    }

    private static boolean isNumericIpLeaf(PrimitiveType ptype) {
        return isUnsignedInt32IpLeaf(ptype) || isInt64IpLeaf(ptype);
    }

    /**
     * Extracts the unsigned 32-bit IPv4 value in {@code [0, 0xFFFFFFFFL]} from a 16-byte
     * IPv4-mapped IPv6 address ({@code ::ffff:a.b.c.d}), or {@code -1L} for non-IPv4 addresses.
     */
    static long extractIpv4Long(@Nullable byte[] ip16) {
        if (ip16 == null || ip16.length != 16) {
            return -1L;
        }
        for (int i = 0; i < 10; i++) {
            if (ip16[i] != 0) {
                return -1L;
            }
        }
        if (ip16[10] != (byte) 0xFF || ip16[11] != (byte) 0xFF) {
            return -1L;
        }
        return ((ip16[12] & 0xFFL) << 24) | ((ip16[13] & 0xFFL) << 16) | ((ip16[14] & 0xFFL) << 8) | (ip16[15] & 0xFFL);
    }

    @Nullable
    private static ResolvedLeaf resolvePushableLeaf(
        MessageType schema,
        String columnName,
        DataType dataType,
        Map<String, String> formats,
        boolean allowBinary,
        @Nullable Map<String, String[]> boundPhysicalPaths
    ) {
        boolean pruning = allowBinary == false;
        ResolvedLeaf resolved = resolveLeaf(schema, columnName, pruning);
        if (resolved == null) {
            return null;
        }
        if (pruning) {
            if (boundPhysicalPaths != null && boundPhysicalPaths.containsKey(columnName)) {
                String[] scanPath = boundPhysicalPaths.get(columnName);
                if (scanPath == null || Arrays.equals(scanPath, resolved.path()) == false) {
                    return null;
                }
            }
            if (isPruningDeclinedForTypeOrRepresentation(resolved.type(), dataType, formats.get(columnName))) {
                return null;
            }
        }
        return resolved;
    }

    @Nullable
    private static FilterPredicate buildIpPredicate(
        String columnName,
        @Nullable Object value,
        PredicateOp op,
        PrimitiveType ptype,
        MessageType schema,
        boolean allowBinary
    ) {
        boolean u32 = isUnsignedInt32IpLeaf(ptype);
        if (u32 || isInt64IpLeaf(ptype)) {
            if (value == null) {
                // UINT_32 -> IP is total (decodeCanNull == false); INT64 -> IP can null out-of-range values.
                if (op == PredicateOp.NOT_EQ) {
                    return u32
                        ? FilterApi.notEq(intColumn(schema, columnName), null)
                        : FilterApi.notEq(longColumn(schema, columnName), null);
                }
                return u32 && op == PredicateOp.EQ ? FilterApi.eq(intColumn(schema, columnName), null) : null;
            }
            long ipv4 = extractIpv4Long(IpIntervalSetPredicate.extractIpBytes(value));
            if (ipv4 < 0L) {
                return null;
            }
            return u32
                ? orderedPredicate(intColumn(schema, columnName), (int) ipv4, op)
                : orderedPredicate(longColumn(schema, columnName), ipv4, op);
        }
        if (allowBinary == false) {
            return null;
        }
        ParquetColumnDecoding.IpDecode ipDecode = ParquetColumnDecoding.ipDecodeFor(ptype);
        if (value == null) {
            if (ipDecode != ParquetColumnDecoding.IpDecode.STRING_CAST) {
                return orderedPredicate(binaryColumn(schema, columnName), null, op);
            }
            // IS NULL declines: string-backed BINARY can decode unparseable text to null (ParquetColumnDecoding.decodeCanNull).
            return op == PredicateOp.NOT_EQ && ptype.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY
                ? FilterApi.notEq(binaryColumn(schema, columnName), null)
                : null;
        }
        byte[] ip = IpIntervalSetPredicate.extractIpBytes(value);
        if (ip == null) {
            return null;
        }
        if (ipDecode == ParquetColumnDecoding.IpDecode.STRING_CAST) {
            if (isStringBackedIpLeaf(ptype) == false) {
                return null;
            }
            IpIntervalSetPredicate udp = switch (op) {
                case EQ, NOT_EQ -> IpIntervalSetPredicate.points(ip);
                case GT, GTE -> IpIntervalSetPredicate.bound(ip, true, op == PredicateOp.GTE);
                case LT, LTE -> IpIntervalSetPredicate.bound(ip, false, op == PredicateOp.LTE);
            };
            FilterPredicate fp = FilterApi.userDefined(binaryColumn(schema, columnName), udp);
            return op == PredicateOp.NOT_EQ ? FilterApi.not(fp) : fp;
        }
        byte[] encoded = ipDecode == ParquetColumnDecoding.IpDecode.RAW_FLBA_4 ? ParquetColumnDecoding.extractIpv4Bytes(ip) : ip;
        return encoded == null ? null : orderedPredicate(binaryColumn(schema, columnName), Binary.fromConstantByteArray(encoded), op);
    }

    @Nullable
    private static FilterPredicate translateIpIn(
        String columnName,
        List<Object> rawValues,
        PrimitiveType ptype,
        MessageType schema,
        boolean allowBinary,
        boolean underNot
    ) {
        boolean u32 = isUnsignedInt32IpLeaf(ptype);
        if (u32 || isInt64IpLeaf(ptype)) {
            Set<Integer> ints = u32 ? new HashSet<>() : null;
            Set<Long> longs = u32 ? null : new HashSet<>();
            for (Object v : rawValues) {
                byte[] ip = IpIntervalSetPredicate.extractIpBytes(v);
                if (ip == null) {
                    return null;
                }
                long ipv4 = extractIpv4Long(ip);
                if (ipv4 >= 0L) {
                    if (u32) {
                        ints.add((int) ipv4);
                    } else {
                        longs.add(ipv4);
                    }
                }
            }
            return u32
                ? (ints.isEmpty() ? null : FilterApi.in(intColumn(schema, columnName), ints))
                : (longs.isEmpty() ? null : FilterApi.in(longColumn(schema, columnName), longs));
        }
        if (allowBinary == false) {
            return null;
        }
        ParquetColumnDecoding.IpDecode ipDecode = ParquetColumnDecoding.ipDecodeFor(ptype);
        if (ipDecode == ParquetColumnDecoding.IpDecode.STRING_CAST) {
            if (isStringBackedIpLeaf(ptype) == false) {
                return null;
            }
            byte[][] points = new byte[rawValues.size()][];
            for (int i = 0; i < rawValues.size(); i++) {
                byte[] ip = IpIntervalSetPredicate.extractIpBytes(rawValues.get(i));
                if (ip == null) {
                    return null;
                }
                points[i] = ip;
            }
            return FilterApi.userDefined(binaryColumn(schema, columnName), IpIntervalSetPredicate.points(points));
        }
        Set<Binary> values = new HashSet<>(rawValues.size());
        for (Object raw : rawValues) {
            byte[] ip = IpIntervalSetPredicate.extractIpBytes(raw);
            if (ip == null) {
                return null;
            }
            if (ipDecode == ParquetColumnDecoding.IpDecode.RAW_FLBA_4) {
                ip = ParquetColumnDecoding.extractIpv4Bytes(ip);
                if (ip == null) {
                    if (underNot) {
                        return null;
                    }
                    continue;
                }
            }
            values.add(Binary.fromConstantByteArray(ip));
        }
        return values.isEmpty() ? null : FilterApi.in(binaryColumn(schema, columnName), values);
    }

    @Nullable
    private static FilterPredicate buildRawBinaryCidrPredicate(
        String columnName,
        CIDRMatch cm,
        ParquetColumnDecoding.IpDecode ipDecode,
        MessageType schema
    ) {
        byte[][] rawIntervals = parseCidrIntervals(cm);
        if (rawIntervals == null) {
            return null;
        }
        List<byte[][]> merged = mergeCidrIntervals(rawIntervals);
        Operators.BinaryColumn col = binaryColumn(schema, columnName);
        List<FilterPredicate> arms = new ArrayList<>(Math.min(merged.size(), MAX_NATIVE_CIDR_INTERVALS));
        for (byte[][] interval : merged) {
            byte[] lo = interval[0];
            byte[] hi = interval[1];
            if (ipDecode == ParquetColumnDecoding.IpDecode.RAW_FLBA_4) {
                byte[] clippedLo = Arrays.compareUnsigned(lo, IPV4_MAPPED_MIN) >= 0 ? lo : IPV4_MAPPED_MIN;
                byte[] clippedHi = Arrays.compareUnsigned(hi, IPV4_MAPPED_MAX) <= 0 ? hi : IPV4_MAPPED_MAX;
                if (Arrays.compareUnsigned(clippedLo, clippedHi) > 0) {
                    continue;
                }
                lo = Arrays.copyOfRange(clippedLo, 12, 16);
                hi = Arrays.copyOfRange(clippedHi, 12, 16);
            }
            if (arms.size() >= MAX_NATIVE_CIDR_INTERVALS) {
                return null;
            }
            Binary loBin = Binary.fromConstantByteArray(lo);
            arms.add(
                Arrays.equals(lo, hi)
                    ? FilterApi.eq(col, loBin)
                    : FilterApi.and(FilterApi.gtEq(col, loBin), FilterApi.ltEq(col, Binary.fromConstantByteArray(hi)))
            );
        }
        return arms.isEmpty() ? null : balancedOr(arms, 0, arms.size());
    }

    private static List<byte[][]> mergeCidrIntervals(byte[][] rawIntervals) {
        int count = rawIntervals.length / 2;
        List<byte[][]> sorted = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            sorted.add(new byte[][] { rawIntervals[2 * i], rawIntervals[2 * i + 1] });
        }
        sorted.sort((a, b) -> {
            int c = Arrays.compareUnsigned(a[0], b[0]);
            return c != 0 ? c : Arrays.compareUnsigned(a[1], b[1]);
        });
        List<byte[][]> merged = new ArrayList<>(count);
        for (byte[][] cur : sorted) {
            if (merged.isEmpty()) {
                merged.add(cur);
                continue;
            }
            byte[][] prev = merged.getLast();
            byte[] next = IpIntervalSetPredicate.increment(prev[1]);
            if (Arrays.compareUnsigned(cur[0], prev[1]) <= 0 || (next != null && Arrays.equals(next, cur[0]))) {
                if (Arrays.compareUnsigned(cur[1], prev[1]) > 0) {
                    prev[1] = cur[1];
                }
            } else {
                merged.add(cur);
            }
        }
        return merged;
    }

    @Nullable
    private static FilterPredicate buildNumericCidrPredicate(String columnName, PrimitiveType ptype, MessageType schema, CIDRMatch cm) {
        boolean u32 = isUnsignedInt32IpLeaf(ptype);
        if (u32 == false && isInt64IpLeaf(ptype) == false) {
            return null;
        }
        byte[][] rawPairs = parseCidrIntervals(cm);
        if (rawPairs == null) {
            return null;
        }
        List<long[]> ipv4Intervals = new ArrayList<>();
        for (int i = 0; i < rawPairs.length; i += 2) {
            byte[] lo = rawPairs[i];
            byte[] hi = rawPairs[i + 1];
            if (Arrays.compareUnsigned(hi, 0, 16, IPV4_MAPPED_MIN, 0, 16) < 0
                || Arrays.compareUnsigned(lo, 0, 16, IPV4_MAPPED_MAX, 0, 16) > 0) {
                continue;
            }
            long loVal = Arrays.compareUnsigned(lo, 0, 16, IPV4_MAPPED_MIN, 0, 16) <= 0 ? 0L : extractIpv4Long(lo);
            long hiVal = Arrays.compareUnsigned(hi, 0, 16, IPV4_MAPPED_MAX, 0, 16) >= 0 ? 0xFFFFFFFFL : extractIpv4Long(hi);
            assert loVal >= 0L && hiVal >= loVal : "clipped CIDR interval must be valid IPv4 range";
            ipv4Intervals.add(new long[] { loVal, hiVal });
        }
        if (ipv4Intervals.isEmpty()) {
            return null;
        }
        ipv4Intervals.sort((a, b) -> {
            int cmp = Long.compare(a[0], b[0]);
            return cmp != 0 ? cmp : Long.compare(a[1], b[1]);
        });
        List<FilterPredicate> arms = new ArrayList<>(Math.min(ipv4Intervals.size(), MAX_NATIVE_CIDR_INTERVALS));
        long curLo = ipv4Intervals.get(0)[0];
        long curHi = ipv4Intervals.get(0)[1];
        for (int i = 1; i < ipv4Intervals.size(); i++) {
            long nextLo = ipv4Intervals.get(i)[0];
            long nextHi = ipv4Intervals.get(i)[1];
            if (nextLo <= curHi + 1L) {
                curHi = Math.max(curHi, nextHi);
            } else {
                arms.add(numericCidrArm(schema, columnName, u32, curLo, curHi));
                if (arms.size() >= MAX_NATIVE_CIDR_INTERVALS) {
                    return null;
                }
                curLo = nextLo;
                curHi = nextHi;
            }
        }
        arms.add(numericCidrArm(schema, columnName, u32, curLo, curHi));
        return balancedOr(arms, 0, arms.size());
    }

    private static FilterPredicate numericCidrArm(MessageType schema, String columnName, boolean u32, long lo, long hi) {
        if (u32) {
            var col = intColumn(schema, columnName);
            return lo == hi ? FilterApi.eq(col, (int) lo) : FilterApi.and(FilterApi.gtEq(col, (int) lo), FilterApi.ltEq(col, (int) hi));
        }
        var col = longColumn(schema, columnName);
        return lo == hi ? FilterApi.eq(col, lo) : FilterApi.and(FilterApi.gtEq(col, lo), FilterApi.ltEq(col, hi));
    }

    private static FilterPredicate balancedOr(List<FilterPredicate> arms, int from, int to) {
        int count = to - from;
        if (count == 1) {
            return arms.get(from);
        }
        int mid = from + (count >>> 1);
        return FilterApi.or(balancedOr(arms, from, mid), balancedOr(arms, mid, to));
    }

    /**
     * Whether a raw integral predicate pushed against the file's raw footer statistics would mis-prune because the
     * scan decodes the column with a scaling transform the stats do not carry (parquet-mr prunes against the raw
     * physical values; the scan applies the transform on top, so any factor between them drops matching row groups).
     * The set of scaling annotations is owned by {@link ParquetColumnDecoding#integralDecodeScalesRelativeToRawStats}
     * — co-located with the decode transforms so the two cannot drift. This is the single authority every integral
     * push path ({@link #buildLongPredicate}/{@link #translateLongIn} and the {@code INTEGER} arms of
     * {@link #buildPredicate}/{@link #translateIn}) consults before pushing.
     */
    private static boolean pushDeclinedForUnitMismatch(LogicalTypeAnnotation annotation) {
        return ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(annotation);
    }

    /**
     * Returns {@code true} when the file's physical primitive at {@code columnName} (which may be a
     * dotted path into a nested STRUCT) is exactly {@code expected}.
     *
     * <p>The INTEGER/KEYWORD/BOOLEAN predicate arms guard on this before minting a {@link FilterApi}
     * column of the matching kind. A declared retype is a supported coercion ({@code
     * DeclaredTypeCoercions.supports}), so {@code keyword} over a physical {@code INT64}, or {@code
     * integer} over a physical {@code INT64}, reaches those arms — without the guard they would push a
     * BINARY/INT32/BOOLEAN predicate against a column the file stores as something else, which
     * parquet-mr rejects as a declared-type mismatch or (worse) mis-prunes. Declining is safe: the
     * row-group stats predicate is an optional pruning hint, while the late-mat evaluator answers
     * on the decoded/cast ESQL block and {@code FilterExec} remains when {@code RECHECK} applies —
     * the same reasoning as {@link #buildLongPredicate} and {@link #isPhysicalDouble}.
     */
    private static boolean physicalPrimitiveIs(MessageType schema, String columnName, PrimitiveType.PrimitiveTypeName expected) {
        PrimitiveType primitive = resolveNestedPrimitive(schema, columnName);
        return primitive != null && primitive.getPrimitiveTypeName() == expected;
    }

    /**
     * Whether the raw bytes of the {@code BINARY} leaf at {@code columnName} are the keyword the scan produces, so a
     * keyword literal can be compared against its statistics. A {@code BINARY DECIMAL} is not: it infers as
     * {@code double}, so a declared {@code keyword} over it reads the rendered number ({@code "12.34"}) while its
     * statistics hold the unscaled two's-complement integer, and a pushed keyword bound would prune matching row groups.
     */
    static boolean binaryStatsHoldKeyword(MessageType schema, String columnName) {
        PrimitiveType primitive = resolveNestedPrimitive(schema, columnName);
        return primitive != null
            && primitive.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY
            && primitive.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation == false;
    }

    /**
     * Whether {@code ptype} is {@code DECIMAL} with a nonzero scale — its on-disk value is the
     * <b>unscaled</b> integer, not the value a declared/inferred {@code long}/{@code integer}/
     * {@code keyword} column exposes. Pushing a raw literal against such stats compares mismatched
     * units. {@code scale=0} is exempt: unscaled equals scaled there.
     *
     * <p>This only matters for <b>value</b> comparisons (EQ/ordered/IN); it must NOT gate IS
     * NULL/IS NOT NULL dispatch, since nullability is orthogonal to scale — see the {@code value
     * == null} carve-outs at call sites.
     */
    private static boolean isScaledDecimal(PrimitiveType ptype) {
        return ptype.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal
            && decimal.getScale() > 0;
    }

    /**
     * Returns {@code true} when the file's physical primitive at {@code columnName} (which may be
     * a dotted path into a nested STRUCT) is {@link PrimitiveType.PrimitiveTypeName#DOUBLE}.
     */
    private static boolean isPhysicalDouble(MessageType schema, String columnName) {
        return physicalPrimitiveIs(schema, columnName, PrimitiveType.PrimitiveTypeName.DOUBLE);
    }

    /**
     * Builds a predicate for an ESQL {@code LONG} column, dispatching on the file's <b>physical</b>
     * primitive rather than the (possibly widened) ESQL type — see the class Javadoc's
     * {@code INT32}/{@code INT64} split. One Parquet shape surfaces as ESQL {@code LONG} while its
     * physical primitive is {@code INT32}: an unsigned 32-bit integer, whose values can exceed signed
     * {@code int} range. ({@code TIME(MILLIS)} did too until it became a temporal column.)
     * A {@link FilterApi#longColumn} pushed against either would describe a column the file doesn't
     * have — {@code INT64} — and parquet-mr rejects it as a declared-type mismatch.
     *
     * <p>When the physical primitive is {@code INT32}, the literal is narrowed via
     * {@link #narrowLongToPhysicalInt32}; when narrowing fails (the literal cannot possibly match any
     * value the column can hold) this returns {@code null} rather than push an incorrect predicate.
     * That is safe: declining only skips row-group stats pruning, while the late-mat evaluator (for
     * {@link org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability#YES})
     * or {@code FilterExec} (for {@code RECHECK}) still applies the real ESQL semantics on the
     * decoded block.
     */
    private static FilterPredicate buildLongPredicate(String columnName, Object value, PredicateOp op, MessageType schema) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        // isScaledDecimal only matters for a real value comparison; IS NULL/IS NOT NULL (value ==
        // null) doesn't care about the column's scale, so it's exempt — see buildPredicate's callers.
        if (ptype == null || (value != null && isScaledDecimal(ptype))) {
            return null;
        }
        // A temporal-annotated column reaching a LONG predicate has a unit transform between the block value and
        // the raw physical value the row-group statistics hold: TIMESTAMP(MICROS)->epoch-nanos (x1000),
        // DATE(days)->epoch-millis (x86_400_000), TIME(MICROS)->nanos-of-day (x1000). The literal is in the decoded
        // unit, the stats are in the physical unit, so pushing it prunes row groups that genuinely match. Pruning is
        // unrecoverable — RECHECK guards against false positives, not against rows we never read — so decline and let
        // FilterExec apply the real semantics. Reached via a DECLARED long over a TIMESTAMP, DATE or TIME column;
        // every temporal annotation renders a temporal ESQL type now, so none of them arrives here inferred, and
        // those go through the unit-aware build*Predicate arms instead.
        // IS NULL/IS NOT NULL (value == null) is exempt: null-checks operate on the null mask only, not on the
        // decoded value, so there is no unit mismatch to guard against.
        if (value != null && pushDeclinedForUnitMismatch(ptype.getLogicalTypeAnnotation())) {
            return null;
        }
        return switch (ptype.getPrimitiveTypeName()) {
            case INT64 -> {
                if (ParquetColumnDecoding.isUnsignedInt64(ptype) && op != PredicateOp.EQ && op != PredicateOp.NOT_EQ) {
                    // ORDERED comparison over an UNSIGNED_64 column: the block decodes uint64 via signed sign-wrap
                    // (raws >= 2^63 read as negative), so signed-block ordering disagrees with parquet-mr's UNSIGNED
                    // row-group comparator in BOTH directions and for either literal sign: lt/lte drop the negative-
                    // block groups (large unsigned) that genuinely match, and gt/gte — though merely over-including on
                    // their own — become UNDER-including once wrapped in NOT, which the schema-blind
                    // isExactlyTranslatable pushes as if exact. So decline every ordered op; only eq/notEq (and IN)
                    // are bit-exact and stay pushable. The INT32 sibling declines the analogous unsigned mismatch.
                    yield null;
                }
                yield orderedPredicate(longColumn(schema, columnName), value != null ? ((Number) value).longValue() : null, op);
            }
            case INT32 -> {
                if (value == null) {
                    yield orderedPredicate(intColumn(schema, columnName), null, op);
                }
                Integer narrowed = narrowLongToPhysicalInt32(((Number) value).longValue(), ptype);
                yield narrowed != null ? orderedPredicate(intColumn(schema, columnName), narrowed, op) : null;
            }
            default -> null;
        };
    }

    /**
     * Builds a predicate for an ESQL {@code UNSIGNED_LONG} column — the mirror image of
     * {@link #buildLongPredicate}'s UNSIGNED_64 arm. ESQL stores {@code UNSIGNED_LONG} values sign-flip-encoded
     * ({@code value ^ 2^63}, see {@link ParquetColumnDecoding#encodeUnsignedLong}), which is the domain the literal
     * arrives in here; un-flipping it (the encode is its own inverse) recovers the file's raw physical {@code INT64}
     * bits to push.
     * <p>
     * {@code eq}/{@code notEq} are bit-pattern exact regardless of which comparator parquet-mr applies (row-group
     * min/max always bounds the group's raw values under whatever consistent order computed them, so a point
     * membership test against that same order can never produce a false negative) and always push. An ORDERED
     * comparison (lt/lte/gt/gte), however, needs parquet-mr to apply an UNSIGNED comparator over the row-group
     * RANGE to agree with ESQL's true-unsigned ordering — which only happens when the physical column carries the
     * {@code UINT_64} annotation ({@link ParquetColumnDecoding#isUnsignedInt64}). A physical column WITHOUT that
     * annotation (e.g. a plain signed {@code INT64} declared {@code unsigned_long}) has footer stats computed under
     * the file's own SIGNED comparator, which disagrees with ESQL's unsigned semantics for a row group spanning both
     * bit-pattern halves — pushing an ordered predicate there would silently skip row groups holding the true
     * unsigned extrema, so those decline. IS NULL/IS NOT NULL (value == null) is exempt,
     * matching {@link #buildLongPredicate}: nullability is comparator-agnostic.
     */
    private static FilterPredicate buildUnsignedLongPredicate(String columnName, Object value, PredicateOp op, MessageType schema) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null || ptype.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT64) {
            return null;
        }
        if (value != null && op != PredicateOp.EQ && op != PredicateOp.NOT_EQ && ParquetColumnDecoding.isUnsignedInt64(ptype) == false) {
            return null;
        }
        Long rawValue = value != null ? ParquetColumnDecoding.encodeUnsignedLong(((Number) value).longValue()) : null;
        return orderedPredicate(longColumn(schema, columnName), rawValue, op);
    }

    /**
     * Builds a predicate for an ESQL {@code INTEGER} column over a physical {@code INT32} column. Mirrors
     * {@link #buildLongPredicate}: it consults {@link #pushDeclinedForUnitMismatch}, so a declared {@code integer}
     * over a {@code DATE} (INT32, x86_400_000) or {@code DECIMAL(INT32, scale>0)} (÷10^scale) column — whose scan
     * decode carries a transform the raw {@code INT32} footer stats do not — declines rather than mis-prunes.
     * Declining is safe — skipping stats pruning merely reads the row group and lets the late-mat
     * evaluator (for {@code YES}) or {@code FilterExec} (for {@code RECHECK}) apply the exact
     * semantics on the decoded block.
     */
    private static FilterPredicate buildIntPredicate(String columnName, Object value, PredicateOp op, MessageType schema) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null || ptype.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT32) {
            return null;
        }
        if (value != null && pushDeclinedForUnitMismatch(ptype.getLogicalTypeAnnotation())) {
            return null;
        }
        return orderedPredicate(intColumn(schema, columnName), value != null ? ((Number) value).intValue() : null, op);
    }

    /**
     * Narrows an ESQL {@code LONG} literal to the raw {@code int} bit pattern to push against a
     * physical {@code INT32} column, or returns {@code null} when {@code value} cannot possibly be
     * held by that column (in which case the caller must not push a predicate for it — see
     * {@link #buildLongPredicate}).
     *
     * <p>For {@code UINT_32} (unsigned), any value in {@code [0, 2^32 - 1]} round-trips through
     * {@code (int) value}: the cast reinterprets the low 32 bits, which is exactly the column's raw
     * on-disk representation, and parquet-mr's statistics comparator already applies unsigned
     * ordering for {@code UINT_32} columns when evaluating the pushed predicate against row-group /
     * page stats, so the signed-vs-unsigned interpretation is handled beneath this method.
     *
     * <p>For a signed {@code INT32} widened to {@code LONG} -- which a declared {@code long} over an
     * {@code integer} column reaches through the fused {@code INTEGER -> LONG} pair -- the standard signed round
     * trip applies.
     */
    @Nullable
    private static Integer narrowLongToPhysicalInt32(long value, PrimitiveType ptype) {
        if (ParquetColumnDecoding.isUnsignedInt32(ptype)) {
            return (value >= 0 && value <= 0xFFFFFFFFL) ? (int) value : null;
        }
        int narrowed = (int) value;
        return narrowed == value ? narrowed : null;
    }

    /**
     * Resolves a (possibly dotted) {@code name} to the leaf {@link PrimitiveType} in {@code schema}.
     * A field named exactly {@code "a.b.c"} wins over the dotted-path traversal {@code a -> b -> c},
     * at the top level and below a struct alike. Returns {@code null} when the path is missing, lands on a group
     * (e.g. an intermediate STRUCT, MAP, or LIST) rather than a primitive, or any type on the
     * resolved path is {@link Type.Repetition#REPEATED}. parquet-mr FilterPredicates cannot
     * target a repeated column ({@code maxRepLevel > 0}); a 2-level {@code repeated} leaf is a
     * primitive, so the path-wide repetition check is required in addition to the group check.
     * A 3-level LIST attribute is still a group and still returns {@code null}. Predicate
     * pushdown is only meaningful at non-repeated primitive leaves.
     *
     * <p>This is the single dotted-path resolver used by {@link #isPhysicalDouble} and
     * {@link #buildDatetimePredicate} (and {@link #translateDatetimeIn}). Column minting uses
     * {@link ParquetFilterColumns} with the path this walk produced — never
     * {@code FilterApi.*Column(String)}, which splits on {@code '.'} and misses a leaf whose
     * name itself contains a dot.
     */
    @Nullable
    static PrimitiveType resolveNestedPrimitive(MessageType schema, String dottedName) {
        ResolvedLeaf resolved = resolveLeaf(schema, dottedName, false);
        return resolved == null ? null : resolved.type();
    }

    /**
     * Physical parquet-mr path for {@code dottedName}: one element per field on the path, each
     * of which may itself contain dots (a literal name wins over its dotted split at every level).
     */
    @Nullable
    static String[] resolveColumnPath(MessageType schema, String dottedName) {
        ResolvedLeaf resolved = resolveLeaf(schema, dottedName, false);
        return resolved == null ? null : resolved.path();
    }

    @Nullable
    static String[] resolveUnambiguousFlatPath(MessageType schema, String dottedName) {
        ResolvedLeaf resolved = resolveLeaf(schema, dottedName, true);
        if (resolved == null || isAmbiguousDottedLeaf(schema, dottedName, resolved.path())) {
            return null;
        }
        return schema.getColumnDescription(resolved.path()).getMaxRepetitionLevel() == 0 ? resolved.path() : null;
    }

    private record ResolvedLeaf(PrimitiveType type, String[] path) {}

    /**
     * Resolves the column the same way the read path projects it ({@link ExpansionPlan#findColumn}), then declines anything
     * that is not a pushable primitive, has a repeated field on its path, or (when {@code pruning}) is an ambiguous nested name.
     */
    @Nullable
    private static ResolvedLeaf resolveLeaf(MessageType schema, String dottedName, boolean pruning) {
        String[] path = ExpansionPlan.findColumn(schema, dottedName);
        PrimitiveType primitive = path == null ? null : pushablePrimitive(schema.getType(path));
        if (primitive == null || schema.getMaxRepetitionLevel(path) > 0) {
            return null;
        }
        if (pruning && path.length > 1 && isAmbiguousDottedLeaf(schema, dottedName, path)) {
            return null;
        }
        return new ResolvedLeaf(primitive, path);
    }

    private static boolean isAmbiguousDottedLeaf(MessageType schema, String dottedName, String[] matchedPath) {
        if (ParquetFormatReader.isMapOrVariantDescendedLeaf(schema, matchedPath)) {
            return true;
        }
        for (ColumnDescriptor desc : schema.getColumns()) {
            String[] path = desc.getPath();
            if (Arrays.equals(path, matchedPath)) {
                continue;
            }
            if (String.join(".", path).equals(dottedName) || ParquetFormatReader.logicalLeafName(schema, path).equals(dottedName)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isPruningDeclinedForTypeOrRepresentation(
        PrimitiveType ptype,
        DataType targetType,
        @Nullable String declaredFormat
    ) {
        if (targetType == DataType.DATETIME || targetType == DataType.DATE_NANOS) {
            return false;
        }
        if (targetType == DataType.IP && declaredFormat == null && isNumericIpLeaf(ptype)) {
            return false;
        }
        DataType fileType = ParquetFormatReader.convertParquetTypeToEsql(ptype);
        return ParquetColumnDecoding.needsBlockCast(fileType, targetType, declaredFormat != null);
    }

    /**
     * Path handed to {@link ParquetFilterColumns}. Prefers the schema walk; if the name does not
     * resolve, keeps the ESQL name as a single segment rather than splitting on {@code '.'}.
     */
    private static String[] filterPath(MessageType schema, String columnName) {
        String[] path = resolveColumnPath(schema, columnName);
        return path != null ? path : new String[] { columnName };
    }

    private static Operators.IntColumn intColumn(MessageType schema, String columnName) {
        return ParquetFilterColumns.intColumn(filterPath(schema, columnName));
    }

    private static Operators.LongColumn longColumn(MessageType schema, String columnName) {
        return ParquetFilterColumns.longColumn(filterPath(schema, columnName));
    }

    private static Operators.DoubleColumn doubleColumn(MessageType schema, String columnName) {
        return ParquetFilterColumns.doubleColumn(filterPath(schema, columnName));
    }

    private static Operators.BooleanColumn booleanColumn(MessageType schema, String columnName) {
        return ParquetFilterColumns.booleanColumn(filterPath(schema, columnName));
    }

    private static Operators.BinaryColumn binaryColumn(MessageType schema, String columnName) {
        return ParquetFilterColumns.binaryColumn(filterPath(schema, columnName));
    }

    /**
     * A FilterPredicate host must be a non-{@link Type.Repetition#REPEATED} primitive. Groups
     * (LIST/STRUCT/MAP) and repeated leaves both decline; the latter is parquet-mr's
     * {@code maxRepLevel > 0} without needing a {@code ColumnDescriptor}.
     */
    @Nullable
    private static PrimitiveType pushablePrimitive(Type type) {
        if (type != null && type.isPrimitive() && type.isRepetition(Type.Repetition.REPEATED) == false) {
            return type.asPrimitiveType();
        }
        return null;
    }

    private FilterPredicate buildDatetimePredicate(
        String columnName,
        Object value,
        PredicateOp op,
        MessageType schema,
        Map<String, String> formats
    ) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null) {
            return null;
        }
        LogicalTypeAnnotation logical = ptype.getLogicalTypeAnnotation();

        if (value == null) {
            // IS NULL must not push when decode can turn a physically-present cell into null (a format parse
            // failure, an out-of-range narrowing) — same gate as the date_nanos twin. IS NOT NULL stays pushed
            // (it only over-includes). INT32/INT64 differ only in the column kind.
            if (op == PredicateOp.EQ && ParquetColumnDecoding.decodeCanNull(ptype, DataType.DATETIME, formats.get(columnName))) {
                return null;
            }
            return switch (ptype.getPrimitiveTypeName()) {
                case INT32 -> orderedPredicate(intColumn(schema, columnName), null, op);
                case INT64 -> orderedPredicate(longColumn(schema, columnName), null, op);
                default -> null;
            };
        }

        long millis = ((Number) value).longValue();
        return switch (ptype.getPrimitiveTypeName()) {
            case INT32 -> {
                if (logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) {
                    // A DATE column stores whole days; the literal is epoch-millis. The bound must be rounded to a
                    // day boundary OUTWARD per operator (floorDiv for every op silently prunes matching days on `<`
                    // and `!=` — a non-midnight literal makes `< X` exclude the day it falls in, and `!= X` drop the
                    // all-day-D row group that genuinely matches). boundToPhysicalUnit handles the direction and
                    // declines EQ/NOT_EQ on a non-midnight literal.
                    Long dayBound = boundToPhysicalUnit(millis, op, MILLIS_PER_DAY);
                    if (dayBound == null || dayBound < Integer.MIN_VALUE || dayBound > Integer.MAX_VALUE) {
                        yield null;
                    }
                    yield orderedPredicate(intColumn(schema, columnName), (int) (long) dayBound, op);
                }
                if (logical instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
                    // TIME(MILLIS) stores the millisecond of day, which IS the epoch-millis value the literal is in,
                    // so the relation is the identity and the bound pushes unscaled. Declining here instead would
                    // cost this column its pruning for nothing. A literal outside int range narrows to null and
                    // declines, which costs only pruning:
                    // every stored value is below 86_400_000, so such a bound matches nothing or everything and
                    // FilterExec decides it exactly.
                    Integer bound = narrowLongToPhysicalInt32(millis, ptype);
                    yield bound == null ? null : orderedPredicate(intColumn(schema, columnName), bound, op);
                }
                yield null;
            }
            case INT64 -> {
                if (op == PredicateOp.EQ) {
                    // Equality is a band, not a point, once decode is lossy: push the whole band and keep pruning.
                    yield temporalBandPredicate(columnName, millis, ptype, DataType.DATETIME, schema, formats);
                }
                Long bound = temporalBoundToRaw(columnName, millis, op, ptype, DataType.DATETIME, formats);
                yield bound == null ? null : orderedPredicate(longColumn(schema, columnName), bound, op);
            }
            default -> null;
        };
    }

    /**
     * The raw predicate matching every stored value that decodes to {@code decodedValue}, or {@code null} when none
     * can (or the column's decode admits no exact relation). A lossy decode makes this a range; an exact one makes it
     * a plain {@code eq}, so the common case is untouched. Shared by {@code ==} and by each element of {@code IN}.
     */
    @Nullable
    private FilterPredicate temporalBandPredicate(
        String columnName,
        long decodedValue,
        PrimitiveType ptype,
        DataType declaredType,
        MessageType schema,
        Map<String, String> formats
    ) {
        var relation = ParquetColumnDecoding.rawDecodeRelation(ptype, declaredType, formats.get(columnName));
        if (relation == null) {
            return null;
        }
        DeclaredTypeCoercions.RawBand band = DeclaredTypeCoercions.rawEqualityBand(relation, decodedValue);
        if (band == null) {
            return null; // no stored value can decode to this literal
        }
        return bandToPredicate(longColumn(schema, columnName), band);
    }

    /**
     * The raw predicate for a single decoded value's {@link DeclaredTypeCoercions.RawBand}: a plain {@code eq} for a
     * degenerate one-value band (exact decode), an inclusive {@code gtEq && ltEq} for a wider band (lossy decode).
     * Shared by the {@code ==} arm ({@link #temporalBandPredicate}) and each element of {@code IN}
     * ({@link #temporalInPredicate}) so the two cannot disagree about how a band becomes a predicate.
     */
    private static FilterPredicate bandToPredicate(Operators.LongColumn col, DeclaredTypeCoercions.RawBand band) {
        return band.lo() == band.hi()
            ? FilterApi.eq(col, band.lo())
            : FilterApi.and(FilterApi.gtEq(col, band.lo()), FilterApi.ltEq(col, band.hi()));
    }

    /**
     * The RAW bound to push for a {@code DATETIME} column, or {@code null} to decline. The query literal is
     * in the column's domain (epoch-millis) because the pushdown gate requires the literal's {@link DataType}
     * to match the column. Both halves of the question are delegated: the parquet-local
     * derivation of how decode relates raw to
     * decoded ({@link ParquetColumnDecoding#rawDecodeRelation}), and the shared, brute-force-verified inversion that
     * guarantees the pushed bound is never stricter than the truth ({@link DeclaredTypeCoercions#rawBoundFor}).
     *
     * <p>Nothing about units is restated here. That restating — one arm op-aware, another not — is what let a
     * {@code <=} over a truncating decode push the floor of a band instead of its top and prune matching rows.
     */
    @Nullable
    private Long temporalBoundToRaw(
        String columnName,
        long decodedBound,
        PredicateOp op,
        PrimitiveType ptype,
        DataType declaredType,
        Map<String, String> formats
    ) {
        var relation = ParquetColumnDecoding.rawDecodeRelation(ptype, declaredType, formats.get(columnName));
        DeclaredTypeCoercions.BoundOp boundOp = boundOpOf(op);
        // NOT_EQ has no raw counterpart under any rescaling map: `decoded != b` is true for a whole band of raw
        // values, which a single notEq cannot express. Decline rather than push one that excludes the rest.
        if (relation == null || boundOp == null) {
            return null;
        }
        return DeclaredTypeCoercions.rawBoundFor(relation, decodedBound, boundOp);
    }

    /**
     * {@code IN} over a temporal column, as the OR of each element's raw equality band. {@code IN} matches ANY element,
     * so the pushed predicate must never UNDER-include (that would prune matching rows). A null band from
     * {@link DeclaredTypeCoercions#rawEqualityBand} means one of two things, and they are handled oppositely:
     * <ul>
     *   <li><b>{@code Identity} / {@code ScaleUp}</b> — the element has no exact raw counterpart because NO stored
     *       value decodes to it (a {@code ScaleUp} non-multiple; {@code Identity} never nulls). That element matches
     *       nothing, so DROPPING it leaves the pushed OR EXACT for the surviving elements — still a superset of the
     *       true match set, and exact rather than merely loose so it stays correct even wrapped in {@code NOT}. This
     *       is the pruning the old {@code date_nanos} IN path kept by dropping non-tick elements.</li>
     *   <li><b>{@code ScaleDown}</b> — a null band is an OVERFLOW (the band's raw base could not be computed), not an
     *       empty match set. Dropping it would make the OR under-inclusive, so the whole push DECLINES.</li>
     * </ul>
     * When every element drops, no predicate is pushed and the scan + {@code FilterExec} recheck yields the (empty)
     * result. The relation is resolved once here rather than per element via {@link #temporalBandPredicate}.
     */
    @Nullable
    private FilterPredicate temporalInPredicate(
        String columnName,
        List<Object> rawValues,
        PrimitiveType ptype,
        DataType declaredType,
        MessageType schema,
        Map<String, String> formats
    ) {
        var relation = ParquetColumnDecoding.rawDecodeRelation(ptype, declaredType, formats.get(columnName));
        if (relation == null) {
            return null;
        }
        var col = longColumn(schema, columnName);
        FilterPredicate combined = null;
        for (Object v : rawValues) {
            DeclaredTypeCoercions.RawBand band = DeclaredTypeCoercions.rawEqualityBand(relation, ((Number) v).longValue());
            if (band == null) {
                if (relation instanceof DeclaredTypeCoercions.RawDecodeRelation.ScaleDown) {
                    return null; // overflow: an indeterminate band would make the OR under-inclusive
                }
                continue; // matches nothing: dropping keeps the OR exact for the rest
            }
            FilterPredicate bandPredicate = bandToPredicate(col, band);
            combined = combined == null ? bandPredicate : FilterApi.or(combined, bandPredicate);
        }
        return combined;
    }

    @Nullable
    /**
     * Maps this class's predicate op onto the shared authority's, or {@code null} for one the authority cannot
     * answer. The authority deliberately has no {@code NOT_EQ}: its truth set is a band under any rescaling map.
     */
    private static DeclaredTypeCoercions.BoundOp boundOpOf(PredicateOp op) {
        return switch (op) {
            case EQ -> DeclaredTypeCoercions.BoundOp.EQ;
            case GT -> DeclaredTypeCoercions.BoundOp.GT;
            case GTE -> DeclaredTypeCoercions.BoundOp.GTE;
            case LT -> DeclaredTypeCoercions.BoundOp.LT;
            case LTE -> DeclaredTypeCoercions.BoundOp.LTE;
            // NOT_EQ is exact for Identity and exact-multiple ScaleUp (the authority returns the raw point, the
            // caller builds notEq); ScaleDown declines it there. Restores the != pruning main had on inferred reads.
            case NOT_EQ -> DeclaredTypeCoercions.BoundOp.NOT_EQ;
        };
    }

    /**
     * Builds a predicate for an ESQL {@code DATE_NANOS} column. The query literal is in the column's domain
     * (epoch-nanoseconds) because the pushdown gate requires the literal's {@link DataType} to match the
     * column. Since
     * {@code date_nanos} became declarable, this column can sit over any physical INT64 a declared read admits —
     * not only the inferred {@code TIMESTAMP(MICROS|NANOS)} shapes. The raw-to-decoded relation and the bound math
     * are delegated to the shared {@link DeclaredTypeCoercions.RawDecodeRelation} authority (via
     * {@link #temporalBandPredicate} for {@code ==} and {@link #temporalBoundToRaw} for the ordered ops), which
     * derives the relation from {@link ParquetColumnDecoding#rawDecodeRelation} — timestamps in all three units, the
     * INT64 TIME units (a nanosecond-of-day takes the same unit scale as an epoch offset), plus the un-annotated
     * signed INT64 (epoch-millis, scaled x1e6) push; everything else (unsigned, DECIMAL, unknown) resolves to a null
     * relation and declines rather than pushing a raw-unit predicate that silently prunes matching row groups. The
     * bound is rounded outward so the pushed predicate is never stricter than the true nanosecond predicate. Safe
     * because declining only loses row-group stats pruning while the late-mat evaluator (for
     * {@code YES}) or {@code FilterExec} (for {@code RECHECK}) still applies exact nanosecond
     * semantics on the decoded block.
     */
    private FilterPredicate buildDateNanosPredicate(
        String columnName,
        Object value,
        PredicateOp op,
        MessageType schema,
        Map<String, String> formats
    ) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null || ptype.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT64) {
            return null;
        }
        if (value == null) {
            return nullPredicateOrDecline(columnName, op, ptype, DataType.DATE_NANOS, schema, formats);
        }
        long nanos = ((Number) value).longValue();
        if (op == PredicateOp.EQ) {
            return temporalBandPredicate(columnName, nanos, ptype, DataType.DATE_NANOS, schema, formats);
        }
        Long bound = temporalBoundToRaw(columnName, nanos, op, ptype, DataType.DATE_NANOS, formats);
        return bound == null ? null : orderedPredicate(longColumn(schema, columnName), bound, op);
    }

    /**
     * {@code IS NULL} / {@code IS NOT NULL} on a temporal column. Coercion is PARTIAL — a negative epoch, a
     * format-parse failure, or a range overflow decodes a physically-present value to {@code null} — so the decoded
     * null set can be LARGER than the physical one the row-group statistics count.
     *
     * <p>{@code IS NULL} (an {@code eq(col, null)}) prunes groups whose physical {@code nullCount == 0}; if decode
     * nulls a value in such a group, the matching row is lost. So {@code IS NULL} declines whenever decode can null.
     * {@code IS NOT NULL} only ever keeps groups with a physical non-null, and decode never turns a physical null
     * into a value — it can only over-include, which {@code FilterExec} rechecks — so it stays pushed.
     */
    @Nullable
    private FilterPredicate nullPredicateOrDecline(
        String columnName,
        PredicateOp op,
        PrimitiveType ptype,
        DataType declaredType,
        MessageType schema,
        Map<String, String> formats
    ) {
        if (op == PredicateOp.EQ && ParquetColumnDecoding.decodeCanNull(ptype, declaredType, formats.get(columnName))) {
            return null;
        }
        return orderedPredicate(longColumn(schema, columnName), null, op);
    }

    /**
     * Converts a bound expressed in a fine unit to the coarse physical-unit bound to push against a column stored in
     * that coarse unit ({@code divisor} fine units per stored tick — e.g. nanos→micros is 1_000, nanos→millis is
     * 1_000_000, epoch-millis→epoch-days is {@link #MILLIS_PER_DAY}), rounding each comparison OUTWARD so the pushed
     * predicate never excludes a matching row (a stored tick {@code t} represents the fine value {@code t × divisor}):
     * {@code >}/{@code <=} round down, {@code >=}/{@code <} round up, and {@code ==}/{@code !=} are only representable
     * when the bound lands exactly on a tick — otherwise {@code null} is returned and no predicate is pushed (the scan
     * plus {@code FilterExec} recheck still yields the correct result, only without pruning). Getting the direction
     * wrong (e.g. floor for {@code <}) is a silent false-negative: it prunes a row group the query genuinely matches.
     * {@code divisor == 1} is the identity case, where floor/ceil/mod all leave the bound unchanged.
     */
    private static Long boundToPhysicalUnit(long value, PredicateOp op, long divisor) {
        return switch (op) {
            case GT, LTE -> Math.floorDiv(value, divisor);
            case GTE, LT -> Math.ceilDiv(value, divisor);
            case EQ, NOT_EQ -> value % divisor == 0 ? value / divisor : null;
        };
    }

    private static <T extends Comparable<T>, C extends Operators.Column<T> & Operators.SupportsLtGt> FilterPredicate orderedPredicate(
        C col,
        T value,
        PredicateOp op
    ) {
        return switch (op) {
            case EQ -> FilterApi.eq(col, value);
            case NOT_EQ -> FilterApi.notEq(col, value);
            case GT -> FilterApi.gt(col, value);
            case GTE -> FilterApi.gtEq(col, value);
            case LT -> FilterApi.lt(col, value);
            case LTE -> FilterApi.ltEq(col, value);
        };
    }

    private FilterPredicate translateIn(
        String columnName,
        DataType dataType,
        List<Expression> items,
        MessageType schema,
        Map<String, String> formats,
        boolean allowBinary,
        @Nullable Map<String, String[]> boundPhysicalPaths,
        boolean underNot
    ) {
        List<Object> rawValues = new ArrayList<>();
        for (Expression item : items) {
            if (item instanceof Literal lit) {
                Object val = lit.value();
                if (val != null) {
                    if (isIncompatibleIpLiteral(dataType, lit)) {
                        return null;
                    }
                    rawValues.add(val);
                }
            } else {
                // canConvert(And) is disjunctive, so a non-literal IN item (e.g. a column reference
                // under a nested AND inside OR) can reach here. Decline the whole IN rather than
                // skipping only that item, which would make the predicate stricter.
                return null;
            }
        }
        if (rawValues.isEmpty()) {
            return null;
        }
        return translateRawIn(columnName, dataType, rawValues, schema, formats, allowBinary, boundPhysicalPaths, underNot);
    }

    /**
     * The value-set half of {@link #translateIn}, callable with raw values. {@code In} carries a list of literal
     * expressions; {@code mv_intersects} carries a single list-valued literal, so it unpacks and calls this directly
     * rather than rebuilding expressions to satisfy a signature.
     */
    private FilterPredicate translateRawIn(
        String columnName,
        DataType dataType,
        List<Object> rawValues,
        MessageType schema,
        Map<String, String> formats,
        boolean allowBinary,
        @Nullable Map<String, String[]> boundPhysicalPaths,
        boolean underNot
    ) {
        ResolvedLeaf resolved = resolvePushableLeaf(schema, columnName, dataType, formats, allowBinary, boundPhysicalPaths);
        if (resolved == null) {
            return null;
        }
        return switch (dataType) {
            case INTEGER -> translateIntIn(columnName, rawValues, schema);
            case LONG -> translateLongIn(columnName, rawValues, schema);
            case UNSIGNED_LONG -> translateUnsignedLongIn(columnName, rawValues, schema);
            case DOUBLE -> {
                if (isPhysicalDouble(schema, columnName) == false) {
                    yield null;
                }
                for (Object v : rawValues) {
                    if (parquetDoubleStatsDisagreeWithIeee(((Number) v).doubleValue())) {
                        yield null;
                    }
                }
                yield inPredicate(doubleColumn(schema, columnName), rawValues, v -> ((Number) v).doubleValue());
            }
            case KEYWORD -> allowBinary && binaryStatsHoldKeyword(schema, columnName)
                ? inPredicate(binaryColumn(schema, columnName), rawValues, ParquetPushedExpressions::toBinary)
                : null;
            case BOOLEAN -> physicalPrimitiveIs(schema, columnName, PrimitiveType.PrimitiveTypeName.BOOLEAN)
                ? inPredicate(booleanColumn(schema, columnName), rawValues, v -> (Boolean) v)
                : null;
            case DATETIME -> translateDatetimeIn(columnName, rawValues, schema, formats);
            case DATE_NANOS -> translateDateNanosIn(columnName, rawValues, schema, formats);
            case IP -> translateIpIn(columnName, rawValues, resolved.type(), schema, allowBinary, underNot);
            default -> null;
        };
    }

    /**
     * {@code IN} counterpart to {@link #buildLongPredicate}: dispatches on the physical primitive
     * rather than the widened ESQL {@code LONG} type. For a physical {@code INT32} column, literals
     * that fail to narrow (see {@link #narrowLongToPhysicalInt32}) are dropped from the pushed set
     * rather than aborting the whole predicate — such a literal can never equal any value the column
     * holds, so omitting it only makes the pushed set a (still-correct) subset of the true domain,
     * never stricter than the truth for the values that remain.
     */
    private static FilterPredicate translateLongIn(String columnName, List<Object> rawValues, MessageType schema) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null || isScaledDecimal(ptype)) {
            return null;
        }
        // Same unit-mismatch decline as buildLongPredicate — a temporal physical carries a unit transform the
        // raw stats do not, so an IN over a declared/inferred LONG temporal column must not push a raw predicate.
        if (pushDeclinedForUnitMismatch(ptype.getLogicalTypeAnnotation())) {
            return null;
        }
        return switch (ptype.getPrimitiveTypeName()) {
            case INT64 -> {
                // parquet-mr's IN pruning takes ONE combined min/max over the whole set; a sign mix
                // straddles the unsigned/signed halves and corrupts it, so decline only for a mix
                // (same-sign sets, including all-negative, stay exact and pushable).
                if (ParquetColumnDecoding.isUnsignedInt64(ptype)
                    && rawValues.stream().anyMatch(v -> ((Number) v).longValue() < 0)
                    && rawValues.stream().anyMatch(v -> ((Number) v).longValue() >= 0)) {
                    yield null;
                }
                yield inPredicate(longColumn(schema, columnName), rawValues, v -> ((Number) v).longValue());
            }
            case INT32 -> {
                List<Object> narrowed = new ArrayList<>();
                for (Object v : rawValues) {
                    Integer n = narrowLongToPhysicalInt32(((Number) v).longValue(), ptype);
                    if (n != null) {
                        narrowed.add(n);
                    }
                }
                yield narrowed.isEmpty() ? null : inPredicate(intColumn(schema, columnName), narrowed, v -> (Integer) v);
            }
            default -> null;
        };
    }

    /**
     * {@code IN} counterpart to {@link #buildUnsignedLongPredicate}: rawValues arrive sign-flip-encoded (ESQL's
     * canonical {@code UNSIGNED_LONG} domain) and are un-flipped back to raw physical {@code INT64} bits before
     * pushing (the encode is its own inverse). Mirrors {@link #translateLongIn}'s combined-min/max sign-mix decline:
     * parquet-mr reduces the pushed set to one min/max pair using natural (signed) {@code Long} ordering, which
     * only disagrees with the row-group stats' own comparator when the physical column carries the {@code UINT_64}
     * annotation — so the raw-bit sign-mix decline applies only in that case (same-sign sets, including
     * all-negative, and any set over a non-annotated physical column stay exact and pushable).
     */
    private static FilterPredicate translateUnsignedLongIn(String columnName, List<Object> rawValues, MessageType schema) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null || ptype.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT64) {
            return null;
        }
        if (ParquetColumnDecoding.isUnsignedInt64(ptype)) {
            boolean hasNegativeRaw = false;
            boolean hasNonNegativeRaw = false;
            for (Object v : rawValues) {
                long raw = ParquetColumnDecoding.encodeUnsignedLong(((Number) v).longValue());
                if (raw < 0) {
                    hasNegativeRaw = true;
                } else {
                    hasNonNegativeRaw = true;
                }
            }
            if (hasNegativeRaw && hasNonNegativeRaw) {
                return null;
            }
        }
        return inPredicate(
            longColumn(schema, columnName),
            rawValues,
            v -> ParquetColumnDecoding.encodeUnsignedLong(((Number) v).longValue())
        );
    }

    /**
     * {@code IN} counterpart to {@link #buildIntPredicate}: pushes an {@code IN} over a physical {@code INT32} column,
     * declining via {@link #pushDeclinedForUnitMismatch} when the declared {@code integer} sits over a {@code DATE} or
     * {@code DECIMAL(scale>0)} column whose decode transform the raw footer stats do not carry.
     */
    private static FilterPredicate translateIntIn(String columnName, List<Object> rawValues, MessageType schema) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null || ptype.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT32) {
            return null;
        }
        if (pushDeclinedForUnitMismatch(ptype.getLogicalTypeAnnotation())) {
            return null;
        }
        return inPredicate(intColumn(schema, columnName), rawValues, v -> ((Number) v).intValue());
    }

    private FilterPredicate translateDatetimeIn(
        String columnName,
        List<Object> rawValues,
        MessageType schema,
        Map<String, String> formats
    ) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null) {
            return null;
        }
        LogicalTypeAnnotation logical = ptype.getLogicalTypeAnnotation();
        try {
            return switch (ptype.getPrimitiveTypeName()) {
                case INT32 -> {
                    if (logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) {
                        // Only a midnight literal can equal a stored day; a non-midnight literal matches no day, so
                        // drop it from the pushed set (a correct subset). Unlike a floorDiv'd day that over-includes,
                        // an exact set stays correct when this IN is wrapped in NOT. Empty set => push nothing.
                        List<Object> days = new ArrayList<>();
                        for (Object v : rawValues) {
                            long m = ((Number) v).longValue();
                            if (m % MILLIS_PER_DAY == 0) {
                                long day = m / MILLIS_PER_DAY;
                                if (day >= Integer.MIN_VALUE && day <= Integer.MAX_VALUE) {
                                    days.add((int) day);
                                }
                            }
                        }
                        yield days.isEmpty() ? null : inPredicate(intColumn(schema, columnName), days, v -> (Integer) v);
                    }
                    if (logical instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
                        // The IN sibling of buildDatetimePredicate's TIME arm, and here for the same reason:
                        // declining would cost this column its pruning for nothing. TIME(MILLIS) stores the
                        // millisecond of day, which IS the
                        // epoch-millis value the literal is in, so each literal narrows unscaled. A literal outside
                        // int range is dropped rather than declining the whole set — an exact subset, like the
                        // DATE arm above it, so it stays correct under NOT.
                        List<Object> narrowed = new ArrayList<>();
                        for (Object v : rawValues) {
                            Integer n = narrowLongToPhysicalInt32(((Number) v).longValue(), ptype);
                            if (n != null) {
                                narrowed.add(n);
                            }
                        }
                        yield narrowed.isEmpty() ? null : inPredicate(intColumn(schema, columnName), narrowed, v -> (Integer) v);
                    }
                    yield null;
                }
                case INT64 -> temporalInPredicate(columnName, rawValues, ptype, DataType.DATETIME, schema, formats);
                default -> null;
            };
        } catch (ArithmeticException e) {
            return null;
        }
    }

    /**
     * {@code IN} counterpart to {@link #buildDateNanosPredicate}, folded onto the same {@link #temporalInPredicate}
     * that serves the {@code DATETIME} arm ({@link #translateDatetimeIn}) so the two temporal IN paths share ONE
     * raw-band authority. The query literals are in the column's domain (epoch-nanoseconds) because the
     * pushdown gate requires each literal's {@link DataType} to match the column;
     * {@link #temporalInPredicate} resolves the
     * raw-to-decoded relation from {@link ParquetColumnDecoding#rawDecodeRelation} and pushes each element's exact
     * raw equality band: an identity column (NANOS) pushes every value exactly; a scaled column (MICROS, MILLIS, a
     * declared epoch format, or the un-annotated signed INT64 a declared {@code date_nanos} reads as epoch-millis)
     * drops the non-tick elements that no stored value can equal and pushes the rest; an un-pushable
     * physical (unsigned INT64, DECIMAL, unknown) resolves to a null relation and declines entirely. A {@code TIME}
     * column resolves to a relation and pushes, as the comparison path does.
     */
    private FilterPredicate translateDateNanosIn(
        String columnName,
        List<Object> rawValues,
        MessageType schema,
        Map<String, String> formats
    ) {
        PrimitiveType ptype = resolveNestedPrimitive(schema, columnName);
        if (ptype == null) {
            return null;
        }
        return temporalInPredicate(columnName, rawValues, ptype, DataType.DATE_NANOS, schema, formats);
    }

    private static <T extends Comparable<T>, C extends Operators.Column<T> & Operators.SupportsEqNotEq> FilterPredicate inPredicate(
        C col,
        List<Object> values,
        Function<Object, T> converter
    ) {
        Set<T> converted = new HashSet<>();
        for (Object v : values) {
            converted.add(converter.apply(v));
        }
        return FilterApi.in(col, converted);
    }

    private FilterPredicate translateRange(
        String columnName,
        DataType dataType,
        Range range,
        MessageType schema,
        Map<String, String> formats,
        boolean allowBinary,
        @Nullable Map<String, String[]> boundPhysicalPaths
    ) {
        if (dataType == DataType.IP) {
            return null;
        }
        Object lower = literalValueOf(range.lower());
        Object upper = literalValueOf(range.upper());

        FilterPredicate lowerBound = buildPredicate(
            columnName,
            dataType,
            lower,
            range.includeLower() ? PredicateOp.GTE : PredicateOp.GT,
            schema,
            formats,
            allowBinary,
            boundPhysicalPaths
        );
        FilterPredicate upperBound = buildPredicate(
            columnName,
            dataType,
            upper,
            range.includeUpper() ? PredicateOp.LTE : PredicateOp.LT,
            schema,
            formats,
            allowBinary,
            boundPhysicalPaths
        );

        if (lowerBound != null && upperBound != null) {
            return FilterApi.and(lowerBound, upperBound);
        }
        return null;
    }

    private static Binary toBinary(Object value) {
        if (value instanceof BytesRef bytesRef) {
            return Binary.fromConstantByteArray(bytesRef.bytes, bytesRef.offset, bytesRef.length);
        }
        return Binary.fromString(value.toString());
    }

    /** Every column the pushed expressions refer to, also those no level of the filter evaluates. */
    Set<String> referencedColumnNames() {
        Set<String> names = new TreeSet<>();
        for (Expression expr : expressions) {
            for (Attribute attribute : expr.references()) {
                names.add(attribute.name());
            }
        }
        return names;
    }

    /**
     * Returns the set of column names referenced by the pushed filter expressions.
     * This is useful for identifying which columns participate in predicates so that
     * they can be read even when not explicitly projected.
     */
    Set<String> predicateColumnNames() {
        return predicateColumnTypes().keySet();
    }

    /**
     * Returns the resolved ES|QL {@link DataType} for each column referenced by the pushed filter
     * expressions. Used when narrow-read projection fallback must reconstruct an unprojected
     * predicate column without losing the predicate's planned type (e.g. a {@code LONG} predicate
     * over a physical {@code INT32} column).
     */
    Map<String, DataType> predicateColumnTypes() {
        Map<String, DataType> types = new HashMap<>();
        for (Expression expr : expressions) {
            if (ParquetFilterPushdownSupport.isRootCidr(expr)) {
                CIDRMatch cm = (CIDRMatch) (expr instanceof Not not ? not.field() : expr);
                if (cm.ipField() instanceof NamedExpression ne) {
                    mergePredicateColumnType(types, ne);
                }
            } else {
                collectPredicateColumnTypes(expr, types, false);
            }
        }
        return types;
    }

    /**
     * Returns the subset of {@link #predicateColumnNames()} evaluated row-by-row during late
     * materialization (the union of {@link #columnNamesOf(Expression)} across all pushed
     * expressions). Unlike {@link #predicateColumnNames()}, this excludes columns referenced only
     * by nested {@link CIDRMatch} arms evaluated solely at row-group / dictionary level, keeping
     * them out of Phase 1 eager decoding under {@code ErrorPolicy.STRICT}.
     */
    Set<String> lateMaterializationColumnNames() {
        Set<String> names = new HashSet<>();
        for (Expression expr : expressions) {
            collectRootColumnNames(expr, names);
        }
        return names;
    }

    /** The columns of the leaves testing values, not only nullness: those {@link #evaluateOnDictionary} can serve. */
    Set<String> dictionaryIdColumnNames() {
        Set<String> names = new HashSet<>();
        for (Expression expr : expressions) {
            collectColumnNames(expr, names, true);
        }
        return names;
    }

    /**
     * Column and per-dictionary-entry matcher for a positive {@link StartsWith}, {@link EndsWith},
     * {@link Contains}, or {@link WildcardLike} leaf, or {@code null} when this leaf cannot drop a
     * row group by itself. Same bytes the late-mat evaluator tests. An empty needle matches every
     * non-null value, so it is not a probe. A virtual column is not a probe: the file may hold a
     * physical column of the same name while ES|QL reads the virtual value.
     */
    @Nullable
    DictionaryProbe dictionaryProbe(Expression expr) {
        if (expr instanceof StartsWith sw) {
            return needleProbe(keywordName(sw.singleValueField()), sw.prefix(), ByteMatchers::startsWith);
        }
        if (expr instanceof EndsWith ew) {
            return needleProbe(keywordName(ew.singleValueField()), ew.suffix(), ByteMatchers::endsWith);
        }
        if (expr instanceof Contains c) {
            return needleProbe(keywordName(c.singleValueField()), c.substr(), ByteMatchers::containsLiteral);
        }
        if (expr instanceof WildcardLike wl) {
            String column = keywordName(wl.field());
            if (column == null) {
                return null;
            }
            CompiledWildcard compiled = automatonFor(wl);
            if (compiled.matcher == null || compiled.matchesAll) {
                return null;
            }
            return new DictionaryProbe(column, matcherFor(compiled));
        }
        return null;
    }

    /**
     * A string dictionary probe: the keyword column name and the matcher applied to each sanitized entry.
     */
    record DictionaryProbe(String column, Predicate<BytesRef> matcher) {}

    @Nullable
    private static String keywordName(Expression field) {
        if (field instanceof NamedExpression ne && ne.dataType() == DataType.KEYWORD && PushdownPredicates.isVirtualColumn(ne) == false) {
            return ne.name();
        }
        return null;
    }

    @Nullable
    private static DictionaryProbe needleProbe(@Nullable String column, Expression literal, BiPredicate<BytesRef, BytesRef> op) {
        if (column == null || literal instanceof Literal == false) {
            return null;
        }
        Predicate<BytesRef> matcher = needleMatcher(literalValueOf(literal), op);
        return matcher == null ? null : new DictionaryProbe(column, matcher);
    }

    @Nullable
    private static Predicate<BytesRef> needleMatcher(@Nullable Object literal, BiPredicate<BytesRef, BytesRef> op) {
        if (literal == null) {
            return null;
        }
        BytesRef needle = toByteRef(literal);
        if (needle.length == 0) {
            return null;
        }
        return value -> op.test(value, needle);
    }

    /**
     * Returns the set of column names referenced by a single expression.
     * Used by multi-stage Phase 1 to group expressions into per-column stages.
     */
    static Set<String> columnNamesOf(Expression expr) {
        Set<String> names = new HashSet<>();
        collectRootColumnNames(expr, names);
        return names;
    }

    private static void collectRootColumnNames(Expression expr, Set<String> names) {
        if (ParquetFilterPushdownSupport.isRootCidr(expr)) {
            CIDRMatch cm = (CIDRMatch) (expr instanceof Not not ? not.field() : expr);
            if (cm.ipField() instanceof NamedExpression ne) {
                names.add(ne.name());
            }
            return;
        }
        collectColumnNames(expr, names);
    }

    private static void collectPredicateColumnTypes(Expression expr, Map<String, DataType> types, boolean underNot) {
        if (expr instanceof And and) {
            collectPredicateColumnTypes(and.left(), types, underNot);
            collectPredicateColumnTypes(and.right(), types, underNot);
        } else if (expr instanceof Or or) {
            collectPredicateColumnTypes(or.left(), types, underNot);
            collectPredicateColumnTypes(or.right(), types, underNot);
        } else if (expr instanceof Not not) {
            collectPredicateColumnTypes(not.field(), types, true);
        } else if (expr instanceof CIDRMatch cm && cm.ipField() instanceof NamedExpression ne) {
            if (underNot == false && parseCidrIntervals(cm) != null) {
                mergePredicateColumnType(types, ne);
            }
        } else {
            collectColumnTypes(expr, types, false);
        }
    }

    private static void collectColumnNames(Expression expr, Set<String> names) {
        collectColumnNames(expr, names, false);
    }

    private static void collectColumnNames(Expression expr, Set<String> names, boolean valueLeavesOnly) {
        collectColumns(expr, ne -> names.add(ne.name()), valueLeavesOnly);
    }

    private static void collectColumnTypes(Expression expr, Map<String, DataType> types, boolean valueLeavesOnly) {
        collectColumns(expr, ne -> mergePredicateColumnType(types, ne), valueLeavesOnly);
    }

    private static void mergePredicateColumnType(Map<String, DataType> types, NamedExpression ne) {
        DataType dt = ne.dataType();
        types.merge(ne.name(), dt, (existing, next) -> {
            if (existing == null || existing == DataType.NULL || existing == DataType.UNSUPPORTED) {
                return next;
            }
            if (next == null || next == DataType.NULL || next == DataType.UNSUPPORTED) {
                return existing;
            }
            if (existing.equals(next)) {
                return existing;
            }
            DataType common = EsqlDataTypeConverter.commonType(existing, next);
            return common != null ? common : existing;
        });
    }

    private static void collectColumns(Expression expr, Consumer<NamedExpression> sink, boolean valueLeavesOnly) {
        if (expr instanceof EsqlBinaryComparison bc && bc.left() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof In inExpr && inExpr.value() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof IsNull isNull && isNull.field() instanceof NamedExpression ne) {
            if (valueLeavesOnly == false) {
                sink.accept(ne);
            }
        } else if (expr instanceof IsNotNull isNotNull && isNotNull.field() instanceof NamedExpression ne) {
            if (valueLeavesOnly == false) {
                sink.accept(ne);
            }
        } else if (expr instanceof Range range && range.value() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof And and) {
            collectColumns(and.left(), sink, valueLeavesOnly);
            collectColumns(and.right(), sink, valueLeavesOnly);
        } else if (expr instanceof Or or) {
            collectColumns(or.left(), sink, valueLeavesOnly);
            collectColumns(or.right(), sink, valueLeavesOnly);
        } else if (expr instanceof Not not) {
            collectColumns(not.field(), sink, valueLeavesOnly);
        } else if (expr instanceof MvContains mvContains && mvContains.left() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof MvIntersects mvIntersects && mvIntersects.left() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof MvInRange mvInRange && mvInRange.field() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof MvCompare mvCompare && mvCompare.field() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof StartsWith sw && sw.singleValueField() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof Contains c && c.singleValueField() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof EndsWith ew && ew.singleValueField() instanceof NamedExpression ne) {
            sink.accept(ne);
        } else if (expr instanceof WildcardLike wl && wl.field() instanceof NamedExpression ne) {
            sink.accept(ne);
        }
    }

    /**
     * Evaluates the held filter expressions against {@code predicateBlocks} and returns a
     * survivor mask. Returns {@code null} when every row survives (the caller can then skip
     * compaction entirely); otherwise returns {@code reusable} populated with the surviving
     * positions. Equivalent to calling the four-argument overload with a {@code null}
     * dictionary cache — no cross-batch memoization, dictionary bitmaps are recomputed on
     * every call. Used by tests and by call sites that have no row-group lifecycle to hand
     * a cache to.
     */
    WordMask evaluateFilter(Map<String, Block> predicateBlocks, int rowCount, WordMask reusable) {
        return evaluateFilter(predicateBlocks, rowCount, reusable, null);
    }

    /**
     * Same as {@link #evaluateFilter(Map, int, WordMask)} but reuses dictionary-match bitmaps
     * across batches via {@code dictCache}, a map keyed by leaf {@link Expression} identity
     * holding one {@code boolean[]} per pushed predicate. The caller (typically
     * {@link OptimizedParquetColumnIterator#dictionaryBitmapsForCurrentRowGroup}) is
     * responsible for handing in a map scoped to the current row group — within a row group
     * the dictionary content is fixed so memoized results remain valid for every batch.
     *
     * <p>A {@code null} cache is permitted and preserves the original per-batch behavior;
     * this matters for callers that do not know the row-group lifecycle (e.g. unit tests).
     * An {@link IntegerDictionaryIds.RowGroupMemo} also lets integer leaves be tested per
     * dictionary entry.
     */
    WordMask evaluateFilter(
        Map<String, Block> predicateBlocks,
        int rowCount,
        WordMask reusable,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        return evaluateFilter(predicateBlocks, rowCount, reusable, dictCache, null);
    }

    WordMask evaluateFilter(
        Map<String, Block> predicateBlocks,
        int rowCount,
        WordMask reusable,
        @Nullable Map<Expression, boolean[]> dictCache,
        @Nullable Consumer<String> warningSink
    ) {
        return evaluateExpressions(expressions, predicateBlocks, rowCount, reusable, dictCache, warningSink);
    }

    /**
     * Evaluates a conjunctively AND-ed {@code subset} of pushed expressions against
     * {@code predicateBlocks} and returns a survivor mask, or {@code null} when every row
     * survives. Used both by {@link #evaluateFilter} for the full expression list and by
     * staged predicate evaluation in {@link OptimizedParquetColumnIterator}.
     */
    WordMask evaluateExpressions(
        List<Expression> subset,
        Map<String, Block> predicateBlocks,
        int rowCount,
        WordMask reusable,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        return evaluateExpressions(subset, predicateBlocks, rowCount, reusable, dictCache, null);
    }

    WordMask evaluateExpressions(
        List<Expression> subset,
        Map<String, Block> predicateBlocks,
        int rowCount,
        WordMask reusable,
        @Nullable Map<Expression, boolean[]> dictCache,
        @Nullable Consumer<String> warningSink
    ) {
        reusable.setAll(rowCount);
        lastEvaluateExpressionCalls = 0;
        int evaluated = 0;
        for (Expression expr : subset) {
            // Only YES-pushed expressions emit reader-side warnings; RECHECK expressions stay in FilterExec,
            // which emits the standard ES|QL warning itself if a multivalued row reaches it.
            Consumer<String> exprWarningSink = warningSink != null && isYesPushed(expr) ? warningSink : null;
            WordMask exprResult = ParquetFilterPushdownSupport.isRootCidrStructure(expr)
                ? evaluateRootCidr(expr, predicateBlocks, rowCount, reusable, exprWarningSink)
                : evaluateExpression(expr, predicateBlocks, rowCount, reusable, dictCache, exprWarningSink);
            assert exprResult != null || isYesPushed(expr) == false
                : "YES-pushed expression must evaluate to a non-null survivor mask: " + expr;
            evaluated++;
            if (exprResult != null) {
                reusable.and(exprResult);
                // Early exit when no rows survive the conjunction so far. Subsequent expressions
                // would only AND further (the result can never grow); their evaluation cost —
                // notably the per-batch dictionary scan that does not consult the intermediate
                // mask — is therefore pure waste. WordMask#isEmpty is a 128-word scan for an
                // 8192-row batch, trivially cheap next to a dictionary scan of thousands of
                // entries plus an ordinal-to-boolean per-row mapping. Plan-time ordering by
                // FilterEvaluationOrderEstimator places selective predicates first, which is
                // what makes this short-circuit effective in practice (the discriminating
                // predicate runs first, then we skip the rest when its batch has no survivors).
                if (reusable.isEmpty()) {
                    lastExpressionsEvaluated = evaluated;
                    return reusable;
                }
            }
        }
        lastExpressionsEvaluated = evaluated;
        if (reusable.isAll()) {
            return null;
        }
        return reusable;
    }

    // Test-only observability. {@code lastExpressionsEvaluated} counts the number of
    // top-level conjuncts the most recent evaluateFilter actually walked before either
    // short-circuiting on an empty mask or running to completion.
    // {@code lastEvaluateExpressionCalls} counts every entry to {@code evaluateExpression}
    // and {@code evaluateNot} — including recursive descents into nested And/Or/Not — and
    // resets at the start of each evaluateFilter. The pair lets tests distinguish the
    // top-level loop's early exit from the nested-And short-circuit. Production code does
    // not read these fields.
    private int lastExpressionsEvaluated;
    private int lastEvaluateExpressionCalls;

    int lastExpressionsEvaluatedForTesting() {
        return lastExpressionsEvaluated;
    }

    int lastEvaluateExpressionCallsForTesting() {
        return lastEvaluateExpressionCalls;
    }

    // Note: not static — uses the per-instance automaton cache in evaluateWildcardLike.
    // The intermediateMask is the cumulative AND of all previously evaluated conjuncts;
    // expensive evaluators (LIKE, StartsWith) use it to skip already-eliminated rows. The
    // dictCache (optional) memoizes per-batch dictionary-match bitmaps for the lifetime of
    // one row group; the caller owns the lifecycle (see
    // OptimizedParquetColumnIterator#dictionaryBitmapsForCurrentRowGroup).
    private boolean declinesMultivaluedRecheck(Expression field, @Nullable Block block) {
        return block != null
            && block.mayHaveMultivaluedFields()
            && field instanceof NamedExpression ne
            && recheckMultivaluedColumns.contains(ne.name());
    }

    private static void maybeWarnMultiValue(
        Expression expr,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Consumer<String> warningSink
    ) {
        if (warningSink == null || block.mayHaveMultivaluedFields() == false) {
            return;
        }
        for (int i = 0; i < rowCount; i++) {
            if ((intermediateMask == null || intermediateMask.get(i)) && block.getValueCount(i) > 1) {
                Source source = expr.source();
                warningSink.accept(formatMultiValueWarningHeader(source));
                warningSink.accept(formatMultiValueWarningDetail(source));
                return;
            }
        }
    }

    private WordMask evaluateExpression(
        Expression expr,
        Map<String, Block> blocks,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache,
        @Nullable Consumer<String> warningSink
    ) {
        lastEvaluateExpressionCalls++;
        if (expr instanceof EsqlBinaryComparison bc && bc.left() instanceof NamedExpression ne && bc.right().foldable()) {
            Block block = blocks.get(ne.name());
            if (block == null) {
                return missingColumnMask(ne, blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(ne, block)) {
                return null;
            }
            Object literal = literalValueOf(bc.right());
            if (literal == null) {
                return null;
            }
            maybeWarnMultiValue(bc, block, rowCount, intermediateMask, warningSink);
            return evaluateComparison(bc, bc, block, literal, rowCount, intermediateMask, dictCache);
        }
        if (expr instanceof In inExpr && inExpr.value() instanceof NamedExpression ne) {
            Block block = blocks.get(ne.name());
            if (block == null) {
                return missingColumnMask(ne, blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(ne, block)) {
                return null;
            }
            maybeWarnMultiValue(inExpr, block, rowCount, intermediateMask, warningSink);
            return evaluateIn(inExpr, block, rowCount, dictCache);
        }
        if (expr instanceof IsNull isNull && isNull.field() instanceof NamedExpression ne) {
            Block block = blocks.get(ne.name());
            if (block == null) {
                return null;
            }
            WordMask mask = new WordMask();
            // Fast path: the block has no nulls at all -> the survivor set is empty.
            // mayHaveNulls() is O(1) on every Block implementation; skipping the per-row
            // scan avoids rowCount calls to isNull() on the (very common) no-null case.
            // The zeroed mask is the correct result and contributes to the empty-mask
            // early exit in evaluateFilter for batches where this conjunct fires first.
            if (block.mayHaveNulls() == false) {
                mask.reset(rowCount);
                return mask;
            }
            mask.reset(rowCount);
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    mask.set(i);
                }
            }
            return mask;
        }
        if (expr instanceof IsNotNull isNotNull && isNotNull.field() instanceof NamedExpression ne) {
            Block block = blocks.get(ne.name());
            if (block == null) {
                return null;
            }
            // IsNotNull is exactly "the non-null rows", which is the primitive shared by
            // the LIKE "*" shortcut and the dictionary ALL fast path. The mayHaveNulls()
            // gate inside maskNonNullRows means a block with no nulls collapses to a
            // single setAll without scanning rows.
            return maskNonNullRows(block, rowCount);
        }
        if (expr instanceof Range range && range.value() instanceof NamedExpression ne) {
            Block block = blocks.get(ne.name());
            if (block == null) {
                return null;
            }
            if (declinesMultivaluedRecheck(ne, block)) {
                return null;
            }
            maybeWarnMultiValue(range, block, rowCount, intermediateMask, warningSink);
            return evaluateRange(range, range, block, rowCount, dictCache);
        }
        // ---- multivalue comparison functions ----------------------------------------------------
        // Each form is an any-value existential, and each is answered by the arm of its scalar sibling. That is exact
        // only where the column holds one value per row, so every form goes through singleValuedBlock and declines
        // otherwise; the rows then reach the retained FilterExec, which evaluates the real function.
        //
        // The bounds are read EXACTLY, through the function's own includeBound/includeLower/includeUpper, never as
        // a superset. evaluateNot negates whatever these return, and the complement of a superset is a subset of the
        // true complement, so an inclusive stand-in for an exclusive bound would drop the boundary row under NOT
        // with nothing left to restore it.
        //
        // These functions are two-valued: a null field is the empty set and answers false, so NOT answers true. The
        // scalar arm leaves a null position at bit 0, which negates to 1, as it should. That depends on evaluateNot
        // seeing the mv_ form rather than the sibling built here: valueColumnBlockForNot recognises the scalar
        // comparison types, and its tvlNegate would drop those null rows, which is right for f == v and wrong here.
        if (expr instanceof MvContains mv) {
            Block block = singleValuedBlock(mv.left(), blocks);
            Object value = block == null ? null : scalarBoundOf(mv.right());
            if (value == null || value instanceof List) {
                return null; // a list-valued mv_contains is "contains all of these", not an equality
            }
            return evaluateComparison(mv, new Equals(mv.source(), mv.left(), mv.right(), null), block, value, rowCount, dictCache);
        }
        if (expr instanceof MvIntersects mv) {
            Block block = singleValuedBlock(mv.left(), blocks);
            if (block == null) {
                return null;
            }
            return evaluateIn(mv, block, rowCount, dictCache);
        }
        if (expr instanceof MvInRange mv) {
            Block block = singleValuedBlock(mv.field(), blocks);
            if (block == null || scalarBoundOf(mv.lower()) == null || scalarBoundOf(mv.upper()) == null) {
                return null;
            }
            Range exact = new Range(mv.source(), mv.field(), mv.lower(), mv.includeLower(), mv.upper(), mv.includeUpper(), null);
            return evaluateRange(mv, exact, block, rowCount, dictCache);
        }
        if (expr instanceof MvGreater mv) {
            Block block = singleValuedBlock(mv.field(), blocks);
            Object bound = block == null ? null : scalarBoundOf(mv.bound());
            if (bound == null) {
                return null;
            }
            EsqlBinaryComparison exact = mv.includeBound()
                ? new GreaterThanOrEqual(mv.source(), mv.field(), mv.bound(), null)
                : new GreaterThan(mv.source(), mv.field(), mv.bound(), null);
            return evaluateComparison(mv, exact, block, bound, rowCount, dictCache);
        }
        if (expr instanceof MvLess mv) {
            Block block = singleValuedBlock(mv.field(), blocks);
            Object bound = block == null ? null : scalarBoundOf(mv.bound());
            if (bound == null) {
                return null;
            }
            EsqlBinaryComparison exact = mv.includeBound()
                ? new LessThanOrEqual(mv.source(), mv.field(), mv.bound(), null)
                : new LessThan(mv.source(), mv.field(), mv.bound(), null);
            return evaluateComparison(mv, exact, block, bound, rowCount, dictCache);
        }
        if (expr instanceof And and) {
            WordMask left = evaluateExpression(and.left(), blocks, rowCount, intermediateMask, dictCache, warningSink);
            assert left != null
                || ParquetFilterPushdownSupport.pushabilityOfRewritten(
                    and,
                    recheckMultivaluedColumns
                ) != FilterPushdownSupport.Pushability.YES : "YES-pushed AND arm must evaluate to a non-null survivor mask: " + and.left();
            // Nested-AND empty-mask short-circuit. Mirrors the top-level early exit in
            // evaluateFilter: once the left arm has eliminated every row in this batch, no
            // result from the right arm can rescue a row (AND is monotone over the survivor
            // set), so evaluating right is pure waste — notably for predicates that do a
            // per-batch dictionary scan ignoring the intermediateMask. The outer
            // evaluateFilter loop only short-circuits between top-level conjuncts; this
            // catches the same waste inside a planner-produced nested And. Note: we do not
            // additionally tighten the intermediateMask passed to right with left's bits
            // here, to avoid the per-And allocation; the existing intermediateMask
            // threaded from the outer loop already carries the cumulative narrowing across
            // previously evaluated top-level conjuncts.
            if (left != null && left.isEmpty()) {
                return left;
            }
            WordMask right = evaluateExpression(and.right(), blocks, rowCount, intermediateMask, dictCache, warningSink);
            assert right != null
                || ParquetFilterPushdownSupport.pushabilityOfRewritten(
                    and,
                    recheckMultivaluedColumns
                ) != FilterPushdownSupport.Pushability.YES : "YES-pushed AND arm must evaluate to a non-null survivor mask: " + and.right();
            if (left != null && right != null) {
                left.and(right);
                return left;
            }
            return left != null ? left : right;
        }
        if (expr instanceof Or or) {
            WordMask left = evaluateExpression(or.left(), blocks, rowCount, intermediateMask, dictCache, warningSink);
            WordMask right = evaluateExpression(or.right(), blocks, rowCount, intermediateMask, dictCache, warningSink);
            if (left != null && right != null) {
                left.or(right);
                return left;
            }
            // conservative: if either arm is unknown, the whole OR is unknown
            return null;
        }
        if (expr instanceof Not not) {
            return evaluateNot(not.field(), blocks, rowCount, intermediateMask, dictCache, warningSink);
        }
        if (expr instanceof StartsWith sw) {
            Block block = namedBlock(sw.singleValueField(), blocks);
            if (block == null) {
                return missingColumnMask(sw.singleValueField(), blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(sw.singleValueField(), block)) {
                return null;
            }
            maybeWarnMultiValue(sw, block, rowCount, intermediateMask, warningSink);
            return evaluateStartsWith(sw, block, rowCount, intermediateMask, dictCache);
        }
        if (expr instanceof Contains c) {
            Block block = namedBlock(c.singleValueField(), blocks);
            if (block == null) {
                return missingColumnMask(c.singleValueField(), blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(c.singleValueField(), block)) {
                return null;
            }
            maybeWarnMultiValue(c, block, rowCount, intermediateMask, warningSink);
            return evaluateContains(c, block, rowCount, intermediateMask, dictCache);
        }
        if (expr instanceof EndsWith ew) {
            Block block = namedBlock(ew.singleValueField(), blocks);
            if (block == null) {
                return missingColumnMask(ew.singleValueField(), blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(ew.singleValueField(), block)) {
                return null;
            }
            maybeWarnMultiValue(ew, block, rowCount, intermediateMask, warningSink);
            return evaluateEndsWith(ew, block, rowCount, intermediateMask, dictCache);
        }
        if (expr instanceof WildcardLike wl) {
            Block block = namedBlock(wl.field(), blocks);
            if (block == null) {
                return missingColumnMask(wl.field(), blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(wl.field(), block)) {
                return null;
            }
            maybeWarnMultiValue(wl, block, rowCount, intermediateMask, warningSink);
            return evaluateWildcardLike(wl, block, rowCount, intermediateMask, dictCache);
        }
        return null;
    }

    // Evaluates the inner of a Not. Compound inners are De Morgan'd so a partial (over-admitting)
    // AND is never bitwise-negated; LIKE-family children keep their TVL helpers. Recurses on the
    // existing children rather than allocating Not wrappers or calling And.negate()/Or.negate()
    // (those rewrite Equals to NotEquals in the tree this evaluator walks).
    // Not(And) must stay RECHECK: De Morgan is TVL-exact when both arms evaluate, but an arm
    // unevaluable at runtime (e.g. Range over keyword) makes the whole mask null / all-survive,
    // the same YES-unsafe hazard as Or.
    private WordMask evaluateNot(
        Expression inner,
        Map<String, Block> blocks,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache,
        @Nullable Consumer<String> warningSink
    ) {
        lastEvaluateExpressionCalls++;
        // NOT (LIKE-family) needs TVL: null rows must stay filtered out, so each LIKE-family
        // child routes through a tvlNegate helper instead of the generic bitwise negate below.
        // YES pushability of WildcardLike/Contains/EndsWith depends on this branch.
        if (inner instanceof WildcardLike wl) {
            Block block = namedBlock(wl.field(), blocks);
            if (block == null) {
                return missingColumnMask(wl.field(), blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(wl.field(), block)) {
                return null;
            }
            maybeWarnMultiValue(wl, block, rowCount, intermediateMask, warningSink);
            return evaluateNotWildcardLike(wl, block, rowCount, intermediateMask, dictCache);
        }
        if (inner instanceof StartsWith sw) {
            Block block = namedBlock(sw.singleValueField(), blocks);
            if (block == null) {
                return missingColumnMask(sw.singleValueField(), blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(sw.singleValueField(), block)) {
                return null;
            }
            maybeWarnMultiValue(sw, block, rowCount, intermediateMask, warningSink);
            return evaluateNotStartsWith(sw, block, rowCount, intermediateMask, dictCache);
        }
        if (inner instanceof Contains c) {
            Block block = namedBlock(c.singleValueField(), blocks);
            if (block == null) {
                return missingColumnMask(c.singleValueField(), blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(c.singleValueField(), block)) {
                return null;
            }
            maybeWarnMultiValue(c, block, rowCount, intermediateMask, warningSink);
            return evaluateNotContains(c, block, rowCount, intermediateMask, dictCache);
        }
        if (inner instanceof EndsWith ew) {
            Block block = namedBlock(ew.singleValueField(), blocks);
            if (block == null) {
                return missingColumnMask(ew.singleValueField(), blocks, rowCount);
            }
            if (declinesMultivaluedRecheck(ew.singleValueField(), block)) {
                return null;
            }
            maybeWarnMultiValue(ew, block, rowCount, intermediateMask, warningSink);
            return evaluateNotEndsWith(ew, block, rowCount, intermediateMask, dictCache);
        }
        if (inner instanceof And and) {
            WordMask left = evaluateNot(and.left(), blocks, rowCount, intermediateMask, dictCache, warningSink);
            if (left == null) {
                return null;
            }
            WordMask right = evaluateNot(and.right(), blocks, rowCount, intermediateMask, dictCache, warningSink);
            if (right != null) {
                left.or(right);
                return left;
            }
            return null;
        }
        if (inner instanceof Or or) {
            WordMask left = evaluateNot(or.left(), blocks, rowCount, intermediateMask, dictCache, warningSink);
            if (left != null && left.isEmpty()) {
                return left;
            }
            WordMask right = evaluateNot(or.right(), blocks, rowCount, intermediateMask, dictCache, warningSink);
            if (left != null && right != null) {
                left.and(right);
                return left;
            }
            return left != null ? left : right;
        }
        if (inner instanceof Not n) {
            // Unwrap rather than negate a possibly over-admitting inner mask (e.g. Not(Or)
            // with an unevaluable arm returns a superset; negating that under-admits).
            return evaluateExpression(n.field(), blocks, rowCount, intermediateMask, dictCache, warningSink);
        }
        if (inner instanceof EsqlBinaryComparison bc && bc.left() instanceof NamedExpression ne && blocks.get(ne.name()) == null) {
            return missingColumnMask(ne, blocks, rowCount);
        }
        if (inner instanceof In inExpr && inExpr.value() instanceof NamedExpression ne && blocks.get(ne.name()) == null) {
            return missingColumnMask(ne, blocks, rowCount);
        }
        WordMask mask = evaluateExpression(inner, blocks, rowCount, intermediateMask, dictCache, warningSink);
        if (mask != null) {
            // For value predicates on a single column, MV positions were correctly set to bit 0
            // by the inner evaluator. A plain negate() would flip them to bit 1 (survivors),
            // which would violate SQL TVL under Pushability.YES (missing filter exec) and cause
            // unnecessary Parquet decoding for every MV row under RECHECK; tvlNegate preserves TVL.
            Block valueBlock = valueColumnBlockForNot(inner, blocks);
            if (valueBlock != null) {
                return tvlNegate(mask, valueBlock, rowCount);
            }
            mask.negate();
            return mask;
        }
        return null;
    }

    /**
     * Returns the {@link Block} mapped from {@code field}'s column name, or {@code null} when
     * {@code field} is not a {@link NamedExpression} or no block is registered. Centralises the
     * "field-as-name → block" dispatch idiom used by every per-predicate branch above.
     */
    @Nullable
    private static Block namedBlock(Expression field, Map<String, Block> blocks) {
        if (field instanceof NamedExpression ne) {
            return blocks.get(ne.name());
        }
        return null;
    }

    /**
     * An mv_ form's operand as a single scalar, or {@code null} when it is not a literal, is null, or is list-valued.
     * canConvert declines all three at the top level, but canConvert(And) is an OR of its arms, so an And whose other arm
     * converts carries such an operand past it — and a user can write that shape, including a column as the operand.
     * Both paths therefore decline the operand themselves rather than cast it or throw on it.
     */
    private static Object scalarBoundOf(Expression bound) {
        Object value = literalValueOrNull(bound);
        return value instanceof List ? null : value;
    }

    /** The value of a literal operand, or {@code null} for anything else; the mv_ arms decline on {@code null}. */
    private static Object literalValueOrNull(Expression operand) {
        return operand instanceof Literal literal ? literal.value() : null;
    }

    /**
     * The decoded block for an mv_ form's field when the scalar arms can answer for it exactly, or {@code null}.
     *
     * <p>The scalar arms keep a position only when it holds exactly one value, which is the any-value answer only for
     * a column that cannot hold more. This check is load-bearing rather than defensive: resolveNestedPrimitive
     * declines a repeated column on the statistics path only, while canPush tests the ES|QL type and the reader maps a
     * LIST column to its element type, so a genuinely multivalued block does arrive here.
     *
     * <p>A double block declines too. Scalar comparisons now use IEEE operators, matching the mv_ functions, but
     * the mv_ path has not been proven against signed zero and NaN together with FilterExec; it stays conservative
     * (all rows survive) rather than answering.
     */
    private static Block singleValuedBlock(Expression field, Map<String, Block> blocks) {
        if (field instanceof NamedExpression ne) {
            Block block = blocks.get(ne.name());
            return block == null || block.mayHaveMultivaluedFields() || block.elementType() == ElementType.DOUBLE ? null : block;
        }
        return null;
    }

    /**
     * Returns an all-zero (no-survivors) {@link WordMask} when {@code field} is a non-virtual
     * {@link NamedExpression} whose name is absent from {@code blocks}, or {@code null} (all-rows-
     * survive) in every other case.
     *
     * <p>An absent non-virtual named field means the file lacks that column: it is null-filled
     * above the reader by {@code SchemaAdaptingIterator}. No LIKE-family pattern matches null, so
     * zero rows from this batch must survive. These conjuncts carry
     * {@link org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability#YES}
     * (dropped from {@code FilterExec}), so returning the all-survive {@code null} here is final
     * and wrong.
     *
     * <p>Virtual columns ({@code _file.*}) are materialized downstream by
     * {@code VirtualColumnIterator} with real values — not nulls. A virtual-column LIKE conjunct
     * should never reach YES (see {@link ParquetFilterPushdownSupport#isLikeFamily}), so this path
     * is unreachable for them today. The guard is kept as defence in depth: if that invariant were
     * ever violated, returning the conservative {@code null} here is over-inclusive (wrong-high
    * count), but not over-exclusive (wrong-zero-count).
     *
     * <p>Callers mutate returned masks in place ({@code left.and(right)}, etc.), so the mask must
     * be freshly allocated per call — no shared constant.
     */
    @Nullable
    private static WordMask missingColumnMask(Expression field, Map<String, Block> blocks, int rowCount) {
        if (field instanceof NamedExpression ne
            && PushdownPredicates.isVirtualColumn(ne) == false
            && blocks.containsKey(ne.name()) == false) {
            WordMask mask = new WordMask();
            mask.reset(rowCount);
            return mask;
        }
        return null;
    }

    /**
     * Returns the single column block referenced by a value predicate so the generic {@code Not}
     * handler can call {@link #tvlNegate} and avoid materialising MV rows unnecessarily.
     * Returns {@code null} for position-level predicates ({@code IsNull}/{@code IsNotNull}) whose
     * MV semantics are already correct without zeroing, and for compound sub-expressions where no
     * single block dominates.
     */
    @Nullable
    private static Block valueColumnBlockForNot(Expression inner, Map<String, Block> blocks) {
        if (inner instanceof EsqlBinaryComparison bc && bc.left() instanceof NamedExpression ne) {
            return blocks.get(ne.name());
        }
        if (inner instanceof In inExpr && inExpr.value() instanceof NamedExpression ne) {
            return blocks.get(ne.name());
        }
        if (inner instanceof Range range && range.value() instanceof NamedExpression ne) {
            return blocks.get(ne.name());
        }
        return null;
    }

    /**
     * True when {@code block} decodes entirely null, in which case the caller must return the
     * zeroed {@code mask} without consulting the {@code instanceof} chain below it.
     *
     * <p>{@code ConstantNullBlock} implements every typed block interface at once, so an all-null
     * batch otherwise binds whichever arm is tested first — {@code IntBlock} — regardless of the
     * column's real type, and casts a non-numeric plan literal to {@code Number}
     * (elastic/elasticsearch#157313).
     *
     * <p>Zero survivors is the exact answer, not a conservative one: {@code NULL <op> literal},
     * {@code NULL IN (...)} and {@code NULL} within a range are SQL-UNKNOWN, and UNKNOWN never
     * survives a filter. Exactness matters because once a mask leaves the pushdown it can only be
     * narrowed, so an over-wide mask is recoverable by RECHECK and an over-narrow one is not.
     */
    private static boolean allNullShortCircuit(Block block, int rowCount, WordMask mask) {
        assert rowCount == block.getPositionCount()
            : "predicate blocks are decoded at exactly rowCount positions; got " + block.getPositionCount() + " for " + rowCount;
        assert mask.isEmpty() : "caller must reset the mask before the short-circuit";
        return block.areAllValuesNull();
    }

    @Nullable
    static byte[][] parseCidrIntervals(CIDRMatch cm) {
        if (!(cm.ipField() instanceof NamedExpression field)
            || PushdownPredicates.isVirtualColumn(field)
            || field.dataType() != DataType.IP
            || cm.matches() == null
            || cm.matches().isEmpty()) {
            return null;
        }
        byte[][] intervals = new byte[cm.matches().size() * 2][];
        for (int i = 0; i < cm.matches().size(); i++) {
            if (!(cm.matches().get(i) instanceof Literal lit)) {
                return null;
            }
            Object val = lit.value();
            String cidr = val instanceof BytesRef br ? br.utf8ToString() : (val instanceof String s ? s : null);
            if (cidr == null) {
                return null;
            }
            try {
                if (cidr.contains("/")) {
                    Tuple<byte[], byte[]> range = CIDRUtils.getLowerUpper(InetAddresses.parseCidr(cidr));
                    intervals[2 * i] = CIDRUtils.encode(range.v1());
                    intervals[2 * i + 1] = CIDRUtils.encode(range.v2());
                } else {
                    byte[] addr = CIDRUtils.encode(InetAddresses.forString(cidr).getAddress());
                    intervals[2 * i] = addr;
                    intervals[2 * i + 1] = addr;
                }
            } catch (IllegalArgumentException e) {
                return null;
            }
        }
        return intervals;
    }

    @Nullable
    private IpIntervalSetPredicate cachedCidrPredicate(CIDRMatch cm) {
        synchronized (cidrIntervalCache) {
            IpIntervalSetPredicate cached = cidrIntervalCache.get(cm);
            if (cached != null) {
                return cached == INVALID_CIDR_PREDICATE ? null : cached;
            }
            byte[][] parsed = parseCidrIntervals(cm);
            IpIntervalSetPredicate predicate = parsed != null ? IpIntervalSetPredicate.of(parsed) : INVALID_CIDR_PREDICATE;
            cidrIntervalCache.put(cm, predicate);
            return parsed != null ? predicate : null;
        }
    }

    @Nullable
    private WordMask evaluateRootCidr(
        Expression expr,
        Map<String, Block> blocks,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Consumer<String> warningSink
    ) {
        lastEvaluateExpressionCalls++;
        boolean negated = expr instanceof Not;
        CIDRMatch cm = (CIDRMatch) (negated ? ((Not) expr).field() : expr);
        Block block = namedBlock(cm.ipField(), blocks);
        if (block == null) {
            return cachedCidrPredicate(cm) == null ? null : missingColumnMask(cm.ipField(), blocks, rowCount);
        }
        if (declinesMultivaluedRecheck(cm.ipField(), block)) {
            return null;
        }
        WordMask mask = evaluateCidrMatch(cm, block, rowCount);
        if (mask == null) {
            return null;
        }
        maybeWarnMultiValue(cm, block, rowCount, intermediateMask, warningSink);
        return negated ? tvlNegate(mask, block, rowCount) : mask;
    }

    @Nullable
    private WordMask evaluateCidrMatch(CIDRMatch cm, Block block, int rowCount) {
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        if (allNullShortCircuit(block, rowCount, mask)) {
            return mask;
        }
        IpIntervalSetPredicate predicate = cachedCidrPredicate(cm);
        if (predicate == null || !(block instanceof BytesRefBlock bb)) {
            return null;
        }
        // Phase 1 declared ip blocks hold 16-byte StringUtils.parseIP-encoded BytesRefs; decline non-16-byte values.
        boolean mayHaveMv = block.mayHaveMultivaluedFields();
        BytesRef scratch = new BytesRef();
        for (int i = 0; i < rowCount; i++) {
            if (mayHaveMv ? block.getValueCount(i) != 1 : block.isNull(i)) {
                continue;
            }
            BytesRef br = bb.getBytesRef(mayHaveMv ? block.getFirstValueIndex(i) : i, scratch);
            if (br.length != 16) {
                return null;
            }
            if (predicate.contains(br.bytes, br.offset)) {
                mask.set(i);
            }
        }
        return mask;
    }

    static WordMask evaluateComparison(
        EsqlBinaryComparison bc,
        Block block,
        Object literal,
        int rowCount,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        return evaluateComparison(bc, bc, block, literal, rowCount, null, dictCache);
    }

    /**
     * As above, with the dictionary cache keyed on {@code cacheKey} rather than on the comparison itself. The mv_ arms
     * build their scalar sibling fresh for each batch, so keying on it would miss every time and leave another bitmap
     * behind until the row group ends; they pass their own node, which is the same instance for the whole query.
     */
    private static WordMask evaluateComparison(
        Expression cacheKey,
        EsqlBinaryComparison bc,
        Block block,
        Object literal,
        int rowCount,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        return evaluateComparison(cacheKey, bc, block, literal, rowCount, null, dictCache);
    }

    private static WordMask evaluateComparison(
        Expression cacheKey,
        EsqlBinaryComparison bc,
        Block block,
        Object literal,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        if (allNullShortCircuit(block, rowCount, mask)) {
            return mask;
        }
        if (block instanceof IntBlock ib) {
            if (literal instanceof Number == false) {
                return null;
            }
            int val = ((Number) literal).intValue();
            if (evaluateOnDictionary(dictCache, cacheKey, block, v -> compareResult(Long.compare(v, val), bc), true, mask, rowCount)) {
                return mask;
            }
            if (ib instanceof IntVectorBlock ivb) {
                evaluateIntVectorComparison(ivb.asVector(), val, bc, rowCount, mask);
            } else if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1 && compareResult(Integer.compare(ib.getInt(block.getFirstValueIndex(i)), val), bc)) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false && compareResult(Integer.compare(ib.getInt(i), val), bc)) {
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof LongBlock lb) {
            Long boxed = toLongValue(literal);
            if (boxed == null) {
                return null;
            }
            long val = boxed;
            if (evaluateOnDictionary(dictCache, cacheKey, block, v -> compareResult(Long.compare(v, val), bc), true, mask, rowCount)) {
                return mask;
            }
            if (lb instanceof LongVectorBlock lvb) {
                evaluateLongVectorComparison(lvb.asVector(), val, bc, rowCount, mask);
            } else if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1 && compareResult(Long.compare(lb.getLong(block.getFirstValueIndex(i)), val), bc)) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false && compareResult(Long.compare(lb.getLong(i), val), bc)) {
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof DoubleBlock db) {
            if (literal instanceof Number == false) {
                return null;
            }
            double val = ((Number) literal).doubleValue();
            if (db instanceof DoubleVectorBlock dvb) {
                evaluateDoubleVectorComparison(dvb.asVector(), val, bc, rowCount, mask);
            } else if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1 && ieeeCompare(db.getDouble(block.getFirstValueIndex(i)), val, bc)) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false && ieeeCompare(db.getDouble(i), val, bc)) {
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof OrdinalBytesRefBlock obb && shouldShortCircuitOnDictionary(obb)) {
            if (isBytesRefOrString(literal) == false) {
                return null;
            }
            // Dictionary short-circuit: evaluate the comparison once per dictionary entry,
            // then map each row's ordinal to a precomputed boolean. Avoids one string compareTo
            // per row in favor of one int lookup per row. The dictionary content is fixed
            // within a row group, so the bitmap is memoized across batches when dictCache is
            // provided — typically reducing dictSize * batchCount predicate calls to dictSize
            // per row group.
            BytesRef val = toByteRef(literal);
            Predicate<BytesRef> matcher = bytesRefComparisonMatcher(bc, val);
            boolean[] dictMatches = memoizedDictionaryMatches(dictCache, cacheKey, obb.getDictionaryVector(), matcher);
            applyDictionaryMatches(obb, dictMatches, mask, rowCount);
        } else if (block instanceof BytesRefVectorBlock bvb
            && (bc instanceof Equals || bc instanceof NotEquals)
            && bvb.asVector() instanceof DirectBytesRefVector direct) {
                if (isBytesRefOrString(literal) == false) {
                    return null;
                }
                assert bvb.mayHaveNulls() == false && bvb.mayHaveMultivaluedFields() == false;
                evaluateDirectBytesRefEquality(direct, toByteRef(literal), bc instanceof NotEquals, rowCount, intermediateMask, mask);
            } else if (block instanceof BytesRefBlock bb) {
                if (isBytesRefOrString(literal) == false) {
                    return null;
                }
                BytesRef val = toByteRef(literal);
                Predicate<BytesRef> matcher = bytesRefComparisonMatcher(bc, val);
                BytesRef scratch = new BytesRef();
                if (block.mayHaveMultivaluedFields()) {
                    for (int i = 0; i < rowCount; i++) {
                        if (block.getValueCount(i) == 1 && matcher.test(bb.getBytesRef(block.getFirstValueIndex(i), scratch))) {
                            mask.set(i);
                        }
                    }
                } else {
                    for (int i = 0; i < rowCount; i++) {
                        if (block.isNull(i) == false && matcher.test(bb.getBytesRef(i, scratch))) {
                            mask.set(i);
                        }
                    }
                }
            } else if (block instanceof BooleanBlock boolBlock) {
                if (literal instanceof Boolean == false) {
                    return null;
                }
                boolean val = (Boolean) literal;
                if (block.mayHaveMultivaluedFields()) {
                    for (int i = 0; i < rowCount; i++) {
                        if (block.getValueCount(i) == 1
                            && compareResult(Boolean.compare(boolBlock.getBoolean(block.getFirstValueIndex(i)), val), bc)) {
                            mask.set(i);
                        }
                    }
                } else {
                    for (int i = 0; i < rowCount; i++) {
                        if (block.isNull(i) == false && compareResult(Boolean.compare(boolBlock.getBoolean(i), val), bc)) {
                            mask.set(i);
                        }
                    }
                }
            } else {
                return null;
            }
        return mask;
    }

    private static void evaluateIntVectorComparison(IntVector vec, int val, EsqlBinaryComparison bc, int rowCount, WordMask mask) {
        if (vec instanceof ConstantIntVector civ) {
            if (rowCount > 0 && compareResult(Integer.compare(civ.getInt(0), val), bc)) {
                mask.setAll(rowCount);
            }
        } else if (vec instanceof IntArrayVector av) {
            if (bc instanceof Equals) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getInt(i) == val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof NotEquals) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getInt(i) != val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof LessThan) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getInt(i) < val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof LessThanOrEqual) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getInt(i) <= val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof GreaterThan) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getInt(i) > val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof GreaterThanOrEqual) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getInt(i) >= val) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (compareResult(Integer.compare(av.getInt(i), val), bc)) {
                        mask.set(i);
                    }
                }
            }
        } else {
            for (int i = 0; i < rowCount; i++) {
                if (compareResult(Integer.compare(vec.getInt(i), val), bc)) {
                    mask.set(i);
                }
            }
        }
    }

    private static void evaluateLongVectorComparison(LongVector vec, long val, EsqlBinaryComparison bc, int rowCount, WordMask mask) {
        if (vec instanceof ConstantLongVector clv) {
            if (rowCount > 0 && compareResult(Long.compare(clv.getLong(0), val), bc)) {
                mask.setAll(rowCount);
            }
        } else if (vec instanceof LongArrayVector av) {
            if (bc instanceof Equals) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getLong(i) == val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof NotEquals) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getLong(i) != val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof LessThan) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getLong(i) < val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof LessThanOrEqual) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getLong(i) <= val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof GreaterThan) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getLong(i) > val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof GreaterThanOrEqual) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getLong(i) >= val) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (compareResult(Long.compare(av.getLong(i), val), bc)) {
                        mask.set(i);
                    }
                }
            }
        } else {
            for (int i = 0; i < rowCount; i++) {
                if (compareResult(Long.compare(vec.getLong(i), val), bc)) {
                    mask.set(i);
                }
            }
        }
    }

    private static void evaluateDoubleVectorComparison(DoubleVector vec, double val, EsqlBinaryComparison bc, int rowCount, WordMask mask) {
        if (vec instanceof ConstantDoubleVector cdv) {
            if (rowCount > 0 && ieeeCompare(cdv.getDouble(0), val, bc)) {
                mask.setAll(rowCount);
            }
        } else if (vec instanceof DoubleArrayVector av) {
            if (bc instanceof Equals) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getDouble(i) == val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof NotEquals) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getDouble(i) != val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof LessThan) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getDouble(i) < val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof LessThanOrEqual) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getDouble(i) <= val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof GreaterThan) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getDouble(i) > val) {
                        mask.set(i);
                    }
                }
            } else if (bc instanceof GreaterThanOrEqual) {
                for (int i = 0; i < rowCount; i++) {
                    if (av.getDouble(i) >= val) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (ieeeCompare(av.getDouble(i), val, bc)) {
                        mask.set(i);
                    }
                }
            }
        } else {
            for (int i = 0; i < rowCount; i++) {
                if (ieeeCompare(vec.getDouble(i), val, bc)) {
                    mask.set(i);
                }
            }
        }
    }

    /**
     * Returns the per-entry predicate for comparing a {@link BytesRef} block value to {@code val}.
     * For {@link Equals}/{@link NotEquals} this is {@link ByteMatchers#equals}, which routes
     * through the JDK's vectorized {@code Arrays#equals} intrinsic — the length pre-check rejects
     * the bulk of non-matching values without touching the byte content. For lexicographic
     * comparisons (LT, LE, GT, GE) the predicate falls back to {@link BytesRef#compareTo}, which
     * is the only correct semantic on UTF-8 byte order; the JDK still vectorizes the underlying
     * mismatch-finding step.
     */
    private static Predicate<BytesRef> bytesRefComparisonMatcher(EsqlBinaryComparison bc, BytesRef val) {
        if (bc instanceof Equals) {
            return entry -> ByteMatchers.equals(entry, val);
        }
        if (bc instanceof NotEquals) {
            return entry -> ByteMatchers.equals(entry, val) == false;
        }
        return entry -> compareResult(entry.compareTo(val), bc);
    }

    private static void evaluateDirectBytesRefEquality(
        DirectBytesRefVector direct,
        BytesRef val,
        boolean negate,
        int rowCount,
        @Nullable WordMask intermediateMask,
        WordMask mask
    ) {
        int[] offsets = direct.rawStartOffsets();
        assert rowCount <= direct.getPositionCount() && direct.getPositionCount() < offsets.length;
        int needleLen = val.length;
        if (needleLen == 0) {
            // Empty-string equality reduces to an offsets-only check with no byte[] dereference.
            for (int i = 0; i < rowCount; i++) {
                if (intermediateMask != null && intermediateMask.get(i) == false) {
                    continue;
                }
                if ((offsets[i] == offsets[i + 1]) != negate) {
                    mask.set(i);
                }
            }
            return;
        }
        byte[] data = direct.rawBytes();
        byte[] needle = val.bytes;
        int needleOff = val.offset;
        int needleEnd = needleOff + needleLen;
        for (int i = 0; i < rowCount; i++) {
            if (intermediateMask != null && intermediateMask.get(i) == false) {
                continue;
            }
            int start = offsets[i];
            int end = offsets[i + 1];
            boolean eq = end - start == needleLen && Arrays.equals(data, start, end, needle, needleOff, needleEnd);
            if (eq != negate) {
                mask.set(i);
            }
        }
    }

    private static boolean compareResult(int cmp, EsqlBinaryComparison bc) {
        if (bc instanceof Equals) {
            return cmp == 0;
        } else if (bc instanceof NotEquals) {
            return cmp != 0;
        } else if (bc instanceof LessThan) {
            return cmp < 0;
        } else if (bc instanceof LessThanOrEqual) {
            return cmp <= 0;
        } else if (bc instanceof GreaterThan) {
            return cmp > 0;
        } else if (bc instanceof GreaterThanOrEqual) {
            return cmp >= 0;
        }
        return true;
    }

    /**
     * ES|QL double comparisons are IEEE-754 ({@code ==}, {@code <}, …), not {@link Double#compare}.
     * {@code Double.compare} separates {@code -0.0} from {@code 0.0} and ranks NaN above every
     * finite value; under {@code NOT} that too-loose ranking becomes a too-tight mask and drops
     * rows FilterExec never sees.
     */
    private static boolean ieeeCompare(double cell, double val, EsqlBinaryComparison bc) {
        if (bc instanceof Equals) {
            return cell == val;
        }
        if (bc instanceof NotEquals) {
            return cell != val;
        }
        if (bc instanceof LessThan) {
            return cell < val;
        }
        if (bc instanceof LessThanOrEqual) {
            return cell <= val;
        }
        if (bc instanceof GreaterThan) {
            return cell > val;
        }
        if (bc instanceof GreaterThanOrEqual) {
            return cell >= val;
        }
        throw new AssertionError("unexpected comparison " + bc.getClass().getName());
    }

    /**
     * parquet-java row-group filters order doubles with {@code Double.compare}. A predicate whose
     * literal is {@code ±0.0} or NaN can drop a matching group. NotEq / inverted ordered
     * predicates are declined separately: Parquet min/max omit NaN, so those can drop a
     * {finite, NaN} group the IEEE operator would keep. Late-mat still evaluates the filter.
     */
    private static boolean parquetDoubleStatsDisagreeWithIeee(double value) {
        return value == 0.0 || Double.isNaN(value);
    }

    private static Long toLongValue(Object literal) {
        if (literal instanceof Number n) {
            return n.longValue();
        }
        return null;
    }

    private static BytesRef toByteRef(Object literal) {
        if (literal instanceof BytesRef br) {
            return br;
        }
        if (literal instanceof String s) {
            return new BytesRef(s);
        }
        return new BytesRef(literal.toString());
    }

    /**
     * The non-null literal values of one IN-like expression ({@code null} when it is not evaluated here) and their sets,
     * one per block type, each built on first use. A set is fully built before it is published and never changed after,
     * so racing first uses may only build it more than once (benign).
     */
    private static final class InLiterals {
        @Nullable
        private final List<Object> values;
        private volatile Set<Integer> ints;
        private volatile Set<Long> longs;
        private volatile Set<Double> doubles;
        private volatile Set<BytesRef> refs;
        private volatile Set<Boolean> bools;
        private int builds; // test-only, see inLiteralSetBuildsForTesting

        InLiterals(@Nullable List<Object> values) {
            this.values = values;
        }

        Set<Integer> ints() {
            Set<Integer> set = ints;
            if (set == null) {
                builds++;
                Set<Integer> built = new HashSet<>();
                for (Object v : values) {
                    if (v instanceof Double || v instanceof Float) {
                        double dv = ((Number) v).doubleValue();
                        if (dv >= Integer.MIN_VALUE && dv <= Integer.MAX_VALUE && dv == Math.rint(dv)) {
                            built.add((int) dv);
                        }
                    } else {
                        long lv = ((Number) v).longValue();
                        if (lv >= Integer.MIN_VALUE && lv <= Integer.MAX_VALUE) {
                            built.add((int) lv);
                        }
                    }
                }
                ints = set = built;
            }
            return set;
        }

        Set<Long> longs() {
            Set<Long> set = longs;
            if (set == null) {
                longs = set = convert(v -> ((Number) v).longValue());
            }
            return set;
        }

        Set<Double> doubles() {
            Set<Double> set = doubles;
            if (set == null) {
                doubles = set = convert(v -> ((Number) v).doubleValue());
            }
            return set;
        }

        Set<BytesRef> refs() {
            Set<BytesRef> set = refs;
            if (set == null) {
                refs = set = convert(ParquetPushedExpressions::toByteRef);
            }
            return set;
        }

        Set<Boolean> bools() {
            Set<Boolean> set = bools;
            if (set == null) {
                bools = set = convert(v -> (Boolean) v);
            }
            return set;
        }

        // A bare HashSet: Set.copyOf probes with a floorMod and an unmodifiable view adds a shared call site, both per row.
        private <T> Set<T> convert(Function<Object, T> converter) {
            builds++;
            Set<T> set = new HashSet<>();
            for (Object v : values) {
                set.add(converter.apply(v));
            }
            return set;
        }
    }

    private InLiterals inLiteralsFor(Expression expr) {
        synchronized (inLiteralsCache) {
            return inLiteralsCache.computeIfAbsent(expr, e -> new InLiterals(inValues(e)));
        }
    }

    /**
     * The non-null literal values of an {@link In} or {@link MvIntersects}, or {@code null} when there are none or
     * when an {@code In} item is not a literal (e.g. a column reference carried through partial AND): skipping only
     * that item would drop matching rows, whereas null keeps all rows for the retained FilterExec under RECHECK.
     * Null elements are dropped, since they can match nothing.
     */
    @Nullable
    private static List<Object> inValues(Expression expr) {
        List<Object> values = new ArrayList<>();
        if (expr instanceof In in) {
            for (Expression item : in.list()) {
                if (item instanceof Literal lit) {
                    values.add(lit.value());
                } else {
                    return null;
                }
            }
        } else if (expr instanceof MvIntersects mv) {
            // One list-valued Literal, unlike In's list of literals.
            Object value = literalValueOrNull(mv.right());
            if (value instanceof List<?> list) {
                values.addAll(list);
            } else {
                values.add(value);
            }
        }
        values.removeIf(Objects::isNull);
        return values.isEmpty() ? null : values;
    }

    // Test hooks: IN-like expressions seen, and literal sets built across them (exact when single-threaded).
    int inLiteralsCacheSizeForTesting() {
        synchronized (inLiteralsCache) {
            return inLiteralsCache.size();
        }
    }

    int inLiteralSetBuildsForTesting() {
        synchronized (inLiteralsCache) {
            return inLiteralsCache.values().stream().mapToInt(l -> l.builds).sum();
        }
    }

    /**
     * Evaluates an {@link In} or {@link MvIntersects} {@code expr} (also the dictionary cache key, see
     * {@link #evaluateComparison}) with its literal set from {@link #inLiteralsFor}.
     */
    private WordMask evaluateIn(Expression expr, Block block, int rowCount, @Nullable Map<Expression, boolean[]> dictCache) {
        InLiterals literals = inLiteralsFor(expr);
        if (literals.values == null) {
            return null;
        }
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        if (allNullShortCircuit(block, rowCount, mask)) {
            return mask;
        }
        if (block instanceof IntBlock ib) {
            if (allInstancesOf(literals.values, Number.class) == false) {
                return null;
            }
            Set<Integer> intSet = literals.ints();
            if (evaluateOnDictionary(dictCache, expr, block, v -> intSet.contains((int) v), false, mask, rowCount)) {
                return mask;
            }
            if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1 && intSet.contains(ib.getInt(block.getFirstValueIndex(i)))) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false && intSet.contains(ib.getInt(i))) {
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof LongBlock lb) {
            if (allInstancesOf(literals.values, Number.class) == false) {
                return null;
            }
            Set<Long> longSet = literals.longs();
            if (evaluateOnDictionary(dictCache, expr, block, longSet::contains, false, mask, rowCount)) {
                return mask;
            }
            if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1 && longSet.contains(lb.getLong(block.getFirstValueIndex(i)))) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false && longSet.contains(lb.getLong(i))) {
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof DoubleBlock db) {
            if (allInstancesOf(literals.values, Number.class) == false) {
                return null;
            }
            Set<Double> doubleSet = literals.doubles();
            if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1 && doubleSet.contains(db.getDouble(block.getFirstValueIndex(i)))) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false && doubleSet.contains(db.getDouble(i))) {
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof OrdinalBytesRefBlock obb && shouldShortCircuitOnDictionary(obb)) {
            if (allBytesRefOrString(literals.values) == false) {
                return null;
            }
            Set<BytesRef> refSet = literals.refs();
            boolean[] dictMatches = memoizedDictionaryMatches(dictCache, expr, obb.getDictionaryVector(), refSet::contains);
            applyDictionaryMatches(obb, dictMatches, mask, rowCount);
        } else if (block instanceof BytesRefBlock bb) {
            if (allBytesRefOrString(literals.values) == false) {
                return null;
            }
            Set<BytesRef> refSet = literals.refs();
            BytesRef scratch = new BytesRef();
            if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1 && refSet.contains(bb.getBytesRef(block.getFirstValueIndex(i), scratch))) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false && refSet.contains(bb.getBytesRef(i, scratch))) {
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof BooleanBlock boolBlock) {
            if (allInstancesOf(literals.values, Boolean.class) == false) {
                return null;
            }
            Set<Boolean> boolSet = literals.bools();
            if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1 && boolSet.contains(boolBlock.getBoolean(block.getFirstValueIndex(i)))) {
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false && boolSet.contains(boolBlock.getBoolean(i))) {
                        mask.set(i);
                    }
                }
            }
        } else {
            return null;
        }
        return mask;
    }

    private static boolean allInstancesOf(List<Object> values, Class<?> expected) {
        for (Object value : values) {
            if (expected.isInstance(value) == false) {
                return false;
            }
        }
        return true;
    }

    private static boolean isBytesRefOrString(@Nullable Object value) {
        return value instanceof BytesRef || value instanceof String;
    }

    private static boolean allBytesRefOrString(List<Object> values) {
        for (Object value : values) {
            if (isBytesRefOrString(value) == false) {
                return false;
            }
        }
        return true;
    }

    /** {@code cacheKey} keys the dictionary matches, as in {@link #evaluateComparison}. */
    private static WordMask evaluateRange(
        Expression cacheKey,
        Range range,
        Block block,
        int rowCount,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        Object lower = literalValueOf(range.lower());
        Object upper = literalValueOf(range.upper());
        if (lower == null && upper == null) {
            return null;
        }
        boolean incLo = range.includeLower();
        boolean incHi = range.includeUpper();
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        if (allNullShortCircuit(block, rowCount, mask)) {
            return mask;
        }
        if (block instanceof IntBlock ib) {
            boolean hasLo = lower != null;
            boolean hasHi = upper != null;
            int lo = hasLo ? ((Number) lower).intValue() : 0;
            int hi = hasHi ? ((Number) upper).intValue() : 0;
            if (evaluateOnDictionary(dictCache, cacheKey, block, inRange(hasLo, lo, incLo, hasHi, hi, incHi), true, mask, rowCount)) {
                return mask;
            }
            if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1) {
                        int val = ib.getInt(block.getFirstValueIndex(i));
                        if (hasLo && (incLo ? val < lo : val <= lo)) continue;
                        if (hasHi && (incHi ? val > hi : val >= hi)) continue;
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false) {
                        int val = ib.getInt(i);
                        if (hasLo && (incLo ? val < lo : val <= lo)) continue;
                        if (hasHi && (incHi ? val > hi : val >= hi)) continue;
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof LongBlock lb) {
            boolean hasLo = lower != null;
            boolean hasHi = upper != null;
            long lo = hasLo ? ((Number) lower).longValue() : 0;
            long hi = hasHi ? ((Number) upper).longValue() : 0;
            if (evaluateOnDictionary(dictCache, cacheKey, block, inRange(hasLo, lo, incLo, hasHi, hi, incHi), true, mask, rowCount)) {
                return mask;
            }
            if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1) {
                        long val = lb.getLong(block.getFirstValueIndex(i));
                        if (hasLo && (incLo ? val < lo : val <= lo)) continue;
                        if (hasHi && (incHi ? val > hi : val >= hi)) continue;
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false) {
                        long val = lb.getLong(i);
                        if (hasLo && (incLo ? val < lo : val <= lo)) continue;
                        if (hasHi && (incHi ? val > hi : val >= hi)) continue;
                        mask.set(i);
                    }
                }
            }
        } else if (block instanceof DoubleBlock db) {
            boolean hasLo = lower != null;
            boolean hasHi = upper != null;
            double lo = hasLo ? ((Number) lower).doubleValue() : 0;
            double hi = hasHi ? ((Number) upper).doubleValue() : 0;
            if (block.mayHaveMultivaluedFields()) {
                for (int i = 0; i < rowCount; i++) {
                    if (block.getValueCount(i) == 1) {
                        double val = db.getDouble(block.getFirstValueIndex(i));
                        // NaN fails every IEEE bound test, so both continues are skipped and the
                        // row would be kept. MvInRange / FilterExec reject NaN; keeping it here
                        // makes NOT(range) drop the NaN row.
                        if (Double.isNaN(val)) continue;
                        if (hasLo && (incLo ? val < lo : val <= lo)) continue;
                        if (hasHi && (incHi ? val > hi : val >= hi)) continue;
                        mask.set(i);
                    }
                }
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (block.isNull(i) == false) {
                        double val = db.getDouble(i);
                        if (Double.isNaN(val)) continue;
                        if (hasLo && (incLo ? val < lo : val <= lo)) continue;
                        if (hasHi && (incHi ? val > hi : val >= hi)) continue;
                        mask.set(i);
                    }
                }
            }
        } else {
            return null;
        }
        return mask;
    }

    private static LongPredicate inRange(boolean hasLo, long lo, boolean incLo, boolean hasHi, long hi, boolean incHi) {
        return v -> (hasLo == false || (incLo ? v >= lo : v > lo)) && (hasHi == false || (incHi ? v <= hi : v < hi));
    }

    private static <T extends Comparable<T>> boolean inRange(T val, T lower, T upper, boolean includeLower, boolean includeUpper) {
        if (lower != null) {
            int cmp = val.compareTo(lower);
            if (includeLower ? cmp < 0 : cmp <= 0) {
                return false;
            }
        }
        if (upper != null) {
            int cmp = val.compareTo(upper);
            if (includeUpper ? cmp > 0 : cmp >= 0) {
                return false;
            }
        }
        return true;
    }

    private static WordMask evaluateStartsWith(
        StartsWith sw,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        Object prefixValue = literalValueOf(sw.prefix());
        if (prefixValue == null) {
            return null;
        }
        BytesRef prefix = toByteRef(prefixValue);
        // ByteMatchers#startsWith routes through Arrays#equals, which HotSpot intrinsifies on
        // x86 (AVX2/AVX-512) and ARM (NEON) with partial-inlining for sizes <= 64 bytes — typical
        // URL/path prefixes ("https://", "https://www.") fit comfortably in that fast path. The
        // helper performs the length pre-check internally.
        return evaluateLiteralPredicate(sw, block, rowCount, intermediateMask, dictCache, LiteralMatchKind.STARTS_WITH, prefix);
    }

    private static WordMask evaluateEndsWith(
        EndsWith ew,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        Object suffixValue = literalValueOf(ew.suffix());
        if (suffixValue == null) {
            return null;
        }
        BytesRef suffix = toByteRef(suffixValue);
        return evaluateLiteralPredicate(ew, block, rowCount, intermediateMask, dictCache, LiteralMatchKind.ENDS_WITH, suffix);
    }

    private static WordMask evaluateContains(
        Contains c,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        Object substrValue = literalValueOf(c.substr());
        if (substrValue == null) {
            return null;
        }
        BytesRef literal = toByteRef(substrValue);
        return evaluateLiteralPredicate(c, block, rowCount, intermediateMask, dictCache, LiteralMatchKind.CONTAINS, literal);
    }

    private enum LiteralMatchKind {
        STARTS_WITH,
        ENDS_WITH,
        CONTAINS
    }

    /**
     * Shared mask-builder for the LIKE-family literal predicates (StartsWith, EndsWith, Contains).
     * The dictionary path ignores {@code intermediateMask}, the scalar and packed-vector paths
     * honor it (same contract as evaluateWildcardLike).
     *
     * <p><b>Cache key.</b> {@code expr} is used as an <em>identity</em> key in {@code dictCache}
     * (intentional, matching the WildcardLike path): two structurally-equal but distinct
     * expression instances get separate cache slots. Switching to value-equality keying would
     * be correctness-safe but is a deliberate non-goal — it would couple cache reuse to ESQL
     * expression equality semantics, which evolve independently of this evaluator.
     */
    private static WordMask evaluateLiteralPredicate(
        Expression expr,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache,
        LiteralMatchKind kind,
        BytesRef target
    ) {
        if (block instanceof OrdinalBytesRefBlock obb && shouldShortCircuitOnDictionary(obb)) {
            Predicate<BytesRef> matcher = matcherFor(kind, target);
            WordMask mask = new WordMask();
            mask.reset(rowCount);
            boolean[] dictMatches = memoizedDictionaryMatches(dictCache, expr, obb.getDictionaryVector(), matcher);
            applyDictionaryMatches(obb, dictMatches, mask, rowCount);
            return mask;
        }
        if (block instanceof BytesRefVectorBlock bvb && bvb.asVector() instanceof DirectBytesRefVector direct) {
            assert bvb.mayHaveNulls() == false && bvb.mayHaveMultivaluedFields() == false;
            return switch (kind) {
                case STARTS_WITH -> applyDirectStartsWith(direct, rowCount, intermediateMask, target);
                case ENDS_WITH -> applyDirectEndsWith(direct, rowCount, intermediateMask, target);
                case CONTAINS -> applyDirectContains(direct, rowCount, intermediateMask, target);
            };
        }
        if (block instanceof BytesRefBlock bb) {
            return applyMatcherToBytesRefBlock(bb, rowCount, intermediateMask, matcherFor(kind, target));
        }
        return null;
    }

    private static Predicate<BytesRef> matcherFor(LiteralMatchKind kind, BytesRef target) {
        return switch (kind) {
            case STARTS_WITH -> entry -> ByteMatchers.startsWith(entry, target);
            case ENDS_WITH -> entry -> ByteMatchers.endsWith(entry, target);
            case CONTAINS -> entry -> ByteMatchers.containsLiteral(entry, target);
        };
    }

    /**
     * Adds TVL-correct null handling to an already-computed match mask from a LIKE-family
     * predicate, then negates. Shared by {@code NOT (Contains)} and {@code NOT (EndsWith)};
     * {@link #evaluateNotWildcardLike} inlines the same algorithm. Returns {@code null} when
     * {@code likeMask} is {@code null} (block type unsupported), preserving the conservative
     * "all rows survive" sentinel.
     */
    @Nullable
    private static WordMask tvlNegate(@Nullable WordMask likeMask, Block block, int rowCount) {
        if (likeMask == null) {
            return null;
        }
        // Set bit i for null/MV rows so the subsequent negate turns them into 0 (filtered out).
        // mayHaveNulls()/mayHaveMultivaluedFields() are cheap pre-checks that let the common
        // case (all single-valued, non-null) skip the per-row scan entirely.
        if (block.mayHaveNulls() || block.mayHaveMultivaluedFields()) {
            for (int i = 0; i < rowCount; i++) {
                if (block.getValueCount(i) != 1) {
                    likeMask.set(i);
                }
            }
        }
        likeMask.negate();
        return likeMask;
    }

    /**
     * Evaluates a {@link WildcardLike} predicate against a block of values, returning a survivor mask.
     *
     * <p>The implementation follows the same shape as {@link #evaluateStartsWith}: a dictionary
     * short-circuit for {@link OrdinalBytesRefBlock}s with {@code rowCount >= 2 * dictSize}, and a
     * scalar per-row fallback for plain {@link BytesRefBlock}s. The big win for high-volume scans
     * (e.g. {@code URL LIKE "*google*"} on web-traffic logs) comes from the dictionary path, which
     * collapses {@code O(rowCount)} automaton runs into {@code O(dictionarySize)} runs plus a
     * per-row int lookup.
     *
     * <p><b>Null semantics.</b> The mask is two-valued: a row's bit is set when the value is
     * non-null and the automaton accepts its bytes. Nulls map to bit {@code 0}, the same convention
     * as {@link #evaluateStartsWith} and the standard runtime
     * {@link org.elasticsearch.xpack.esql.expression.function.scalar.string.AutomataMatch#process}
     * (which returns {@code false} for null input). For a bare {@code col LIKE p}, this is the
     * SQL three-valued-logic answer ({@code NULL LIKE p} → unknown → not a survivor) and the
     * predicate can be pushed as
     * {@link org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability#YES}.
     *
     * <p><b>{@code NOT (col LIKE p)} semantics.</b> A naive {@link WordMask#negate} on this mask
     * is wrong for nulls: bit {@code 0} for "no match" is correctly flipped to bit {@code 1}, but
     * bit {@code 0} for "null" is also flipped to bit {@code 1} — and SQL TVL says
     * {@code NOT (NULL LIKE p)} is unknown and must not survive. The {@code Not(WildcardLike)}
     * branch in {@link #evaluateNot} routes through {@link #evaluateNotWildcardLike}, which
     * OR-s the explicit null mask before negating. <b>YES pushability for {@code NOT (col LIKE p)}
     * depends on that special case</b>, and on the gating in
     * {@link ParquetFilterPushdownSupport#isFullyEvaluable}, which only allows {@code YES} for
     * {@code Not} when its child is a bare {@link WildcardLike}.
     *
     * <p>Returns {@code null} — the conservative "all rows survive" sentinel — when the pattern is
     * unusable (failed to determinize), which {@link ParquetFilterPushdownSupport#canPush} prevents
     * at plan time by probing
     * {@link org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern#createAutomaton}
     * before granting YES.
     *
     * <p>The block-type arm below cannot produce that sentinel for a KEYWORD column, which matters
     * because this predicate is YES-eligible and therefore evaluated with {@code FilterExec}
     * already dropped: a silent all-survive would be a wrong answer, not a slow one. The reader
     * guarantees it — {@code PageColumnReader} decodes KEYWORD/TEXT through {@code readBytesBatch},
     * whose only outputs are an {@link OrdinalBytesRefBlock}, a {@link BytesRefBlock}, or a
     * {@code ConstantNullBlock} for an all-null batch. All three satisfy
     * {@code instanceof BytesRefBlock} (the ordinals block implements it, and the null block
     * implements every typed block interface), so an arm is always taken. The all-null case lands
     * on {@link BytesRefBlock} and {@code applyMatcherToBytesRefBlock}'s per-row null guard yields
     * the empty mask — TVL-correct, and the reason this family survived the input that broke the
     * value-comparison evaluators in elastic/elasticsearch#157313.
     * Both cases are safe under RECHECK because {@code FilterExec} re-checks; under YES they are
     * prevented at plan time by {@link ParquetFilterPushdownSupport#canPush}, which probes
     * {@link org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern#createAutomaton}
     * up front and falls back to RECHECK if it throws. The Parquet KEYWORD reader always produces
     * one of the two supported block types for a column the file stores as a string, so the
     * block-type {@code null} sentinel is reached only through a {@code union_by_name} file that
     * stores the keyword-reconciled column at another type (the cast to keyword runs above the
     * reader, and this method sees e.g. a {@code LongBlock}). For those columns
     * {@code PushFiltersToSource} keeps the conjunct in the {@code FilterExec} on top of pushing
     * it, so the all-survive answer is re-checked there and YES stays exact.
     */
    private WordMask evaluateWildcardLike(
        WildcardLike wl,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        CompiledWildcard compiled = automatonFor(wl);
        if (compiled.matcher == null) {
            return null;
        }
        if (compiled.matchesAll) {
            return maskSingleValuedRows(block, rowCount);
        }
        // Use the affix-contains dispatch when the pattern matches that shape; see CompiledWildcard.
        if (block instanceof OrdinalBytesRefBlock obb && shouldShortCircuitOnDictionary(obb)) {
            Predicate<BytesRef> matcher = matcherFor(compiled);
            WordMask mask = new WordMask();
            mask.reset(rowCount);
            boolean[] dictMatches = memoizedDictionaryMatches(dictCache, wl, obb.getDictionaryVector(), matcher);
            applyDictionaryMatches(obb, dictMatches, mask, rowCount);
            return mask;
        }
        if (block instanceof BytesRefVectorBlock bvb && bvb.asVector() instanceof DirectBytesRefVector direct) {
            assert bvb.mayHaveNulls() == false && bvb.mayHaveMultivaluedFields() == false;
            AffixBytes shape = compiled.shape();
            if (shape != null) {
                BytesRef prefix = shape.prefix();
                BytesRef literal = shape.literal();
                BytesRef suffix = shape.suffix();
                if (prefix == null && suffix == null && literal != null) {
                    return applyDirectContains(direct, rowCount, intermediateMask, literal);
                }
                if (literal == null && suffix == null && prefix != null) {
                    return applyDirectStartsWith(direct, rowCount, intermediateMask, prefix);
                }
                if (prefix == null && literal == null && suffix != null) {
                    return applyDirectEndsWith(direct, rowCount, intermediateMask, suffix);
                }
                return applyDirectAffixContains(direct, rowCount, intermediateMask, prefix, literal, suffix);
            }
            return applyDirectAutomaton(direct, rowCount, intermediateMask, compiled.matcher);
        }
        if (block instanceof BytesRefBlock bb) {
            return applyMatcherToBytesRefBlock(bb, rowCount, intermediateMask, matcherFor(compiled));
        }
        return null;
    }

    private static Predicate<BytesRef> matcherFor(CompiledWildcard compiled) {
        AffixBytes shape = compiled.shape();
        if (shape != null) {
            BytesRef prefix = shape.prefix();
            BytesRef literal = shape.literal();
            BytesRef suffix = shape.suffix();
            return entry -> ByteMatchers.affixContains(entry, prefix, literal, suffix);
        }
        ByteRunAutomaton runner = compiled.matcher;
        return entry -> runner.run(entry.bytes, entry.offset, entry.length);
    }

    /**
     * Evaluates {@code NOT (col LIKE p)} with SQL three-valued logic.
     *
     * <p>The straightforward {@code WordMask#negate} flip on the result of
     * {@link #evaluateWildcardLike} is wrong for null rows: the inner mask sets bit {@code 0}
     * for both "non-match" and "null", so the complement would mark nulls as survivors. SQL
     * says {@code NOT (NULL LIKE p)} is unknown and must not survive the predicate.
     *
     * <p>This method computes the survivor set "non-null AND no-match" directly:
     * {@code mask = LIKE(col, p)} (bit {@code 1} on match, bit {@code 0} on null/no-match);
     * then for every row that is null, set the bit (turning the mask into "match OR null");
     * then negate. The result has bit {@code 1} only for rows that are non-null and don't
     * match — TVL-correct.
     *
     * <p>Returns {@code null} when {@link #evaluateWildcardLike} returns {@code null}
     * (foreign block type, or the pattern failed to determinize — an all-null batch is not such a
     * case; see that method's note on {@code ConstantNullBlock}). The caller propagates that
     * up; {@link #evaluateFilter} treats it as "all rows survive" — the same conservative
     * sentinel used everywhere in this evaluator. <b>That null-return is only safe when the
     * predicate is RECHECK'd downstream</b>, but the YES path in
     * {@link ParquetFilterPushdownSupport} only fires when the block is a
     * {@link BytesRefBlock}/{@link OrdinalBytesRefBlock} (the Parquet KEYWORD reader's only
     * output) and the pattern is determinizable (KEYWORD inputs guarantee valid UTF-8 and
     * {@link org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern}'s
     * automaton build only throws {@code TooComplexToDeterminize} for pathological patterns
     * far beyond {@code "*google*"}) -- or, for a {@code union_by_name} column some file stores
     * at a non-string type, the planner has kept the conjunct in the {@code FilterExec} as well
     * (see {@link #evaluateWildcardLike}). If a future change broadens the YES-eligible set,
     * this contract must be revisited.
     *
     * <p>Unlike {@link #evaluateNotContains} / {@link #evaluateNotEndsWith}, this method is an
     * instance method because it delegates to {@link #evaluateWildcardLike}, which reads the
     * per-instance automaton/affix cache populated by {@link #automatonFor(WildcardLike)}.
     */
    private WordMask evaluateNotWildcardLike(
        WildcardLike wl,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        return tvlNegate(evaluateWildcardLike(wl, block, rowCount, intermediateMask, dictCache), block, rowCount);
    }

    private static WordMask evaluateNotStartsWith(
        StartsWith sw,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        return tvlNegate(evaluateStartsWith(sw, block, rowCount, intermediateMask, dictCache), block, rowCount);
    }

    private static WordMask evaluateNotContains(
        Contains c,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        return tvlNegate(evaluateContains(c, block, rowCount, intermediateMask, dictCache), block, rowCount);
    }

    private static WordMask evaluateNotEndsWith(
        EndsWith ew,
        Block block,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable Map<Expression, boolean[]> dictCache
    ) {
        return tvlNegate(evaluateEndsWith(ew, block, rowCount, intermediateMask, dictCache), block, rowCount);
    }

    /**
     * Returns a mask with one bit set per non-null position. Used as the {@code matchesAll()}
     * shortcut in {@link #evaluateWildcardLike} — {@code LIKE "*"} accepts every value but, by
     * SQL three-valued-logic semantics, still rejects nulls.
     */
    private static WordMask maskNonNullRows(Block block, int rowCount) {
        WordMask mask = new WordMask();
        maskNonNullRowsInto(block, rowCount, mask);
        return mask;
    }

    /**
     * Returns a mask with bit {@code i} set iff position {@code i} holds exactly one value
     * (i.e. {@code getValueCount(i) == 1}). Null positions (count 0) and multivalue positions
     * (count &gt; 1) are excluded. For flat blocks ({@code mayHaveMultivaluedFields() == false})
     * this is equivalent to {@link #maskNonNullRows} and delegates to it.
     */
    private static WordMask maskSingleValuedRows(Block block, int rowCount) {
        if (block.mayHaveMultivaluedFields() == false) {
            return maskNonNullRows(block, rowCount);
        }
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (block.getValueCount(i) == 1) {
                mask.set(i);
            }
        }
        return mask;
    }

    /**
     * Populates {@code mask} so that bit {@code i} is set iff {@code block.isNull(i)} is
     * false. The caller owns the mask; this method does not allocate. Mirrors
     * {@link #maskNonNullRows} which is the allocating wrapper. Both the {@code IsNotNull}
     * predicate path and the dictionary fast-path {@code ALL} branch share this primitive
     * so the {@code mayHaveNulls() == false} shortcut and the null-scan loop are written
     * exactly once.
     */
    private static void maskNonNullRowsInto(Block block, int rowCount, WordMask mask) {
        if (block.mayHaveNulls() == false) {
            mask.setAll(rowCount);
            return;
        }
        mask.reset(rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (block.isNull(i) == false) {
                mask.set(i);
            }
        }
    }

    /**
     * Returns the compiled form of the given {@link WildcardLike}, building it once on first use
     * and caching it on the per-query {@link #automatonCache}. Returns {@link CompiledWildcard#FAILED}
     * when the pattern cannot be determinized (logged once at debug); the caller treats that as
     * "fall back to FilterExec".
     *
     * <p>Note on byte-vs-character semantics: {@link
     * org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern#createAutomaton}
     * returns a UTF-32 (character-level) automaton on both paths — case-sensitive via
     * {@link org.apache.lucene.search.WildcardQuery#toAutomaton}, case-insensitive via
     * {@link org.apache.lucene.util.automaton.RegExp}. Both therefore need the implicit
     * UTF-32→UTF-8 conversion that the single-argument
     * {@link ByteRunAutomaton#ByteRunAutomaton(Automaton)} constructor performs internally; the
     * {@code (Automaton, true)} two-arg form would skip that conversion and silently produce
     * incorrect matches for any non-ASCII byte. This mirrors
     * {@code StringScriptFieldWildcardQuery} in {@code org.elasticsearch.search.runtime}, which
     * uses the same single-arg constructor for the same reason.
     *
     * <p>{@code matchesAll} is computed against the case-aware automaton — the same one passed to
     * {@link ByteRunAutomaton} — so the {@link #evaluateWildcardLike} fast path stays in sync with
     * {@link WildcardLike#caseInsensitive()}.
     */
    private CompiledWildcard automatonFor(WildcardLike wl) {
        synchronized (automatonCache) {
            CompiledWildcard cached = automatonCache.get(wl);
            if (cached != null) {
                return cached;
            }
            CompiledWildcard compiled;
            try {
                Automaton automaton = wl.pattern().createAutomaton(wl.caseInsensitive());
                // Operations.isTotal returns true iff the automaton accepts every code-point sequence
                // over its alphabet (Unicode 0..0x10FFFF for WildcardPattern's UTF-32 output). After
                // the implicit UTF-32->UTF-8 conversion in the ByteRunAutomaton ctor, "total" carries
                // over to "accepts every valid UTF-8 byte sequence". Our inputs come from KEYWORD
                // columns, which Elasticsearch guarantees to be valid UTF-8, so this is a sound
                // proxy for "this LIKE accepts every non-null row" — the contract of matchesAll.
                // (For invalid UTF-8 — outside the KEYWORD contract — the byte-level automaton would
                // simply reject the malformed prefix, matching the per-row scalar path's behavior.)
                boolean matchesAll = Operations.isTotal(automaton);
                // Affix-contains shape detection is opt-in for case-sensitive patterns. Skip the
                // matchesAll case (already handled by an upstream shortcut) so the shape only
                // exists on the SIMD-eligible path; this keeps the dispatcher contract trivial.
                AffixBytes shape = (wl.caseInsensitive() || matchesAll) ? null : affixBytes(wl.pattern().shape());
                compiled = new CompiledWildcard(new ByteRunAutomaton(automaton), matchesAll, shape);
            } catch (IllegalArgumentException | TooComplexToDeterminizeException e) {
                logger.debug(
                    "Cannot push WildcardLike pattern [{}] to Parquet late materialization, falling back to FilterExec",
                    wl.pattern().pattern(),
                    e
                );
                compiled = CompiledWildcard.FAILED;
            }
            automatonCache.put(wl, compiled);
            return compiled;
        }
    }

    // Package-private hook so tests can directly assert that automaton compilation is memoized
    // across batches (there is no public metric for it). Not part of the production contract.
    int automatonCacheSizeForTesting() {
        synchronized (automatonCache) {
            return automatonCache.size();
        }
    }

    int cidrIntervalCacheSizeForTesting() {
        synchronized (cidrIntervalCache) {
            return cidrIntervalCache.size();
        }
    }

    /**
     * Tests {@code test} once per dictionary entry of an integer predicate block decoded from dictionary pages and sets
     * {@code mask} from each row's id; rows read off PLAIN pages are tested on their value. Returns {@code false},
     * leaving the mask untouched, when the block has no {@link IntegerDictionaryIds} or its dictionary is not worth
     * testing (see {@link IntegerDictionaryIds.ChunkDictionary#matches}). {@code test} must be exactly the caller's
     * per-row predicate. A {@code cheapTest} (a comparison) costs about what an id lookup does, so it only takes the
     * dictionary path when every entry, or none, matches and the rows need not be looked at; it keeps no match table.
     */
    private static boolean evaluateOnDictionary(
        @Nullable Map<Expression, boolean[]> dictCache,
        Expression cacheKey,
        Block block,
        LongPredicate test,
        boolean cheapTest,
        WordMask mask,
        int rowCount
    ) {
        IntegerDictionaryIds ids = dictCache instanceof IntegerDictionaryIds.RowGroupMemo memo ? memo.idsOf(block) : null;
        if (ids == null || (cheapTest && ids.hasPlainRows())) {
            return false;
        }
        IntegerDictionaryIds.Matches matches = ids.dictionary().matches(cacheKey, test, cheapTest, rowCount);
        if (matches == null) {
            return false;
        }
        assert block.getPositionCount() == rowCount && block.mayHaveMultivaluedFields() == false : "flat batch of " + rowCount;
        DictionaryMatchShape shape = ids.hasPlainRows() ? DictionaryMatchShape.MIXED : matches.shape();
        if (shape == DictionaryMatchShape.NONE) {
            return true;
        }
        if (shape == DictionaryMatchShape.ALL) {
            maskNonNullRowsInto(block, rowCount, mask);
            return true;
        }
        if (cheapTest) {
            return false;
        }
        int[] rowIds = ids.ids();
        boolean[] byEntry = matches.byEntry();
        for (int i = 0; i < rowCount; i++) {
            if (block.isNull(i) == false && (rowIds[i] >= 0 ? byEntry[rowIds[i]] : test.test(ids.value(i)))) {
                mask.set(i);
            }
        }
        return true;
    }

    /**
     * Returns {@code true} when evaluating the predicate against dictionary entries is expected
     * to be cheaper than per-row evaluation. For ordinal-encoded blocks, the dictionary path
     * runs the predicate once per unique value and then scatters results via integer lookups —
     * always cheaper than running the predicate per row since dictionary size &lt;= row count.
     * The minimum of 10 positions avoids the boolean[] allocation overhead for tiny blocks.
     */
    private static boolean shouldShortCircuitOnDictionary(OrdinalBytesRefBlock block) {
        return block.getPositionCount() >= 10 && block.getOrdinalsBlock().mayHaveMultivaluedFields() == false;
    }

    /**
     * Evaluates {@code matcher} against every entry of {@code dictionary} and returns a
     * boolean array indexed by ordinal — {@code true} at position {@code k} means the entry
     * at ordinal {@code k} satisfies the predicate. This is the core of the dictionary
     * short-circuit: we run the predicate once per unique entry rather than once per row.
     */
    private static boolean[] matchingDictionaryEntries(BytesRefVector dictionary, Predicate<BytesRef> matcher) {
        int size = dictionary.getPositionCount();
        boolean[] matches = UninitializedArrays.newBooleanArray(size);
        BytesRef scratch = new BytesRef();
        for (int i = 0; i < size; i++) {
            matches[i] = matcher.test(dictionary.getBytesRef(i, scratch));
        }
        return matches;
    }

    /**
     * Returns the dictionary-match bitmap for {@code key}, computing it on first use and
     * reusing the cached array on every subsequent batch within the row group whose lifecycle
     * the caller's map represents. A {@code null} cache falls through to a fresh per-call
     * computation; the cache is null for unit tests and for the multi-stage single-expression
     * path that does not have a row-group lifecycle.
     */
    private static boolean[] memoizedDictionaryMatches(
        @Nullable Map<Expression, boolean[]> cache,
        Expression key,
        BytesRefVector dictionary,
        Predicate<BytesRef> matcher
    ) {
        if (cache == null) {
            return matchingDictionaryEntries(dictionary, matcher);
        }
        boolean[] cached = cache.get(key);
        if (cached != null) {
            return cached;
        }
        boolean[] fresh = matchingDictionaryEntries(dictionary, matcher);
        cache.put(key, fresh);
        return fresh;
    }

    /**
     * Sets bits in {@code mask} for rows whose dictionary ordinal is flagged in
     * {@code dictMatches}, skipping null rows.
     *
     * <p>Before walking the per-row ordinal indirection, this method scans the (typically
     * small) {@code dictMatches} array once to detect two bulk-action shapes that arise
     * routinely on real-world data:
     * <ul>
     *   <li><b>No dictionary entry matches</b> — every non-null row's ordinal points at a
     *       {@code false}, so every row is filtered out. The pre-zeroed mask is already
     *       correct; we return immediately and skip the {@code rowCount} ordinal lookups.
     *       This is the dictionary-level analogue of the empty-mask early exit in
     *       {@link #evaluateFilter}: the outer loop sees the resulting empty mask and
     *       short-circuits the remaining expressions for this batch.</li>
     *   <li><b>Every dictionary entry matches</b> — every non-null row passes. We delegate
     *       to {@link #maskNonNullRows}, which uses {@link WordMask#setAll} when the block
     *       has no nulls and a single-pass null scan otherwise. This is the same primitive
     *       the {@code matchesAll} fast path in {@link #evaluateWildcardLike} already uses,
     *       so this branch unifies the {@code LIKE "*"} shortcut with predicates that
     *       happen to accept every entry in the current row group's dictionary (e.g.
     *       {@code col != ""} on a column whose dictionary holds no empty strings, or
     *       {@code col IN (...)} on a small column whose dictionary is a subset of the set).
     *       The win is concrete: a 10K-entry dictionary is scanned in microseconds, while
     *       an 8K-row ordinal-to-boolean mapping costs tens of microseconds per batch.</li>
     * </ul>
     * Plan-time row-group statistics rule out many of these cases, but not all (e.g. they
     * cannot prove "no empty strings" when {@code numNulls > 0}, and they cannot reason
     * about {@code LIKE} patterns at all). The dictionary-level check closes those gaps
     * without compromising correctness — we are looking at the actual per-row-group
     * dictionary, not at file-level metadata.
     *
     * <p>The ordinals block must be <strong>single-valued per position</strong> (no MV):
     * the assertion below guards this. It may, however, be a non-vector block (i.e.
     * {@link IntBlock#asVector()} returns {@code null}): nullable Parquet columns produce
     * null entries in the ordinals block, and null positions consume no slot in the values
     * array, so {@code getFirstValueIndex(i) != i} for positions after a null. Each
     * position is therefore looked up via {@link IntBlock#getFirstValueIndex} before
     * calling {@link IntBlock#getInt}.
     */
    private static void applyDictionaryMatches(OrdinalBytesRefBlock block, boolean[] dictMatches, WordMask mask, int rowCount) {
        IntBlock ordinals = block.getOrdinalsBlock();
        assert rowCount == block.getPositionCount() : "rowCount " + rowCount + " != block positions " + block.getPositionCount();
        assert ordinals.asVector() != null || ordinals.mayHaveMultivaluedFields() == false
            : "OrdinalBytesRefBlock with multivalued ordinals is not supported by the dictionary short-circuit";
        DictionaryMatchShape shape = classifyDictionaryMatches(dictMatches);
        if (shape == DictionaryMatchShape.NONE) {
            return; // mask is already zero-initialized via reset(rowCount); no row can pass
        }
        if (shape == DictionaryMatchShape.ALL) {
            // Every non-null row's ordinal points at a true entry, so the survivor set
            // collapses to "non-null rows" — the same primitive the LIKE "*" shortcut and
            // IsNotNull already use. Write directly into the caller's mask to avoid the
            // extra WordMask allocation in this hot path.
            maskNonNullRowsInto(block, rowCount, mask);
            return;
        }
        for (int i = 0; i < rowCount; i++) {
            // ordinals.getInt takes a VALUE index, not a position index. When the ordinals
            // block is non-flat (null gaps present), getFirstValueIndex(i) != i.
            if (block.isNull(i) == false && dictMatches[ordinals.getInt(ordinals.getFirstValueIndex(i))]) {
                mask.set(i);
            }
        }
    }

    /**
     * Scans a {@link BytesRefBlock} row-by-row, setting the survivor bit for each
     * single-valued non-null position where {@code matcher} returns {@code true}.
     *
     * <p>Shared by {@link #evaluateLiteralPredicate} and {@link #evaluateWildcardLike} to
     * avoid duplicating the MV-guarded dual-loop pattern.
     */
    private static WordMask applyMatcherToBytesRefBlock(
        BytesRefBlock bb,
        int rowCount,
        @Nullable WordMask intermediateMask,
        Predicate<BytesRef> matcher
    ) {
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        BytesRef scratch = new BytesRef();
        if (bb.mayHaveMultivaluedFields()) {
            for (int i = 0; i < rowCount; i++) {
                if (intermediateMask != null && intermediateMask.get(i) == false) {
                    continue;
                }
                if (bb.getValueCount(i) == 1) {
                    BytesRef val = bb.getBytesRef(bb.getFirstValueIndex(i), scratch);
                    if (matcher.test(val)) {
                        mask.set(i);
                    }
                }
            }
        } else {
            for (int i = 0; i < rowCount; i++) {
                if (intermediateMask != null && intermediateMask.get(i) == false) {
                    continue;
                }
                if (bb.isNull(i) == false) {
                    BytesRef val = bb.getBytesRef(i, scratch);
                    if (matcher.test(val)) {
                        mask.set(i);
                    }
                }
            }
        }
        return mask;
    }

    private static WordMask applyDirectStartsWith(
        DirectBytesRefVector direct,
        int rowCount,
        @Nullable WordMask intermediateMask,
        BytesRef prefix
    ) {
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        byte[] data = direct.rawBytes();
        int[] offsets = direct.rawStartOffsets();
        assert rowCount <= direct.getPositionCount() && direct.getPositionCount() < offsets.length;
        for (int i = 0; i < rowCount; i++) {
            if (intermediateMask != null && intermediateMask.get(i) == false) {
                continue;
            }
            int start = offsets[i];
            if (ByteMatchers.startsWith(data, start, offsets[i + 1] - start, prefix)) {
                mask.set(i);
            }
        }
        return mask;
    }

    private static WordMask applyDirectEndsWith(
        DirectBytesRefVector direct,
        int rowCount,
        @Nullable WordMask intermediateMask,
        BytesRef suffix
    ) {
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        byte[] data = direct.rawBytes();
        int[] offsets = direct.rawStartOffsets();
        assert rowCount <= direct.getPositionCount() && direct.getPositionCount() < offsets.length;
        for (int i = 0; i < rowCount; i++) {
            if (intermediateMask != null && intermediateMask.get(i) == false) {
                continue;
            }
            int start = offsets[i];
            if (ByteMatchers.endsWith(data, start, offsets[i + 1] - start, suffix)) {
                mask.set(i);
            }
        }
        return mask;
    }

    private static WordMask applyDirectContains(
        DirectBytesRefVector direct,
        int rowCount,
        @Nullable WordMask intermediateMask,
        BytesRef literal
    ) {
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        byte[] data = direct.rawBytes();
        int[] offsets = direct.rawStartOffsets();
        assert rowCount <= direct.getPositionCount() && direct.getPositionCount() < offsets.length;
        for (int i = 0; i < rowCount; i++) {
            if (intermediateMask != null && intermediateMask.get(i) == false) {
                continue;
            }
            int start = offsets[i];
            if (ByteMatchers.containsLiteral(data, start, offsets[i + 1] - start, literal)) {
                mask.set(i);
            }
        }
        return mask;
    }

    private static WordMask applyDirectAffixContains(
        DirectBytesRefVector direct,
        int rowCount,
        @Nullable WordMask intermediateMask,
        @Nullable BytesRef prefix,
        @Nullable BytesRef literal,
        @Nullable BytesRef suffix
    ) {
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        byte[] data = direct.rawBytes();
        int[] offsets = direct.rawStartOffsets();
        assert rowCount <= direct.getPositionCount() && direct.getPositionCount() < offsets.length;
        for (int i = 0; i < rowCount; i++) {
            if (intermediateMask != null && intermediateMask.get(i) == false) {
                continue;
            }
            int start = offsets[i];
            if (ByteMatchers.affixContains(data, start, offsets[i + 1] - start, prefix, literal, suffix)) {
                mask.set(i);
            }
        }
        return mask;
    }

    private static WordMask applyDirectAutomaton(
        DirectBytesRefVector direct,
        int rowCount,
        @Nullable WordMask intermediateMask,
        ByteRunAutomaton runner
    ) {
        WordMask mask = new WordMask();
        mask.reset(rowCount);
        byte[] data = direct.rawBytes();
        int[] offsets = direct.rawStartOffsets();
        assert rowCount <= direct.getPositionCount() && direct.getPositionCount() < offsets.length;
        for (int i = 0; i < rowCount; i++) {
            if (intermediateMask != null && intermediateMask.get(i) == false) {
                continue;
            }
            int start = offsets[i];
            if (runner.run(data, start, offsets[i + 1] - start)) {
                mask.set(i);
            }
        }
        return mask;
    }

    /**
     * Classifies a {@code dictMatches} bitmap as {@code NONE} (no entry matches), {@code ALL}
     * (every entry matches), or {@code MIXED}. Empty arrays are treated as {@code NONE} so
     * the caller's "no row can pass" branch fires — there are no ordinals to look up.
     *
     * <p>Single-pass with early exit as soon as both polarities are observed: the worst-case
     * cost is bounded by the dictionary size, but for the {@code MIXED} case we typically
     * exit after a handful of comparisons. Compared to the {@code O(rowCount)} per-row loop
     * the caller would otherwise run, this is a low-cost gate even when it returns
     * {@code MIXED} and the per-row loop still executes.
     */
    enum DictionaryMatchShape {
        NONE,
        ALL,
        MIXED
    }

    static DictionaryMatchShape classifyDictionaryMatches(boolean[] dictMatches) {
        boolean sawTrue = false;
        boolean sawFalse = false;
        for (boolean m : dictMatches) {
            if (m) {
                sawTrue = true;
            } else {
                sawFalse = true;
            }
            if (sawTrue && sawFalse) {
                return DictionaryMatchShape.MIXED;
            }
        }
        if (sawTrue) {
            return DictionaryMatchShape.ALL;
        }
        return DictionaryMatchShape.NONE;
    }
}
