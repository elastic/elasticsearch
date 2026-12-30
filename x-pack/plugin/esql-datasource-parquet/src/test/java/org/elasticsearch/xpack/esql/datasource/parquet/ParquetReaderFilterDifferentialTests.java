/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.internal.hadoop.metadata.IndexReference;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.network.CIDRUtils;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperatorFactory;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.PhysicalNames;
import org.elasticsearch.xpack.esql.datasources.SchemaReconciliation;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.pushdown.PatternPrefixBound;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.ip.CIDRMatch;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvRLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvRegexMatch;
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
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.regex.Pattern;

/**
 * Differential reader-side correctness suite for the Parquet pushdown stack.
 *
 * <p>For every filter and every layout, the suite runs four read paths and asserts they all
 * agree on the set of {@code id} values returned. Each path uses a substantially different
 * code path so disagreements pinpoint the bug class:
 * <ol>
 *   <li><b>production reader</b> (unit under test): our optimized reader with per-conjunct
 *       YES/RECHECK pushdown — the same shape {@code PushFiltersToSource} produces.</li>
 *   <li><b>oracle A — apache-mr</b>: apache-mr's {@link org.apache.parquet.hadoop.ParquetReader}
 *       given the translated {@link org.apache.parquet.filter2.predicate.FilterPredicate},
 *       then post-filtered in pure Java with the original ESQL expression to restore TVL
 *       semantics and to apply conjuncts that did not translate (e.g. {@code WildcardLike}).
 *       This is a true cross-stack check — apache-mr has its own RowGroupFilter,
 *       ColumnIndex evaluator, and page reader.</li>
 *   <li><b>oracle B — pushdown disabled</b>: our reader with no pushed filter at all (no
 *       row-group pruning, no page pruning, no late-mat, no two-phase). Filtering is done
 *       in pure Java on the reader's full output. Isolates bugs introduced by the
 *       optimization shortcuts the production path takes.</li>
 *   <li><b>oracle C — pure Java</b>: evaluate the ESQL expression against the in-memory rows
 *       used to write the parquet file. No parquet involved at all. Catches translation
 *       bugs that both A and B might share.</li>
 * </ol>
 *
 * <h2>Why all three oracles?</h2>
 * Each one catches a different class of bugs that the others would miss:
 * <ul>
 *   <li>The trivially-passes shortcut leak we recently fixed (LIKE pushed as YES alongside a
 *       stats-trivial RECHECK conjunct) is caught by all three — they each apply the LIKE
 *       through a path the production reader bypasses.</li>
 *   <li>A bug in our {@code FilterPredicate} translation (e.g. {@code gt → gte} off-by-one)
 *       is caught by oracle B and oracle C but NOT oracle A — A uses the same translation.</li>
 *   <li>A bug in our pure-Java oracle's understanding of ESQL semantics (e.g. wrong TVL on
 *       Not(Eq)) would silently agree with the production reader; oracle A catches it
 *       because apache-mr is an independent implementation.</li>
 * </ul>
 *
 * <h2>What this suite covers</h2>
 * <ul>
 *   <li>Fixed cases at known fault lines: YES/RECHECK/NO mixes, AND/OR/NOT trees,
 *       stats-trivial conjuncts, all-match and no-match filters, IS NULL / IS NOT NULL,
 *       prefix/suffix/infix LIKE, case-insensitive LIKE.</li>
 *   <li>Randomized expression trees (bounded depth, mixed operators, mixed columns), per
 *       layout.</li>
 *   <li>Multiple Parquet write layouts (single big row group, many small row groups, dict
 *       encoding on/off) so the optimizer's stats/dict/page paths get exercised
 *       differently.</li>
 * </ul>
 *
 * <h2>How to debug a failure</h2>
 * The assertion message names the disagreeing pair (e.g. {@code production-vs-pureJava}),
 * the layout, the filter (in compact form), and a sample of the symmetric difference of
 * row IDs. Reproduce randomized failures with {@code -Dtests.seed=...} as usual.
 */
public class ParquetReaderFilterDifferentialTests extends ESTestCase {

    /**
     * Footer byte cache handed to every adapter this test constructs. In production the owning
     * format reader supplies its instance; a fresh per-test-class cache gives the same sharing
     * within a test and automatic isolation between tests.
     */
    private final FooterByteCache footerByteCache = FooterByteCache.fromSettings(Settings.EMPTY);

    private BlockFactory blockFactory;

    /**
     * Master schema used across all tests. Keep this fixed: the matrix is filter × layout, not
     * filter × layout × schema.
     */
    private static final MessageType SCHEMA = Types.buildMessage()
        .required(PrimitiveType.PrimitiveTypeName.INT64)
        .named("id")
        .required(PrimitiveType.PrimitiveTypeName.INT64)
        .named("status")
        .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
        .named("score")
        .required(PrimitiveType.PrimitiveTypeName.BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("category")
        .required(PrimitiveType.PrimitiveTypeName.BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("url")
        .required(PrimitiveType.PrimitiveTypeName.BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("description")
        .optional(PrimitiveType.PrimitiveTypeName.INT32)
        .named("nullable_flag")
        // opt_label / opt_bool exist to make all-null DECODED BATCHES reachable. Every other
        // string column here is `required`, so no keyword column could ever decode all-null, and
        // nullable_flag is numeric - which is why this suite could not see the eager-literal-cast
        // bug (elastic/elasticsearch#157313) despite being built for that bug's family.
        .optional(PrimitiveType.PrimitiveTypeName.BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("opt_label")
        .optional(PrimitiveType.PrimitiveTypeName.BOOLEAN)
        .named("opt_bool")
        // Numeric twin of opt_label. Without a nullable NUMERIC column whose nulls are batch
        // aligned, random search cannot reach evaluateRange's all-null case at all: ID is
        // required, and the oracle's Range arm is Number-only so it cannot take opt_label.
        .optional(PrimitiveType.PrimitiveTypeName.INT64)
        .named("opt_num")
        // A TIME(MILLIS) column: physically INT32, rendering `date` whose value IS the millisecond of
        // day, so its pushdown relation is the identity on an int bound. No other column here exercises
        // that -- status and opt_num are INT64, and nullable_flag carries no annotation at all. Appended
        // last on purpose: pageRowToMap addresses blocks positionally, so inserting would renumber every
        // column above it.
        .required(PrimitiveType.PrimitiveTypeName.INT32)
        .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
        .named("time_ms")
        .named("differential_test_schema");

    private static final ReferenceAttribute ID = attr("id", DataType.LONG);
    private static final ReferenceAttribute TIME_MS = attr("time_ms", DataType.DATETIME);
    private static final ReferenceAttribute STATUS = attr("status", DataType.LONG);
    private static final ReferenceAttribute SCORE = attr("score", DataType.DOUBLE);
    private static final ReferenceAttribute CATEGORY = attr("category", DataType.KEYWORD);
    private static final ReferenceAttribute URL = attr("url", DataType.KEYWORD);
    private static final ReferenceAttribute DESCRIPTION = attr("description", DataType.KEYWORD);
    private static final ReferenceAttribute NULLABLE_FLAG = attr("nullable_flag", DataType.INTEGER);
    private static final ReferenceAttribute OPT_LABEL = attr("opt_label", DataType.KEYWORD);
    private static final ReferenceAttribute OPT_BOOL = attr("opt_bool", DataType.BOOLEAN);
    private static final ReferenceAttribute OPT_NUM = attr("opt_num", DataType.LONG);

    private static final int ROW_COUNT = 4000;

    private static final String[] CATEGORIES = { "alpha", "beta", "gamma", "delta" };
    private static final String[] URL_HOSTS = { "google.com", "example.org", "elastic.co", "github.com" };
    private static final String[] OPT_LABELS = { "red", "green", "blue" };

    /**
     * Batch size the reader is driven with throughout this suite. Null runs in {@code opt_label} /
     * {@code opt_bool} are aligned to it so that whole decoded batches are null, which is what
     * makes the reader emit a {@code ConstantNullBlock} for the predicate column.
     */
    private static final int READ_BATCH_SIZE = 1024;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    // ---------------------------------------------------------------------------------------
    // Fixed cases — each one targets a known fault line in the pushdown / late-mat stack.
    // Layouts are randomized per fixed case so the matrix is still wide.
    // ---------------------------------------------------------------------------------------

    /**
     * A {@code TIME(MILLIS)} column became a temporal column rather than an opaque number, which is what
     * lets a filter over it push at all. These four run the whole differential stack over it -- our reader
     * with pushdown, apache-mr given the translated predicate, our reader with pushdown disabled, and pure
     * Java -- so the new relation is checked against three independent oracles rather than against the
     * reasoning that produced it. The relation is the identity on an int bound, and the risk it carries is
     * the one no value test can see: an over-narrow bound prunes a row group holding matching rows, and the
     * answer is simply short.
     * <p>
     * Every bound below lies inside the generated range -- {@code time_ms} runs 0 to 3_999_000, one second per
     * row -- because a bound outside it makes all four paths agree on an empty answer, which passes whatever
     * the relation does. That is not hypothetical: these cases were first written with bounds past the end of
     * the generated day and three of them passed vacuously. Shifting the pushed bound by one second now fails
     * {@link #testTimeOfDayEqualsPushesTheIdentityBound},
     * {@link #testTimeOfDayRangePrunesWithoutLosingBoundaryRows} and
     * {@link #testTimeOfDayOneSidedBoundKeepsEverythingAbove}; the value-set and conjunction cases cover other
     * arms and are not expected to.
     */
    public void testTimeOfDayEqualsPushesTheIdentityBound() throws IOException {
        runDifferential(eq(TIME_MS, 2_000_000L, DataType.DATETIME));
    }

    public void testTimeOfDayRangePrunesWithoutLosingBoundaryRows() throws IOException {
        runDifferential(range(TIME_MS, DataType.DATETIME, 1_000_000L, 2_000_000L));
    }

    public void testTimeOfDayOneSidedBoundKeepsEverythingAbove() throws IOException {
        runDifferential(gt(TIME_MS, 3_500_000L, DataType.DATETIME));
    }

    /**
     * The {@code IN} arm drops a literal that does not fit the stored {@code INT32}, which keeps the pushed
     * set an exact subset and so stays safe under {@code NOT}. The third literal is past
     * {@code Integer.MAX_VALUE}, so it is the one that exercises the narrowing; the first two are values the
     * file holds, so the case is not satisfied by everything agreeing on an empty answer.
     */
    public void testTimeOfDayValueSetDropsLiteralsOutsideTheStoredWidth() throws IOException {
        runDifferential(in(TIME_MS, DataType.DATETIME, 0L, 2_000_000L, 3_000_000_000L));
    }

    /**
     * The temporal column beside a non-temporal one: the conjunction has to prune on both without one
     * relation's bound leaking into the other's column.
     */
    public void testTimeOfDayConjoinedWithALongColumn() throws IOException {
        runDifferential(and(gt(TIME_MS, 1_000_000L, DataType.DATETIME), eq(STATUS, 404L, DataType.LONG)));
    }

    public void testSingleEqualsOnLowCardinalityRecheck() throws IOException {
        // status = 200 — RECHECK conjunct; FilterExec re-applies. Stats-aware paths must
        // still produce the right rows whether the row group is fully matching, fully
        // non-matching, or mixed.
        runDifferential(eq(STATUS, 200L, DataType.LONG));
    }

    public void testMvContainsIsEqualsBound() throws IOException {
        // What a DSL `term` on a non-date field becomes. Same stats bound as status = 200.
        runDifferential(mvContains(STATUS, 200L, DataType.LONG));
    }

    public void testMvContainsOnNullableColumn() throws IOException {
        // The null contract, which is where mv_ and its scalar sibling part company: a null column is the empty
        // set, so this is FALSE per row where opt_label = 'red' would be null. The pushed EQ predicate must still
        // not prune a row group the unpushed read would have produced rows from.
        runDifferential(mvContains(OPT_LABEL, "red", DataType.KEYWORD));
    }

    public void testMvIntersectsIsInBound() throws IOException {
        // What a DSL `terms` becomes — one list-valued literal, not a list of literals.
        runDifferential(mvIntersects(CATEGORY, DataType.KEYWORD, "alpha", "gamma"));
    }

    public void testMvInRangeIsRangeBound() throws IOException {
        // What a time range filter becomes, and also what equality on a date field becomes.
        runDifferential(mvInRange(ID, DataType.LONG, 100L, 400L));
    }

    public void testMvInRangeWithExclusiveBoundsPushesInclusiveSuperset() throws IOException {
        // The open interval (100, 400): both boundary values are false. The statistics predicate and the page index
        // take the bound inclusively whatever the options say, while the row mask reads it exactly. The superset at the
        // chunk level must cost pruning, never rows. The mv_in_range analogue of the strict-truth cases below.
        runDifferential(mvInRangeExclusive(ID, DataType.LONG, 100L, 400L));
    }

    public void testNotOverExclusiveMvInRangeKeepsBoundaryRows() throws IOException {
        // Negation inverts which direction is safe. The row arm pushes both bounds inclusive, which is a superset
        // on positive polarity; negated, a superset mask becomes a SUBSET of the true complement, so a row sitting
        // on an excluded bound is dropped in the reader and the retained FilterExec never gets the chance to
        // restore it.
        runDifferential(new Not(Source.EMPTY, mvInRangeExclusive(ID, DataType.LONG, 100L, 400L)));
    }

    public void testNotOverAndContainingExclusiveMvInRangeKeepsBoundaryRows() throws IOException {
        // The De Morgan branch of evaluateNot reaches the same arm.
        runDifferential(new Not(Source.EMPTY, and(mvInRangeExclusive(ID, DataType.LONG, 100L, 400L), eq(STATUS, 200L, DataType.LONG))));
    }

    public void testNotOverOptionlessMvInRangeIsExact() throws IOException {
        // The control that localises the defect: with no options both bounds are inclusive by definition, so the
        // mask is exact rather than a superset and negating it is correct.
        runDifferential(new Not(Source.EMPTY, mvInRange(ID, DataType.LONG, 100L, 400L)));
    }

    public void testMvGreaterPushesInclusiveOverStrictTruth() throws IOException {
        // include_bound defaults to false, so truth is id > 100 while the pushed predicate is id >= 100. The
        // superset prunes one value less than it could; it must never prune one it should not.
        runDifferential(mvGreater(ID, 100L, DataType.LONG));
    }

    public void testMvLessPushesInclusiveOverStrictTruth() throws IOException {
        runDifferential(mvLess(ID, 400L, DataType.LONG));
    }

    public void testMvInRangeAndedWithNonPushableLike() throws IOException {
        // The time-AND-other shape. The LIKE arm does not translate, so the AND silently drops it and the pushed
        // predicate is the range alone — looser, which is safe. The retained filter restores the LIKE.
        runDifferential(and(mvInRange(ID, DataType.LONG, 100L, 400L), like(URL, "*google*")));
    }

    /**
     * A prefix-bearing mv_like / mv_rlike beside the range it implies -- the conjunct pair PushFiltersToSource hands the
     * reader. description is ordered by id within a row group, so the prefix prunes. Row 13 holds the derived upper
     * bound itself ("..._row_13" for the prefix "..._row_12"): the range is pushed inclusive, a superset, and the row
     * must not survive the pattern. The range is only handed to the reader; every path filters with the pattern alone,
     * as FilterExec does, so a range narrower than the pattern shows up as missing rows.
     */
    public void testMvPatternWithImpliedPrefixRangeKeepsEveryMatch() throws IOException {
        String prefix = "padding_" + "p".repeat(50) + "_row_12";
        for (Expression pattern : List.of(
            mvLike(DESCRIPTION, prefix + "*"),
            mvLike(DESCRIPTION, prefix + "*5"),
            mvRLike(DESCRIPTION, prefix + ".*"),
            mvLike(URL, "https://google*")
        )) {
            runDifferential(withImpliedRange(pattern), pattern);
        }
    }

    /**
     * The planner derives the implied range for top-level conjuncts only, so this shape is defensive: should a nested
     * range ever be handed over, under OR it is the AND's translatable arm, and the OR of supersets is still a superset.
     */
    public void testMvPatternWithImpliedPrefixRangeUnderOr() throws IOException {
        Expression pattern = mvLike(DESCRIPTION, "padding_" + "p".repeat(50) + "_row_12*");
        Expression other = lt(ID, 10L, DataType.LONG);
        runDifferential(or(withImpliedRange(pattern), other), or(pattern, other));
    }

    /**
     * Defensive, as the planner never derives a range under NOT: should one be handed over, the superset range must
     * build no statistics predicate, as it would become an under-match.
     */
    public void testNotOverMvPatternWithImpliedPrefixRangeKeepsEveryRow() throws IOException {
        Expression pattern = mvLike(DESCRIPTION, "padding_" + "p".repeat(50) + "_row_12*");
        runDifferential(not(withImpliedRange(pattern)), not(pattern));
    }

    public void testNotOverMvContainsDoesNotPush() throws IOException {
        // mv_ is absent from isExactlyTranslatable, so the Not branch builds no FilterPredicate. The conjunct is
        // still pushed as RECHECK and still evaluated by the retained filter — what is absent is the statistics
        // predicate. A superset under negation is an under-match, and a pruned row group has no safety net.
        runDifferential(new Not(Source.EMPTY, mvContains(STATUS, 200L, DataType.LONG)));
    }

    public void testRangeOnSortedColumn() throws IOException {
        // id is monotonic; this exercises ColumnIndex page pruning and stats-based row-group
        // pruning end to end.
        runDifferential(and(gte(ID, 100L, DataType.LONG), lt(ID, 400L, DataType.LONG)));
    }

    public void testStartsWithKeyword() throws IOException {
        // StartsWith pushes as YES + translates to a prefix-range FilterPredicate.
        // The reader must produce identical rows whether the row group is fully matched
        // (all URLs share the prefix) or partially.
        runDifferential(startsWith(URL, "https://google"));
    }

    public void testWildcardLikeAlonePushedAsYes() throws IOException {
        // Bare LIKE pushes as YES; FilterExec is dropped. Late-mat must run and produce
        // exactly the LIKE-matching rows. This is the common single-conjunct shape.
        runDifferential(like(URL, "*google*"));
    }

    public void testLikeAndStatsTrivialEquals() throws IOException {
        // Regression: LIKE (YES) AND status = 200 (RECHECK, stats-trivial because we set
        // status = 200 for every row in our dataset). This was the trivially-passes shortcut
        // bug — the reader would skip late-mat for every row group on the strength of
        // status = 200's stats and silently leak rows that don't match LIKE. The fix relies
        // on TranslatedFilter#allConjunctsExact() to suppress the shortcut here.
        runDifferential(and(like(URL, "*google*"), eq(STATUS, 200L, DataType.LONG)));
    }

    public void testNotLike() throws IOException {
        // Not(LIKE) is YES with a TVL-aware special case in evaluateNotWildcardLike.
        // Verifies that null URLs (none in our base dataset, but the path is still exercised)
        // and non-matching URLs both behave as expected under negation.
        runDifferential(not(like(URL, "*google*")));
    }

    public void testCaseInsensitiveLike() throws IOException {
        runDifferential(likeCaseInsensitive(URL, "*GOOGLE*"));
    }

    public void testIsNullAndIsNotNull() throws IOException {
        // nullable_flag is null for ~30% of rows. Both branches exercise the dedicated
        // IsNull/IsNotNull evaluator paths and the FilterPredicate translation that uses
        // a null-valued comparison.
        runDifferential(isNull(NULLABLE_FLAG));
        runDifferential(isNotNull(NULLABLE_FLAG));
    }

    public void testOrOfHeterogeneousConjuncts() throws IOException {
        // OR(LIKE, status > 400) — OR forces the conservative all-or-nothing translation
        // (both arms must translate or the OR is dropped). Critically, OR is NOT YES-eligible
        // even when both arms are YES, so this lands as RECHECK and FilterExec re-applies.
        runDifferential(or(like(URL, "*example*"), gt(STATUS, 400L, DataType.LONG)));
    }

    public void testNestedAndOrLikeTreeWithMixedPushability() throws IOException {
        // (LIKE AND status = 200) OR (id < 100) — combines a YES/RECHECK conjunction with
        // a separate selective range. OR makes the whole thing RECHECK and keeps it in
        // FilterExec, but the late-mat evaluator must still produce a correct subset to
        // hand to FilterExec.
        Expression filter = or(and(like(URL, "*google*"), eq(STATUS, 200L, DataType.LONG)), lt(ID, 100L, DataType.LONG));
        runDifferential(filter);
    }

    public void testFilterMatchingNoRows() throws IOException {
        // Stats-pruned: id > ROW_COUNT * 2 — every row group's max < threshold, so
        // RowGroupFilter drops all groups. Reader returns zero pages.
        runDifferential(gt(ID, ROW_COUNT * 2L, DataType.LONG));
    }

    public void testFilterMatchingAllRows() throws IOException {
        // Stats-trivial all-pass: id >= 0. Trivially-passes shortcut should fire (all
        // expressions translate, all stats prove it true). Reader returns every row.
        runDifferential(gte(ID, 0L, DataType.LONG));
    }

    public void testNotEqualsOnLowCardinality() throws IOException {
        runDifferential(neq(STATUS, 404L, DataType.LONG));
    }

    public void testRangeOnDouble() throws IOException {
        runDifferential(and(gte(SCORE, 0.25, DataType.DOUBLE), lt(SCORE, 0.75, DataType.DOUBLE)));
    }

    public void testLikeOnHighCardinalityProjectedColumn() throws IOException {
        // url is both predicate (LIKE) and projection target. Late-mat's projection-only
        // optimization doesn't apply here — exercises the "predicate column is also projected"
        // common case.
        runDifferential(like(URL, "*github*"));
    }

    public void testEqualsOnDictionaryEncodedKeyword() throws IOException {
        // category has only 4 distinct values, so the writer dict-encodes it. Equality
        // should land on the dictionary short-circuit path.
        runDifferential(eq(CATEGORY, "alpha", DataType.KEYWORD));
    }

    // ---------------------------------------------------------------------------------------
    // Silent-drop / NOT-translation regression cases.
    //
    // These cases pin down the family of bugs where translateExpression silently drops an
    // untranslatable sub-expression (today: WildcardLike) under a logical connector and the
    // resulting FilterPredicate becomes STRICTER than the true ESQL expression. A stricter
    // pushed predicate is a correctness bug for our reader because we use the predicate for
    // row-group and page (column-index) pruning — pruned rows can't be recovered downstream
    // by FilterExec, so a stricter prune silently loses matching rows.
    //
    // The shapes below were not all reachable from the randomized harness with realistic
    // budgets; surfacing the NOT(AND(LIKE, X)) bug took ~17 default-seed iterations on
    // average (see commit 360b065 / the CI investigation). Pinning each shape as a fixed
    // case makes the regression impossible to miss on a single local test run, complementing
    // the randomized coverage that explores the long tail.
    //
    // DO NOT WEAKEN OR REMOVE these tests. They are the deterministic guard for
    // ParquetPushedExpressions.translateExpression's "exactly translatable" contract —
    // if you change that method (or the isExactlyTranslatable helper, or the canConvert /
    // isFullyEvaluable classifications), these must keep passing. Changes that "simplify"
    // the Not branch by removing the isExactlyTranslatable guard MUST be measured against
    // these tests; a green randomized run is not sufficient evidence of correctness.
    // ---------------------------------------------------------------------------------------

    /**
     * Regression: {@code NOT(AND(LIKE, X))} where {@code LIKE} is YES-eligible but does not
     * translate to a {@link FilterPredicate} and {@code X} does. Without the
     * {@code isExactlyTranslatable} guard in
     * {@link ParquetPushedExpressions#toTranslatedFilter}, the {@code AND} arm silently
     * dropped the LIKE and produced just {@code translate(X)}; the outer {@code NOT} then
     * negated that, yielding a predicate {@code NOT(X)} that is STRICTER than the true
     * {@code NOT(AND(LIKE, X)) = NOT(LIKE) OR NOT(X)} (because the latter accepts every
     * row where LIKE doesn't match, regardless of {@code X}). The reader would then prune
     * row groups whose stats prove {@code X} for every row, even though those groups may
     * contain rows that don't match LIKE — silent under-inclusion.
     *
     * <p>This is the exact production bug fixed in commit {@code 360b065} ("guard Not
     * translation against silent drops"), found by {@link #testRandomizedFilterTrees} on
     * the ~17th default-seed iteration. Pinning it deterministically here means a single
     * local run catches a regression — no need to re-roll seeds.
     */
    public void testNotAndLikeXIsNotStricterThanTruth() throws IOException {
        // X = (id < ROW_COUNT / 2). Combined with our dataset (id is 0..ROW_COUNT-1
        // contiguous), this produces a row-group-stats-trivial conjunct on the SINGLE_BIG_GROUP
        // layout (false for every row in upper half) and a partial-prune conjunct elsewhere —
        // so the bug surfaces across multiple layouts, not just one.
        runDifferential(not(and(like(URL, "*google*"), lt(ID, (long) (ROW_COUNT / 2), DataType.LONG))));
    }

    /**
     * Symmetric to {@link #testNotAndLikeXIsNotStricterThanTruth}: {@code NOT(OR(LIKE, X))}.
     * Under {@code OR}, an arm that fails to translate is dropped entirely (the conservative
     * "all arms or nothing" rule), so {@code OR(LIKE, X)} would translate to just
     * {@code translate(X)}, and the outer {@code NOT} would yield {@code NOT(X)}, again
     * STRICTER than the truth {@code NOT(OR(LIKE, X)) = NOT(LIKE) AND NOT(X)} (which is at
     * least as restrictive as both). The {@code isExactlyTranslatable} guard refuses to
     * push the {@code Not} when its child contains a silent-drop, so this lands as
     * "no FilterPredicate" and pruning relies on other conjuncts only.
     */
    public void testNotOrLikeXIsNotStricterThanTruth() throws IOException {
        runDifferential(not(or(like(URL, "*google*"), lt(ID, (long) (ROW_COUNT / 2), DataType.LONG))));
    }

    /**
     * {@code NOT(NOT(LIKE))} should be equivalent to {@code LIKE}. The inner NOT alone is
     * YES-eligible (special-cased to handle TVL nulls in {@code evaluateNotWildcardLike}),
     * the outer NOT wraps a non-translatable child (the inner NOT itself doesn't translate,
     * since {@code WildcardLike} doesn't translate), so the outer should refuse to push.
     * No silent drop, no stricter predicate.
     */
    public void testNotNotLikeRoundTrip() throws IOException {
        runDifferential(not(not(like(URL, "*google*"))));
    }

    /**
     * Sanity check that {@code isExactlyTranslatable} is not over-conservative:
     * {@code NOT(AND(X, Y))} with both arms translatable should still translate. If this
     * test starts failing, the guard has become too strict — it should only refuse to push
     * when an arm under {@code AND} or {@code OR} is silently dropped, not when every arm
     * translates exactly.
     */
    public void testNotAndTwoTranslatableConjunctsStillPushes() throws IOException {
        runDifferential(not(and(eq(STATUS, 200L, DataType.LONG), lt(ID, 50L, DataType.LONG))));
    }

    /**
     * {@code AND(LIKE, NOT(X))} — LIKE outside the NOT, NOT around an exactly-translatable
     * conjunct. The LIKE pushes as YES (no FilterPredicate, but YES); the {@code NOT(X)}
     * pushes as RECHECK with a real FilterPredicate. The two combine cleanly: no silent
     * drop because each conjunct is handled independently by {@code pushFilters} (the planner
     * splits top-level AND into a list of conjuncts, see
     * {@code ParquetFilterPushdownSupportTests#testWildcardLikeAsSeparateConjunctWithEqualsRecheckedOnly}).
     * Asserts the per-conjunct path doesn't fall into the same silent-drop trap as the
     * AND-wrapped case.
     */
    public void testAndOfLikeAndNotTranslatable() throws IOException {
        runDifferential(and(like(URL, "*google*"), not(eq(STATUS, 404L, DataType.LONG))));
    }

    /**
     * Deeper nesting: {@code NOT(AND(OR(LIKE1, LIKE2), X))} — both arms of the inner OR are
     * silent-drops, so the OR collapses to nothing under translation; the AND then collapses
     * to just {@code X}; the outer NOT becomes {@code NOT(X)}, STRICTER than the truth.
     * The guard must catch this transitively, not just one level deep. Without the guard,
     * this is the same shape of bug as
     * {@link #testNotAndLikeXIsNotStricterThanTruth} but harder to surface randomly because
     * it requires three levels of nesting in the right configuration.
     */
    public void testNotAndOrLikeLikeXTransitiveSilentDrop() throws IOException {
        Expression filter = not(and(or(like(URL, "*google*"), like(URL, "*github*")), lt(ID, (long) (ROW_COUNT / 2), DataType.LONG)));
        runDifferential(filter);
    }

    // ---------------------------------------------------------------------------------------
    // List-column (multivalue) regression —
    // ---------------------------------------------------------------------------------------

    /**
     * Verifies that value predicates over Parquet optional-list columns correctly exclude MV
     * and null positions. The late-mat evaluator used to read by position index (== value index
     * for flat blocks) which produces wrong results for MV blocks produced by list columns.
     *
     * <p>Dataset: 4 rows — row0: v=[1,2]/tags=["Senior Dev"], row1: v=[3]/tags=["Architect","Senior X"],
     * row2: v=null/tags=null, row3: v=[7,5]/tags=["Manager"].
     * Scalar ESQL semantics: MV position → null → predicate false → excluded.
     */
    public void testListColumnPredicates() throws IOException {
        // 3-level optional list schema (standard Parquet LIST encoding)
        MessageType mvSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .repeatedGroup()
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("element")
            .named("list")
            .named("v")
            .optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .repeatedGroup()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("element")
            .named("list")
            .named("tags")
            .named("mv_list_schema");

        byte[] bytes = writeMvParquet(mvSchema);

        ReferenceAttribute v = attr("v", DataType.INTEGER);
        ReferenceAttribute tags = attr("tags", DataType.KEYWORD);

        // v == 3: row1 (single-valued 3); row3 has 7 but is MV → excluded
        assertMvSurvivors(bytes, eq(v, 3, DataType.INTEGER), Set.of(1L));
        // v IN (3, 7): row3 is MV → excluded even though 7 matches
        assertMvSurvivors(bytes, new In(Source.EMPTY, v, List.of(lit(3, DataType.INTEGER), lit(7, DataType.INTEGER))), Set.of(1L));
        // 2 <= v <= 6: only row1 (value 3 in range)
        assertMvSurvivors(
            bytes,
            new Range(Source.EMPTY, v, lit(2, DataType.INTEGER), true, lit(6, DataType.INTEGER), true, ZoneOffset.UTC),
            Set.of(1L)
        );
        // tags LIKE "Sen*": row0 single-value "Senior Dev" matches; row1 is MV → excluded
        assertMvSurvivors(bytes, like(tags, "Sen*"), Set.of(0L));
        // NOT(tags LIKE "Sen*"): row1 MV → excluded by MV semantics in NOT; row3 "Manager" survives
        assertMvSurvivors(bytes, not(like(tags, "Sen*")), Set.of(3L));

        // mv_in_range over the same list column: the row arm must DECLINE, so every row reaches the retained
        // filter, which computes the real any-value answer (rows 0, 1 and 3 each hold a value in [2, 6]).
        // This is what makes block.mayHaveMultivaluedFields() a gate rather than decoration: without it
        // evaluateRange keeps only positions holding exactly one value and this returns row 1 alone, losing
        // rows 0 and 3 inside the reader where nothing downstream can recover them. Contrast the scalar Range
        // over the same bounds above, which legitimately yields row 1 only.
        assertMvSurvivors(
            bytes,
            new MvInRange(Source.EMPTY, v, lit(2, DataType.INTEGER), lit(6, DataType.INTEGER)),
            Set.of(0L, 1L, 2L, 3L)
        );

        // mv_like beside the range it implies, over the list column: rows 0 and 1 each hold a value starting with
        // "Sen", and row 1 is multivalued. The list has no statistics and the row arms decline, so no row is lost
        // inside the reader -- every row reaches the retained filter, which computes the any-value answer.
        assertMvSurvivors(bytes, withImpliedRange(mvLike(tags, "Sen*")), Set.of(0L, 1L, 2L, 3L));
        assertMvSurvivors(bytes, withImpliedRange(mvRLike(tags, "Sen.*")), Set.of(0L, 1L, 2L, 3L));
    }

    /**
     * 2-level {@code repeated} leaves are primitives, so minting a FilterPredicate used to throw
     * parquet-mr's {@code FilterPredicates do not currently support repeated columns} out of
     * RowGroupFilter. Decline at resolveNestedPrimitive; the MV-safe evaluator answers: empty
     * repeated is null, {@code ==} is true only on a single-value cell.
     */
    public void testBareRepeatedPrimitivePredicates() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .repeated(PrimitiveType.PrimitiveTypeName.INT32)
            .named("v")
            .named("bare_repeated_schema");

        byte[] bytes = writeBareRepeatedParquet(schema);
        ReferenceAttribute v = attr("v", DataType.INTEGER);

        // Row 2 is empty repeated (= null). Exactly one IS NULL survivor.
        assertMvSurvivors(bytes, isNull(v), Set.of(2L));
        // v == 4: only the single-value 4 (row 1). MV rows excluded.
        assertMvSurvivors(bytes, eq(v, 4, DataType.INTEGER), Set.of(1L));
    }

    private byte[] writeBareRepeatedParquet(MessageType schema) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            // Row 0: id=0, v=[1,2]
            Group r0 = factory.newGroup();
            r0.add("id", 0L);
            r0.add("v", 1);
            r0.add("v", 2);
            writer.write(r0);

            // Row 1: id=1, v=[4]
            Group r1 = factory.newGroup();
            r1.add("id", 1L);
            r1.add("v", 4);
            writer.write(r1);

            // Row 2: id=2, v=[] (empty = null)
            Group r2 = factory.newGroup();
            r2.add("id", 2L);
            writer.write(r2);

            // Row 3: id=3, v=[7,5]
            Group r3 = factory.newGroup();
            r3.add("id", 3L);
            r3.add("v", 7);
            r3.add("v", 5);
            writer.write(r3);
        }
        return out.toByteArray();
    }

    private byte[] writeMvParquet(MessageType schema) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            // Row 0: id=0, v=[1,2], tags=["Senior Dev"]
            Group r0 = factory.newGroup();
            r0.add("id", 0L);
            Group v0 = r0.addGroup("v");
            v0.addGroup("list").add("element", 1);
            v0.addGroup("list").add("element", 2);
            Group t0 = r0.addGroup("tags");
            t0.addGroup("list").add("element", Binary.fromString("Senior Dev"));
            writer.write(r0);

            // Row 1: id=1, v=[3], tags=["Architect","Senior X"]
            Group r1 = factory.newGroup();
            r1.add("id", 1L);
            r1.addGroup("v").addGroup("list").add("element", 3);
            Group t1 = r1.addGroup("tags");
            t1.addGroup("list").add("element", Binary.fromString("Architect"));
            t1.addGroup("list").add("element", Binary.fromString("Senior X"));
            writer.write(r1);

            // Row 2: id=2, v=null, tags=null (omit both groups)
            Group r2 = factory.newGroup();
            r2.add("id", 2L);
            writer.write(r2);

            // Row 3: id=3, v=[7,5], tags=["Manager"]
            Group r3 = factory.newGroup();
            r3.add("id", 3L);
            Group v3 = r3.addGroup("v");
            v3.addGroup("list").add("element", 7);
            v3.addGroup("list").add("element", 5);
            r3.addGroup("tags").addGroup("list").add("element", Binary.fromString("Manager"));
            writer.write(r3);
        }
        return out.toByteArray();
    }

    private void assertMvSurvivors(byte[] parquetBytes, Expression filter, Set<Long> expected) throws IOException {
        Set<Long> actual = new TreeSet<>();
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(splitTopLevelAnd(filter));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        threadContext.stashContext();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(parquetBytes), FormatReadContext.of(null, READ_BATCH_SIZE))) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    LongBlock idBlock = (LongBlock) page.getBlock(0);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        actual.add(idBlock.getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        } finally {
            List<String> warnings = threadContext.getResponseHeaders()
                .getOrDefault("Warning", List.of())
                .stream()
                .map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false))
                .toList();
            threadContext.stashContext();
            if (warnings.isEmpty() == false) {
                assertEquals(
                    "unexpected warning headers for " + filter,
                    List.of(
                        ParquetPushedExpressions.formatMultiValueWarningHeader(filter.source()),
                        ParquetPushedExpressions.formatMultiValueWarningDetail(filter.source())
                    ),
                    warnings
                );
            }
        }
        assertEquals("filter: " + filter, expected, actual);
    }

    // ---------------------------------------------------------------------------------------
    // Randomized cases — random expression trees per layout.
    // ---------------------------------------------------------------------------------------

    public void testRandomizedFilterTrees() throws IOException {
        Layout layout = randomFrom(Layout.values());
        DatasetAndBytes dataset = buildDataset(layout);
        // Randomization budget: a moderate number of iterations per layout, kept small so
        // the suite stays under a few seconds. Failures reproduce with -Dtests.seed=... and
        // print the offending expression tree.
        int iterations = scaledRandomIntBetween(15, 30);
        for (int i = 0; i < iterations; i++) {
            Expression filter = randomExpression(2);
            assertOracleAgreement(dataset, filter, layout, "iteration " + i);
        }
    }

    /**
     * Targeted randomized variant: every tree contains at least one {@code WildcardLike}
     * conjunct so the YES + non-translatable code path is exercised every iteration. This
     * is the regression-most-likely shape (the trivially-passes leak we just fixed and
     * any future YES-eligible expressions that don't translate).
     */
    public void testRandomizedFilterTreesWithLikeAlwaysPresent() throws IOException {
        Layout layout = randomFrom(Layout.values());
        DatasetAndBytes dataset = buildDataset(layout);
        int iterations = scaledRandomIntBetween(15, 30);
        for (int i = 0; i < iterations; i++) {
            Expression like = randomLike();
            Expression rest = randomExpression(2);
            // AND-combine so the test exercises mixed YES/RECHECK splits at the per-conjunct
            // level (the actual planner shape).
            Expression filter = and(like, rest);
            assertOracleAgreement(dataset, filter, layout, "iteration " + i);
        }
    }

    /**
     * Differential oracle test for {@code CIDR_MATCH} on string-backed declared {@link DataType#IP}
     * columns across footer-verified {@code DICT}/{@code PLAIN} layouts and {@code STRICT}/{@code PERMISSIVE}
     * error policies. Reuses PR1's {@link #buildDeclaredIpDataset}, {@link #readDeclaredIp}, and
     * {@link #evalIpPureJava}, checking raw reader survivors (including {@code 10.0.0.0/29} boundary
     * rows) without {@code FilterExec} recheck on deterministic exact cases.
     */
    public void testCidrMatchDifferential() throws IOException {
        String[] datasetLabels = { "clean-web-alpha", "clean-api-beta", "web-alpha", "api-beta", "db-gamma", "cache-delta" };
        List<Expression> deterministicFilters = List.of(
            cidrMatch(SRC_IP, "0.0.0.0/0"),
            cidrMatch(SRC_IP, "::/0"),
            cidrMatch(SRC_IP, "10.0.0.0/32"),
            cidrMatch(SRC_IP, "10.0.0.0/29"),
            cidrMatch(SRC_IP, "::1/128"),
            cidrMatch(SRC_IP, "10.0.0.1"),
            new CIDRMatch(Source.EMPTY, SRC_IP, List.of(new Literal(Source.EMPTY, new BytesRef("10.0.0.0/16"), DataType.TEXT))),
            not(cidrMatch(SRC_IP, "::/0")),
            not(cidrMatch(SRC_IP, "10.0.0.0/16", "2001:db8::/32"))
        );

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        for (boolean dictionary : List.of(true, false)) {
            String layoutTag = dictionary ? "DICT_CIDR" : "PLAIN_CIDR";
            for (ErrorPolicy errorPolicy : List.of(ErrorPolicy.STRICT, ErrorPolicy.PERMISSIVE)) {
                IpDataset dataset = buildDeclaredIpDataset(dictionary, errorPolicy == ErrorPolicy.STRICT);
                List<Expression> allFilters = new ArrayList<>(deterministicFilters);
                int randomCases = scaledRandomIntBetween(10, 20);
                for (int iter = 0; iter < randomCases; iter++) {
                    allFilters.add(randomCidrExpression(SRC_IP, IP_LABEL, datasetLabels));
                }

                for (int f = 0; f < allFilters.size(); f++) {
                    Expression filter = allFilters.get(f);
                    assertTrue("CIDR_MATCH filter must push: " + describe(filter), support.pushFilters(List.of(filter)).hasPushedFilter());

                    List<Long> pushedIds = readDeclaredIp(dataset.parquetBytes(), filter, IP_READ_SCHEMA, errorPolicy, true);
                    List<Long> unpushedIds = readDeclaredIp(dataset.parquetBytes(), filter, IP_READ_SCHEMA, errorPolicy, false);
                    List<Long> pureJavaIds = evalIpPureJava(dataset.rows(), filter, false);

                    String caseTag = layoutTag + ",case=" + f;
                    if (f < deterministicFilters.size()) {
                        List<Long> rawSurvivors = readDeclaredIp(dataset.parquetBytes(), filter, IP_READ_SCHEMA, errorPolicy, true, false);
                        checkIp(caseTag, errorPolicy, filter, "cidr-raw-vs-pureJava", rawSurvivors, pureJavaIds);
                    }
                    checkIp(caseTag, errorPolicy, filter, "cidr-unpushed-vs-pureJava", unpushedIds, pureJavaIds);
                    checkIp(caseTag, errorPolicy, filter, "cidr-pushed-vs-pureJava", pushedIds, pureJavaIds);
                    checkIp(caseTag, errorPolicy, filter, "cidr-pushed-vs-unpushed", pushedIds, unpushedIds);
                }
            }
        }
    }

    private Expression randomCidrExpression(ReferenceAttribute ipAttr, ReferenceAttribute labelAttr, String[] labels) {
        Expression leaf = randomCidrLeaf(ipAttr);
        return switch (randomIntBetween(0, 4)) {
            case 0 -> leaf;
            case 1 -> not(leaf);
            case 2 -> and(leaf, eq(labelAttr, randomFrom(labels), DataType.KEYWORD));
            case 3 -> or(
                and(leaf, eq(labelAttr, randomFrom(labels), DataType.KEYWORD)),
                eq(labelAttr, randomFrom(labels), DataType.KEYWORD)
            );
            default -> or(
                and(not(leaf), eq(labelAttr, randomFrom(labels), DataType.KEYWORD)),
                eq(labelAttr, randomFrom(labels), DataType.KEYWORD)
            );
        };
    }

    private Expression randomCidrLeaf(ReferenceAttribute ipAttr) {
        int argCount = randomIntBetween(1, 3);
        List<Expression> args = new ArrayList<>(argCount);
        for (int i = 0; i < argCount; i++) {
            String spec = switch (randomIntBetween(0, 4)) {
                case 0 -> randomIntBetween(0, 255) + "." + randomIntBetween(0, 255) + ".0.0/" + randomIntBetween(0, 32);
                case 1 -> "2001:db8:"
                    + Integer.toHexString(randomIntBetween(0, 3))
                    + "::/"
                    + randomFrom(new Integer[] { 0, 32, 48, 64, 96, 128 });
                case 2 -> "::/" + (randomBoolean() ? 0 : 128);
                case 3 -> "10.0." + randomIntBetween(0, 3) + "." + randomIntBetween(0, 10);
                default -> "2001:db8::" + Integer.toHexString(randomIntBetween(1, 10));
            };
            DataType litType = randomBoolean() ? DataType.KEYWORD : DataType.TEXT;
            args.add(new Literal(Source.EMPTY, new BytesRef(spec), litType));
        }
        return new CIDRMatch(Source.EMPTY, ipAttr, args);
    }

    private static Expression cidrMatch(ReferenceAttribute ipAttr, String... specs) {
        List<Expression> args = new ArrayList<>(specs.length);
        for (String spec : specs) {
            args.add(lit(spec, DataType.KEYWORD));
        }
        return new CIDRMatch(Source.EMPTY, ipAttr, args);
    }

    // ---------------------------------------------------------------------------------------
    // Differential harness
    // ---------------------------------------------------------------------------------------

    /**
     * Runs the same filter against every layout and asserts oracle agreement on each. Used by
     * the fixed-case tests so they get coverage across all parquet write configs without
     * having to enumerate them manually.
     */
    private void runDifferential(Expression filter) throws IOException {
        runDifferential(filter, filter);
    }

    /**
     * {@link #runDifferential(Expression)} where the reader is handed {@code pushed} -- {@code filter} plus pruning
     * hints it implies -- while every path filters rows with {@code filter} alone, as the planner keeps only the
     * original in FilterExec. A hint is thus checked rather than trusted: one that prunes a match loses rows.
     */
    private void runDifferential(Expression pushed, Expression filter) throws IOException {
        for (Layout layout : Layout.values()) {
            DatasetAndBytes dataset = buildDataset(layout);
            assertOracleAgreement(dataset, pushed, filter, layout, "fixed case");
        }
    }

    /**
     * Lockstep comparison: the production reader path and three independent oracles must all
     * produce the same set of {@code id} values for {@code filter}. Any pairwise disagreement
     * is reported with which pair disagreed and a sample of the symmetric difference.
     *
     * <p>The four paths are deliberately heterogeneous so each one catches a different family
     * of bugs (see class Javadoc for the per-bug-class table):
     * <ul>
     *   <li><b>production</b>: our optimized reader with per-conjunct YES/RECHECK pushdown
     *       (the unit under test).</li>
     *   <li><b>oracleA_apacheMr</b>: apache-mr's {@link ParquetReader} given the translated
     *       {@link FilterPredicate}, then post-filtered in Java with the original ESQL
     *       expression. The post-filter restores ESQL TVL semantics that diverge from
     *       parquet-mr's (e.g. {@code NOT(eq(col, k))} returns nulls in parquet-mr but drops
     *       them in ESQL) and applies any conjuncts that did not translate (e.g. {@link
     *       WildcardLike}). This is a true cross-stack check.</li>
     *   <li><b>oracleB_pushdownDisabled</b>: our reader with no pushed filter at all (no
     *       row-group pruning, no page pruning, no late-mat, no two-phase). All filtering is
     *       done in Java on the reader's full output. This isolates "does pushdown break
     *       anything that the unoptimized path gets right".</li>
     *   <li><b>oracleC_pureJava</b>: pure-Java evaluation of the ESQL expression against the
     *       in-memory rows that were used to write the parquet file. Doesn't touch parquet
     *       at all. Catches translation bugs that both A and B might share (e.g. if our
     *       FilterPredicate translation is off by one).</li>
     * </ul>
     */
    private void assertOracleAgreement(DatasetAndBytes dataset, Expression filter, Layout layout, String iterationTag) throws IOException {
        assertOracleAgreement(dataset, filter, filter, layout, iterationTag);
    }

    /**
     * {@link #assertOracleAgreement(DatasetAndBytes, Expression, Layout, String)} with {@code pushed} handed only to the
     * readers that prune -- production and apache-mr -- and {@code filter} the one every path evaluates per row.
     */
    private void assertOracleAgreement(DatasetAndBytes dataset, Expression pushed, Expression filter, Layout layout, String iterationTag)
        throws IOException {
        Set<Long> production = productionReaderEvaluate(dataset.parquetBytes, pushed, filter);
        Set<Long> apacheMr = oracleA_apacheMr(dataset.parquetBytes, pushed, filter);
        Set<Long> noPushdown = oracleB_pushdownDisabled(dataset.parquetBytes, filter);
        Set<Long> pureJava = oracleC_pureJava(dataset.rows, filter);

        // Order matters for diagnostics: check oracle-vs-oracle first so a real production
        // bug is reported with the simplest possible "production-vs-pureJava" message instead
        // of a confusing chain of cascading mismatches. If oracles disagree among themselves,
        // that's a separate (and rarer) class of bug — fail loud on that first.
        check(layout, iterationTag, filter, "apacheMr-vs-pureJava", apacheMr, pureJava);
        check(layout, iterationTag, filter, "noPushdown-vs-pureJava", noPushdown, pureJava);
        // Now both oracles A and B agree with C (the canonical ESQL semantics oracle), so any
        // remaining disagreement is squarely a production-reader bug.
        check(layout, iterationTag, filter, "production-vs-pureJava", production, pureJava);
        // Belt-and-braces: production-vs-apacheMr would catch the rare case where pureJava
        // and production happen to share a wrong answer (e.g. a bug in our oracle's
        // understanding of ESQL semantics). After the previous three checks pass, this is
        // mathematically implied — we keep it as a static assertion of the invariant.
        check(layout, iterationTag, filter, "production-vs-apacheMr", production, apacheMr);
    }

    private static void check(
        @Nullable Layout layout,
        String iterationTag,
        Expression filter,
        String pair,
        Collection<Long> a,
        Collection<Long> b
    ) {
        if (a.equals(b)) {
            return;
        }
        List<Long> aOnly = multisetDiff(a, b);
        List<Long> bOnly = multisetDiff(b, a);
        String layoutPart = layout != null ? " on layout=" + layout : "";
        throw new AssertionError(
            String.format(
                Locale.ROOT,
                "Pair disagreement [%s]%s [%s]%n  filter: %s%n  left.size=%d, right.size=%d%n"
                    + "  in left only (sample 20): %s%n  in right only (sample 20): %s",
                pair,
                layoutPart,
                iterationTag,
                describe(filter),
                a.size(),
                b.size(),
                sampled(aOnly, 20),
                sampled(bOnly, 20)
            )
        );
    }

    private static List<Long> multisetDiff(Collection<Long> a, Collection<Long> b) {
        Map<Long, Integer> counts = new HashMap<>();
        for (Long v : b) {
            counts.merge(v, 1, Integer::sum);
        }
        List<Long> diff = new ArrayList<>();
        for (Long v : a) {
            Integer remaining = counts.get(v);
            if (remaining != null && remaining > 0) {
                counts.put(v, remaining - 1);
            } else {
                diff.add(v);
            }
        }
        Collections.sort(diff);
        return diff;
    }

    /**
     * Compact, single-line description of an ESQL expression tree for assertion messages.
     * The default {@code toString()} is multi-line; this one is grep-friendly when scanning
     * test failure output.
     */
    private static String describe(Expression expr) {
        if (expr instanceof And and) return "AND(" + describe(and.left()) + ", " + describe(and.right()) + ")";
        if (expr instanceof Or or) return "OR(" + describe(or.left()) + ", " + describe(or.right()) + ")";
        if (expr instanceof Not not) return "NOT(" + describe(not.field()) + ")";
        if (expr instanceof IsNull isNull) return ((ReferenceAttribute) isNull.field()).name() + " IS NULL";
        if (expr instanceof IsNotNull isNotNull) return ((ReferenceAttribute) isNotNull.field()).name() + " IS NOT NULL";
        if (expr instanceof Range range) {
            ReferenceAttribute attr = (ReferenceAttribute) range.value();
            String name = attr.name();
            String lo = range.includeLower() ? ">=" : ">";
            String hi = range.includeUpper() ? "<=" : "<";
            return name
                + lo
                + literalToString(((Literal) range.lower()).value(), attr.dataType())
                + " AND "
                + name
                + hi
                + literalToString(((Literal) range.upper()).value(), attr.dataType());
        }
        if (expr instanceof In in) {
            ReferenceAttribute attr = (ReferenceAttribute) in.value();
            StringBuilder sb = new StringBuilder(attr.name()).append(" IN (");
            for (int i = 0; i < in.list().size(); i++) {
                if (i > 0) sb.append(", ");
                sb.append(literalToString(((Literal) in.list().get(i)).value(), attr.dataType()));
            }
            return sb.append(")").toString();
        }
        if (expr instanceof Equals e) return describeCmp(e.left(), e.right(), "=");
        if (expr instanceof NotEquals e) return describeCmp(e.left(), e.right(), "!=");
        if (expr instanceof GreaterThan e) return describeCmp(e.left(), e.right(), ">");
        if (expr instanceof GreaterThanOrEqual e) return describeCmp(e.left(), e.right(), ">=");
        if (expr instanceof LessThan e) return describeCmp(e.left(), e.right(), "<");
        if (expr instanceof LessThanOrEqual e) return describeCmp(e.left(), e.right(), "<=");
        if (expr instanceof StartsWith sw) {
            String name = ((ReferenceAttribute) sw.singleValueField()).name();
            return name + " STARTS_WITH '" + ((BytesRef) ((Literal) sw.prefix()).value()).utf8ToString() + "'";
        }
        if (expr instanceof WildcardLike wl) {
            String name = ((ReferenceAttribute) wl.field()).name();
            String op = wl.caseInsensitive() ? " LIKE/i " : " LIKE ";
            return name + op + "'" + wl.pattern().asLuceneWildcard() + "'";
        }
        if (expr instanceof CIDRMatch cm) {
            return "CIDR_MATCH(" + ((ReferenceAttribute) cm.ipField()).name() + ", " + cm.matches() + ")";
        }
        return expr.toString();
    }

    private static String describeCmp(Expression left, Expression right, String op) {
        ReferenceAttribute attr = (ReferenceAttribute) left;
        return attr.name() + op + literalToString(((Literal) right).value(), attr.dataType());
    }

    private static String literalToString(Object v, DataType type) {
        if (v instanceof BytesRef br) {
            if (type == DataType.IP) {
                return EsqlDataTypeConverter.ipToString(br);
            }
            return "'" + br.utf8ToString() + "'";
        }
        return String.valueOf(v);
    }

    private static String sampled(Collection<Long> set, int max) {
        StringBuilder b = new StringBuilder("[");
        int n = 0;
        for (Long v : set) {
            if (n++ > 0) b.append(", ");
            if (n > max) {
                b.append("...");
                break;
            }
            b.append(v);
        }
        return b.append("]").toString();
    }

    /**
     * Oracle C: pure-Java evaluation of an ESQL filter against the in-memory rows. No parquet
     * involved at all. Mirrors the runtime semantics the late-mat evaluator implements
     * (TVL: nulls collapse to "no match" for regular predicates; {@code IS NULL} /
     * {@code IS NOT NULL} are explicit). This is the canonical ESQL semantics oracle.
     */
    private static Set<Long> oracleC_pureJava(List<Map<String, Object>> rows, Expression filter) {
        Set<Long> ids = new TreeSet<>();
        for (Map<String, Object> row : rows) {
            if (Boolean.TRUE.equals(evalNode(filter, row))) {
                ids.add((Long) row.get("id"));
            }
        }
        return ids;
    }

    /**
     * Sentinel placed in row maps for multivalued cells in {@code LIST<string>} / bare
     * {@code repeated BINARY} columns: {@code IS NULL} sees non-null ({@code false}), while scalar
     * comparisons treat it as UNKNOWN ({@code null}) per ES|QL scalar-over-multivalue semantics.
     */
    private static final Object MULTIVALUE_CELL = new Object();

    /**
     * Returns {@code Boolean.TRUE}, {@code Boolean.FALSE}, or {@code null} (UNKNOWN under TVL).
     * The reader's late-mat evaluator collapses {@code null} to "no match" via the per-row
     * mask, but that collapse happens at {@link #oracleC_pureJava} (which only retains rows
     * that evaluated to {@code TRUE}).
     *
     * <p>For {@code DataType.IP} columns, values in {@code row} are stored as 16-byte
     * {@link BytesRef}s (never converted with {@code utf8ToString()}), compared via unsigned
     * {@link BytesRef#compareTo}. The pure-Java IP oracle parses input strings with
     * {@link StringUtils#parseIP}, the same parser used by {@code DeclaredTypeCoercions.castBlock}
     * ({@code DeclaredTypeCoercions.java:692}), so this differential harness catches pushdown,
     * pruning, and coercion-wiring bugs rather than IP parser bugs.
     */
    private static Boolean evalNode(Expression expr, Map<String, Object> row) {
        if (expr instanceof And and) {
            Boolean l = evalNode(and.left(), row);
            Boolean r = evalNode(and.right(), row);
            if (Boolean.FALSE.equals(l) || Boolean.FALSE.equals(r)) return false;
            if (l == null || r == null) return null;
            return true;
        }
        if (expr instanceof Or or) {
            Boolean l = evalNode(or.left(), row);
            Boolean r = evalNode(or.right(), row);
            if (Boolean.TRUE.equals(l) || Boolean.TRUE.equals(r)) return true;
            if (l == null || r == null) return null;
            return false;
        }
        if (expr instanceof Not not) {
            Boolean inner = evalNode(not.field(), row);
            if (inner == null) return null;
            return inner ? Boolean.FALSE : Boolean.TRUE;
        }
        if (expr instanceof IsNull isNull) {
            String name = ((ReferenceAttribute) isNull.field()).name();
            return row.get(name) == null;
        }
        if (expr instanceof IsNotNull isNotNull) {
            String name = ((ReferenceAttribute) isNotNull.field()).name();
            return row.get(name) != null;
        }
        if (expr instanceof Range range) {
            String name = ((ReferenceAttribute) range.value()).name();
            Object v = row.get(name);
            if (v == null || v == MULTIVALUE_CELL) return null;
            Object lowerVal = ((Literal) range.lower()).value();
            Object upperVal = ((Literal) range.upper()).value();
            if (v instanceof BytesRef br && lowerVal instanceof BytesRef lo && upperVal instanceof BytesRef hi) {
                int cmpLo = br.compareTo(lo);
                int cmpHi = br.compareTo(hi);
                boolean lOk = range.includeLower() ? cmpLo >= 0 : cmpLo > 0;
                boolean uOk = range.includeUpper() ? cmpHi <= 0 : cmpHi < 0;
                return lOk && uOk;
            }
            Number lower = (Number) lowerVal;
            Number upper = (Number) upperVal;
            double dv = ((Number) v).doubleValue();
            double dl = lower.doubleValue();
            double du = upper.doubleValue();
            boolean lOk = range.includeLower() ? dv >= dl : dv > dl;
            boolean uOk = range.includeUpper() ? dv <= du : dv < du;
            return lOk && uOk;
        }
        if (expr instanceof In in) {
            String name = ((ReferenceAttribute) in.value()).name();
            Object v = row.get(name);
            if (v == null || v == MULTIVALUE_CELL) return null;
            for (Expression item : in.list()) {
                Object literal = ((Literal) item).value();
                if (v instanceof BytesRef vBr && literal instanceof BytesRef lBr) {
                    if (vBr.equals(lBr)) return true;
                    continue;
                }
                Object comparable = literal instanceof BytesRef br ? br.utf8ToString() : literal;
                if (comparable instanceof Number n && v instanceof Number nv) {
                    if (Double.compare(n.doubleValue(), nv.doubleValue()) == 0) return true;
                } else if (comparable.equals(v)) {
                    return true;
                }
            }
            return false;
        }
        if (expr instanceof Equals e) {
            return cmpEq(row, e.left(), e.right());
        }
        if (expr instanceof NotEquals ne) {
            Boolean eqRes = cmpEq(row, ne.left(), ne.right());
            if (eqRes == null) return null;
            return eqRes ? Boolean.FALSE : Boolean.TRUE;
        }
        if (expr instanceof GreaterThan gt) {
            return cmpOrdered(row, gt.left(), gt.right(), 1, false);
        }
        if (expr instanceof GreaterThanOrEqual gte) {
            return cmpOrdered(row, gte.left(), gte.right(), 1, true);
        }
        if (expr instanceof LessThan lt) {
            return cmpOrdered(row, lt.left(), lt.right(), -1, false);
        }
        if (expr instanceof LessThanOrEqual lte) {
            return cmpOrdered(row, lte.left(), lte.right(), -1, true);
        }
        if (expr instanceof StartsWith sw) {
            String name = ((ReferenceAttribute) sw.singleValueField()).name();
            Object v = row.get(name);
            if (v == null || v == MULTIVALUE_CELL) return null;
            BytesRef prefix = (BytesRef) ((Literal) sw.prefix()).value();
            return ((String) v).startsWith(prefix.utf8ToString());
        }
        if (expr instanceof WildcardLike wl) {
            String name = ((ReferenceAttribute) wl.field()).name();
            Object v = row.get(name);
            if (v == null || v == MULTIVALUE_CELL) return null;
            String regex = wl.pattern().asJavaRegex();
            int flags = wl.caseInsensitive() ? Pattern.CASE_INSENSITIVE : 0;
            return Pattern.compile(regex, flags).matcher((String) v).matches();
        }
        // ---- multivalue comparison functions ----------------------------------------------
        // These are the shapes the out-of-band request filter translates into. Their null contract differs from
        // the scalar siblings and is pinned from MvContains.process, which is annotated
        // @Evaluator(allNullsIsNull = false) and returns false when the superset holds no matching value: a null
        // column is the empty set, so mv_contains(f, v) is FALSE where f == v would be null. Getting this wrong in
        // the oracle would not be caught by the production-vs-oracle comparison, because every path here shares this
        // evaluator — what the comparison does prove is that pushing the predicate never drops a row the unpushed
        // read would have kept.
        if (expr instanceof MvContains mvContains) {
            Boolean equal = cmpEq(row, mvContains.left(), mvContains.right());
            return equal == null ? Boolean.FALSE : equal;
        }
        if (expr instanceof MvIntersects mvIntersects) {
            String name = ((ReferenceAttribute) mvIntersects.left()).name();
            Object v = row.get(name);
            if (v == null) {
                return Boolean.FALSE;
            }
            Object literal = ((Literal) mvIntersects.right()).value();
            List<?> values = literal instanceof List<?> list ? list : List.of(literal);
            for (Object item : values) {
                Object comparable = mvIntersects.left().dataType() == DataType.KEYWORD && item instanceof BytesRef br
                    ? br.utf8ToString()
                    : item;
                if (comparable instanceof Number n && v instanceof Number nv) {
                    if (Double.compare(n.doubleValue(), nv.doubleValue()) == 0) {
                        return Boolean.TRUE;
                    }
                } else if (comparable.equals(v)) {
                    return Boolean.TRUE;
                }
            }
            return Boolean.FALSE;
        }
        if (expr instanceof MvInRange mvInRange) {
            if (row.get(((ReferenceAttribute) mvInRange.field()).name()) == null) {
                return Boolean.FALSE;
            }
            // include_lower / include_upper default to true. The chunk-level bound goes in inclusive whatever they say,
            // so an exclusive option is where the pushed superset is strictly wider than the truth; the row mask is exact.
            Boolean lower = cmpOrdered(row, mvInRange.field(), mvInRange.lower(), 1, boundOption(mvInRange.options(), "include_lower"));
            Boolean upper = cmpOrdered(row, mvInRange.field(), mvInRange.upper(), -1, boundOption(mvInRange.options(), "include_upper"));
            return Boolean.TRUE.equals(lower) && Boolean.TRUE.equals(upper);
        }
        if (expr instanceof MvLike || expr instanceof MvRLike) {
            // Two-valued like the other mv_ forms: a null column has no value to match, so FALSE rather than null.
            MvRegexMatch match = (MvRegexMatch) expr;
            Object v = row.get(((ReferenceAttribute) match.left()).name());
            if (v == null) {
                return Boolean.FALSE;
            }
            String pattern = ((BytesRef) ((Literal) match.right()).value()).utf8ToString();
            // Only plain RLIKE patterns are used here, whose Lucene and Java regex syntaxes coincide.
            String regex = expr instanceof MvLike ? new WildcardPattern(pattern).asJavaRegex() : pattern;
            return Pattern.compile(regex).matcher((String) v).matches();
        }
        if (expr instanceof MvGreater mvGreater) {
            if (row.get(((ReferenceAttribute) mvGreater.field()).name()) == null) {
                return Boolean.FALSE;
            }
            // include_bound defaults to FALSE (MvCompare.includeBound), so the truth is STRICT while the pushed
            // predicate is GTE. That gap is the point: the superset must never lose a row.
            return cmpOrdered(row, mvGreater.field(), mvGreater.bound(), 1, false);
        }
        if (expr instanceof MvLess mvLess) {
            if (row.get(((ReferenceAttribute) mvLess.field()).name()) == null) {
                return Boolean.FALSE;
            }
            return cmpOrdered(row, mvLess.field(), mvLess.bound(), -1, false);
        }
        if (expr instanceof CIDRMatch cm) {
            String name = ((ReferenceAttribute) cm.ipField()).name();
            Object v = row.get(name);
            if (v == null) {
                return null;
            }
            byte[] ipBytes;
            if (v instanceof BytesRef br) {
                ipBytes = Arrays.copyOfRange(br.bytes, br.offset, br.offset + br.length);
            } else {
                BytesRef parsed = StringUtils.parseIP((String) v);
                ipBytes = Arrays.copyOfRange(parsed.bytes, parsed.offset, parsed.offset + parsed.length);
            }
            for (Expression m : cm.matches()) {
                Object litVal = ((Literal) m).value();
                if (litVal == null) {
                    return null;
                }
                String cidr = litVal instanceof BytesRef br ? br.utf8ToString() : String.valueOf(litVal);
                if (CIDRUtils.isInRange(ipBytes, cidr)) {
                    return true;
                }
            }
            return false;
        }
        throw new AssertionError("oracle does not handle expression: " + expr.getClass());
    }

    private static Boolean cmpEq(Map<String, Object> row, Expression leftExpr, Expression rightExpr) {
        String name = ((ReferenceAttribute) leftExpr).name();
        Object v = row.get(name);
        if (v == null || v == MULTIVALUE_CELL) return null;
        Object literal = ((Literal) rightExpr).value();
        if (literal instanceof BytesRef br) {
            if (v instanceof BytesRef vBr) {
                return vBr.equals(br);
            }
            return ((String) v).equals(br.utf8ToString());
        }
        if (literal instanceof Number n && v instanceof Number nv) {
            return Double.compare(n.doubleValue(), nv.doubleValue()) == 0;
        }
        return literal.equals(v);
    }

    private static Boolean cmpOrdered(Map<String, Object> row, Expression leftExpr, Expression rightExpr, int sign, boolean orEqual) {
        String name = ((ReferenceAttribute) leftExpr).name();
        Object v = row.get(name);
        if (v == null || v == MULTIVALUE_CELL) return null;
        Object literal = ((Literal) rightExpr).value();
        int cmp;
        if (literal instanceof BytesRef br && v instanceof BytesRef vBr) {
            cmp = vBr.compareTo(br);
        } else if (literal instanceof BytesRef br && v instanceof String s) {
            cmp = s.compareTo(br.utf8ToString());
        } else if (literal instanceof Number n && v instanceof Number nv) {
            cmp = Double.compare(nv.doubleValue(), n.doubleValue());
        } else {
            throw new AssertionError("unsupported comparison: " + literal.getClass() + " vs " + v.getClass());
        }
        if (cmp == 0) return orEqual;
        return Integer.signum(cmp) == Integer.signum(sign);
    }

    /**
     * Production reader path: optimized reader with a {@link ParquetPushedExpressions}
     * wrapping the filter (mirroring what {@code PushFiltersToSource} builds). The filter is
     * decomposed into top-level AND conjuncts so the per-conjunct YES/RECHECK classification
     * matches the planner's behavior. RECHECK and NO conjuncts are then applied as a pure-Java
     * post-filter on the reader's output, mirroring what {@code FilterExec} does in production.
     *
     * <p>This is the unit under test. Two-step structure mirrors the production planner:
     * <ol>
     *   <li>The reader receives every conjunct via {@code withPushedFilter} and is allowed to
     *       use any of them for stats pruning, page pruning, late-mat compaction, etc.</li>
     *   <li>Any conjunct whose {@link ParquetFilterPushdownSupport#canPush} classification is
     *       {@link FilterPushdownSupport.Pushability#RECHECK} or
     *       {@link FilterPushdownSupport.Pushability#NO} is re-applied in Java — exactly what
     *       {@code FilterExec} would do.</li>
     * </ol>
     *
     * <p>This precisely captures the YES-vs-RECHECK contract: a YES conjunct that the reader
     * silently drops (the trivially-passes leak) has no FilterExec safety net here, so the
     * test catches it. A RECHECK conjunct that the reader over-includes is fine because the
     * post-filter cleans it up — and that mirrors production semantics exactly.
     *
     * <p>The reader is handed the conjuncts of {@code pushedFilter}, the remainder is drawn from those of
     * {@code filter}: a pruning hint the planner adds beside a conjunct is never kept in {@code FilterExec}.
     */
    private Set<Long> productionReaderEvaluate(byte[] parquetBytes, Expression pushedFilter, Expression filter) throws IOException {
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(splitTopLevelAnd(pushedFilter));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);

        // Determine the FilterExec remainder using the same classifier the planner uses.
        ParquetFilterPushdownSupport pushdownSupport = new ParquetFilterPushdownSupport();
        List<Expression> remainder = new ArrayList<>();
        for (Expression conjunct : splitTopLevelAnd(filter)) {
            if (pushdownSupport.canPush(conjunct) != FilterPushdownSupport.Pushability.YES) {
                remainder.add(conjunct);
            }
        }

        Set<Long> readerIds = collectIdsWithRowMaterialization(reader, parquetBytes, remainder);
        return readerIds;
    }

    /**
     * Reads every page from the reader, then for each row applies the {@code remainder}
     * conjuncts (RECHECK/NO) as a pure-Java post-filter. Returns the surviving {@code id}
     * values. Used by the production reader path to mirror what {@code FilterExec} does on
     * top of the reader's output.
     */
    private Set<Long> collectIdsWithRowMaterialization(ParquetFormatReader reader, byte[] parquetBytes, List<Expression> remainder)
        throws IOException {
        return new TreeSet<>(
            collectIds(
                reader,
                parquetBytes,
                FormatReadContext.of(null, READ_BATCH_SIZE),
                remainder,
                ParquetReaderFilterDifferentialTests::pageRowToMap
            )
        );
    }

    private List<Long> collectIds(
        ParquetFormatReader reader,
        byte[] parquetBytes,
        FormatReadContext ctx,
        List<Expression> remainder,
        BiFunction<Page, Integer, Map<String, Object>> rowMapper
    ) throws IOException {
        StorageObject storageObject = inMemoryStorageObject(parquetBytes);
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(storageObject, ctx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        Map<String, Object> row = rowMapper.apply(page, i);
                        boolean keep = true;
                        for (Expression conj : remainder) {
                            if (Boolean.TRUE.equals(evalNode(conj, row)) == false) {
                                keep = false;
                                break;
                            }
                        }
                        if (keep) {
                            ids.add((Long) row.get("id"));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        Collections.sort(ids);
        return ids;
    }

    /**
     * Oracle B: our reader with NO pushdown at all (no {@code withPushedFilter}). The reader
     * returns every row of every page in every row group — no row-group pruning, no
     * ColumnIndex page pruning, no late-mat compaction, no two-phase prefetch — and we apply
     * the filter in pure Java on top. This is a "same parser, different config" oracle: it
     * exercises the read path that does NOT take any of the optimization shortcuts that the
     * production path takes, isolating bugs introduced specifically by those shortcuts (e.g.
     * trivially-passes, RowRanges over-pruning).
     */
    private Set<Long> oracleB_pushdownDisabled(byte[] parquetBytes, Expression filter) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true);
        Set<Long> allRows = collectIdsWithEval(reader, parquetBytes, filter);
        return allRows;
    }

    /**
     * Oracle A: read with apache-mr's {@link ParquetReader} given a <b>conservatively</b>
     * translated {@link FilterPredicate}, then post-filter the original ESQL expression in
     * pure Java on top. apache-mr is a completely independent parquet stack (different
     * RowGroupFilter, different ColumnIndex evaluator, different page reader), so any bug
     * in one of our optimization layers shows up here as a disagreement.
     *
     * <p><b>Why "conservatively translated".</b> Our production
     * {@code ParquetPushedExpressions} silently drops untranslatable
     * sub-expressions inside nested {@code AND}/{@code OR}/{@code NOT}, which can produce a
     * predicate that is <em>stricter</em> than the original ESQL filter (e.g.
     * {@code NOT(AND(LIKE, id<N))} translates to {@code NOT(id<N)} = {@code id>=N}, which
     * drops rows the original would have kept). Apache-mr applies the predicate at the
     * record level via {@code useRecordFilter}, so a stricter predicate <em>silently loses
     * rows</em> that the Java post-filter cannot recover. Production's optimized reader does
     * not exercise the same loss because it uses the FilterPredicate only for stats-based
     * pruning, not for record-level filtering — but apache-mr does, and that mismatch is
     * what made this oracle initially flag false positives on randomized
     * {@code NOT(AND(LIKE, ...))} inputs.
     *
     * <p>To stay correct (an oracle, not a co-bug), we only push the FilterPredicate when
     * the entire ESQL filter consists of top-level {@code AND} conjuncts where every
     * conjunct is a translatable leaf with NO nested {@code NOT}/{@code OR} that could trigger the
     * silent-drop. Anything more complex: skip the FilterPredicate; apache-mr reads every
     * row and the Java post-filter applies the original expression. This costs us the
     * cross-stack check on the apache-mr filter machinery for those cases — acceptable, the
     * point of this oracle is to catch bugs in our reader, not to validate apache-mr.
     *
     * <p>The predicate is translated from {@code pushedFilter}, which may carry pruning hints beside {@code filter};
     * the post-filter applies {@code filter} alone, so a hint that drops a matching record loses it here too.
     */
    private Set<Long> oracleA_apacheMr(byte[] parquetBytes, Expression pushedFilter, Expression filter) throws IOException {
        FilterPredicate filterPredicate = safeTranslateForApacheMr(pushedFilter);
        GroupReaderBuilder builder = new GroupReaderBuilder(
            new ParquetStorageObjectAdapter(inMemoryStorageObject(parquetBytes), footerByteCache, blockFactory.breaker())
        );
        if (filterPredicate != null) {
            builder.withFilter(FilterCompat.get(filterPredicate));
        }
        Set<Long> ids = new TreeSet<>();
        try (ParquetReader<Group> mrReader = builder.build()) {
            Group g;
            while ((g = mrReader.read()) != null) {
                Map<String, Object> row = groupToRow(g);
                if (Boolean.TRUE.equals(evalNode(filter, row))) {
                    ids.add((Long) row.get("id"));
                }
            }
        }
        return ids;
    }

    /**
     * Translate {@code filter} to a Parquet {@link FilterPredicate} only when the result is
     * provably a SUPERSET of the original filter's matching set (i.e. apache-mr can safely
     * pre-filter without losing any row the Java post-filter would have kept). Returns
     * {@code null} otherwise — caller must read every row and rely on the post-filter.
     *
     * <p>Conservative rule: split at top-level {@code AND}, accept only conjuncts that are
     * "leaf-shaped" (no nested {@code NOT}/{@code OR}/{@code AND}, no {@link WildcardLike}).
     * For each accepted conjunct, ask the production translator; if it returns non-null,
     * that conjunct's predicate is a true superset (since it's a leaf with no
     * silent-drop potential). AND the accepted predicates and return.
     */
    private static FilterPredicate safeTranslateForApacheMr(Expression filter) {
        List<Expression> conjuncts = splitTopLevelAnd(filter);
        List<Expression> safe = new ArrayList<>();
        for (Expression c : conjuncts) {
            if (isLeafShaped(c)) {
                safe.add(c);
            }
        }
        if (safe.isEmpty()) {
            return null;
        }
        return new ParquetPushedExpressions(safe).toFilterPredicate(SCHEMA);
    }

    /**
     * A leaf-shaped expression contains no {@code NOT}, {@code OR}, {@code AND}, or
     * {@link WildcardLike} anywhere in the tree. Such expressions translate to a Parquet
     * predicate whose semantics exactly match (or are looser than) the ESQL original — there
     * is no silent-drop branch in {@code translateExpression} that can fire.
     */
    private static boolean isLeafShaped(Expression expr) {
        if (expr instanceof And || expr instanceof Or || expr instanceof Not) {
            return false;
        }
        if (expr instanceof WildcardLike) {
            return false;
        }
        return true;
    }

    /**
     * Tiny {@link ParquetReader.Builder} subclass that wires up a {@link GroupReadSupport}.
     * Uses the {@code (InputFile, ParquetConfiguration)} constructor explicitly so we get a
     * {@link PlainParquetConfiguration} — the Hadoop-based configuration the no-arg path
     * resolves to pulls in {@code com.ctc.wstx.io.InputBootstrapper} (Woodstox), which isn't
     * on the test classpath. Passing a {@code ParquetConfiguration} skips that resolution
     * entirely.
     */
    private static final class GroupReaderBuilder extends ParquetReader.Builder<Group> {
        GroupReaderBuilder(org.apache.parquet.io.InputFile file) {
            super(file, new PlainParquetConfiguration());
        }

        @Override
        protected org.apache.parquet.hadoop.api.ReadSupport<Group> getReadSupport() {
            return new GroupReadSupport();
        }
    }

    /**
     * Reads every row from the reader, applies {@code filter} in pure Java per row, and
     * collects matching {@code id} values. Used by oracle B (pushdown disabled).
     */
    private Set<Long> collectIdsWithEval(ParquetFormatReader reader, byte[] parquetBytes, Expression filter) throws IOException {
        StorageObject storageObject = inMemoryStorageObject(parquetBytes);
        Set<Long> ids = new TreeSet<>();
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(null, READ_BATCH_SIZE))) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    int positions = page.getPositionCount();
                    for (int i = 0; i < positions; i++) {
                        Map<String, Object> row = pageRowToMap(page, i);
                        if (Boolean.TRUE.equals(evalNode(filter, row))) {
                            ids.add((Long) row.get("id"));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    /**
     * Materialize a single row from a {@link Page} as a {@code Map} so the pure-Java
     * evaluator can be reused.
     */
    private static Map<String, Object> pageRowToMap(Page page, int rowIndex) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", ((LongBlock) page.getBlock(0)).getLong(rowIndex));
        row.put("status", ((LongBlock) page.getBlock(1)).getLong(rowIndex));
        row.put("score", ((DoubleBlock) page.getBlock(2)).getDouble(rowIndex));
        row.put("category", ((BytesRefBlock) page.getBlock(3)).getBytesRef(rowIndex, new BytesRef()).utf8ToString());
        row.put("url", ((BytesRefBlock) page.getBlock(4)).getBytesRef(rowIndex, new BytesRef()).utf8ToString());
        row.put("description", ((BytesRefBlock) page.getBlock(5)).getBytesRef(rowIndex, new BytesRef()).utf8ToString());
        Block flagBlock = page.getBlock(6);
        if (flagBlock.isNull(rowIndex)) {
            row.put("nullable_flag", null);
        } else {
            row.put("nullable_flag", ((IntBlock) flagBlock).getInt(rowIndex));
        }
        Block labelBlock = page.getBlock(7);
        if (labelBlock.isNull(rowIndex)) {
            row.put("opt_label", null);
        } else {
            row.put("opt_label", ((BytesRefBlock) labelBlock).getBytesRef(rowIndex, new BytesRef()).utf8ToString());
        }
        Block boolBlock = page.getBlock(8);
        if (boolBlock.isNull(rowIndex)) {
            row.put("opt_bool", null);
        } else {
            row.put("opt_bool", ((BooleanBlock) boolBlock).getBoolean(rowIndex));
        }
        Block numBlock = page.getBlock(9);
        if (numBlock.isNull(rowIndex)) {
            row.put("opt_num", null);
        } else {
            row.put("opt_num", ((LongBlock) numBlock).getLong(rowIndex));
        }
        // A TIME(MILLIS) column renders `date`, so the reader hands back a LongBlock holding the
        // millisecond of day -- the same Long the generator put in the row map.
        row.put("time_ms", ((LongBlock) page.getBlock(10)).getLong(rowIndex));
        return row;
    }

    /**
     * Convert an apache-mr {@link Group} to the same map shape used by the pure-Java
     * evaluator. {@code nullable_flag} is decoded as {@code null} when the group has no
     * value at that field index (i.e. {@code optional} field with no value written).
     */
    private static Map<String, Object> groupToRow(Group g) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", g.getLong("id", 0));
        row.put("status", g.getLong("status", 0));
        row.put("score", g.getDouble("score", 0));
        row.put("category", g.getString("category", 0));
        row.put("url", g.getString("url", 0));
        row.put("description", g.getString("description", 0));
        if (g.getFieldRepetitionCount("nullable_flag") == 0) {
            row.put("nullable_flag", null);
        } else {
            row.put("nullable_flag", g.getInteger("nullable_flag", 0));
        }
        if (g.getFieldRepetitionCount("opt_label") == 0) {
            row.put("opt_label", null);
        } else {
            row.put("opt_label", g.getString("opt_label", 0));
        }
        if (g.getFieldRepetitionCount("opt_bool") == 0) {
            row.put("opt_bool", null);
        } else {
            row.put("opt_bool", g.getBoolean("opt_bool", 0));
        }
        if (g.getFieldRepetitionCount("opt_num") == 0) {
            row.put("opt_num", null);
        } else {
            row.put("opt_num", g.getLong("opt_num", 0));
        }
        // apache-mr hands back the stored INT32; widen it so every oracle's map holds the same type the
        // reader produces for this column.
        row.put("time_ms", (long) g.getInteger("time_ms", 0));
        return row;
    }

    private static List<Expression> splitTopLevelAnd(Expression filter) {
        List<Expression> out = new ArrayList<>();
        splitInto(filter, out);
        return out;
    }

    private static void splitInto(Expression e, List<Expression> out) {
        if (e instanceof And and) {
            splitInto(and.left(), out);
            splitInto(and.right(), out);
        } else {
            out.add(e);
        }
    }

    // ---------------------------------------------------------------------------------------
    // Random expression generation
    // ---------------------------------------------------------------------------------------

    /**
     * Builds a random ESQL filter expression of bounded depth over the test schema. The
     * generated tree exercises the planner's per-conjunct classification because the top
     * level is AND/OR/NOT'd from primitive predicates with various pushability profiles.
     */
    private Expression randomExpression(int depthRemaining) {
        if (depthRemaining <= 0 || randomIntBetween(0, 3) == 0) {
            return randomLeaf();
        }
        int kind = randomIntBetween(0, 4);
        return switch (kind) {
            case 0 -> and(randomExpression(depthRemaining - 1), randomExpression(depthRemaining - 1));
            case 1 -> or(randomExpression(depthRemaining - 1), randomExpression(depthRemaining - 1));
            case 2 -> not(randomExpression(depthRemaining - 1));
            default -> randomLeaf();
        };
    }

    private Expression randomLeaf() {
        int kind = randomIntBetween(0, 15);
        return switch (kind) {
            case 0 -> eq(STATUS, randomLongStatus(), DataType.LONG);
            case 1 -> neq(STATUS, randomLongStatus(), DataType.LONG);
            case 2 -> gt(ID, (long) randomIntBetween(0, ROW_COUNT), DataType.LONG);
            case 3 -> lt(ID, (long) randomIntBetween(0, ROW_COUNT), DataType.LONG);
            case 4 -> like(URL, randomLikePattern());
            case 5 -> startsWith(URL, randomPrefix());
            case 6 -> isNull(NULLABLE_FLAG);
            case 7 -> isNotNull(NULLABLE_FLAG);
            case 8 -> eq(CATEGORY, randomFrom(CATEGORIES), DataType.KEYWORD);
            // Predicates over the OPTIONAL columns. These are the leaves that can land on a batch
            // that decoded entirely null, which is what hands the evaluator a ConstantNullBlock.
            case 9 -> and(
                gte(SCORE, randomDoubleBetween(0.0, 1.0, true), DataType.DOUBLE),
                lt(SCORE, randomDoubleBetween(0.0, 1.0, true) + 1.0, DataType.DOUBLE)
            );
            case 10 -> eq(OPT_LABEL, randomFrom(OPT_LABELS), DataType.KEYWORD);
            case 11 -> neq(OPT_LABEL, randomFrom(OPT_LABELS), DataType.KEYWORD);
            case 12 -> eq(OPT_BOOL, randomBoolean(), DataType.BOOLEAN);
            // IN and Range were absent from this axis entirely, so evaluateIn and evaluateRange
            // were never exercised by random search despite carrying the same hazard shape.
            case 13 -> in(OPT_LABEL, DataType.KEYWORD, randomFrom(OPT_LABELS), randomFrom(OPT_LABELS));
            case 14 -> in(STATUS, DataType.LONG, randomLongStatus(), randomLongStatus());
            case 15 -> range(OPT_NUM, DataType.LONG, (long) randomIntBetween(0, 250), (long) randomIntBetween(250, 500));
            // Fail loudly rather than silently folding an unhandled kind into another leaf:
            // a widened range with a missing case would quietly shrink coverage, which is the
            // absence-shaped failure this suite exists to catch.
            default -> throw new AssertionError("unhandled leaf kind " + kind);
        };
    }

    private Expression randomLike() {
        return randomBoolean() ? like(URL, randomLikePattern()) : likeCaseInsensitive(URL, randomLikePattern().toUpperCase(Locale.ROOT));
    }

    private long randomLongStatus() {
        return (long) randomFrom(new Integer[] { 200, 404, 500 });
    }

    private String randomLikePattern() {
        // Mix prefix-extractable patterns (good for the StartsWith translation), infix (no
        // prefix), suffix, and match-all.
        int k = randomIntBetween(0, 5);
        return switch (k) {
            case 0 -> "https://google*";
            case 1 -> "*google*";
            case 2 -> "*example*";
            case 3 -> "*github.com";
            case 4 -> "https://elastic*";
            default -> "*";
        };
    }

    private String randomPrefix() {
        return randomFrom(new String[] { "https://google", "https://example", "https://elastic", "https://github" });
    }

    // ---------------------------------------------------------------------------------------
    // Expression builders (terse, to keep the test bodies readable)
    // ---------------------------------------------------------------------------------------

    private static ReferenceAttribute attr(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, name, type);
    }

    private static Literal lit(Object value, DataType type) {
        if (type == DataType.KEYWORD && value instanceof String s) {
            return new Literal(Source.EMPTY, new BytesRef(s), type);
        }
        if (type == DataType.IP && value instanceof String s) {
            return new Literal(Source.EMPTY, StringUtils.parseIP(s), type);
        }
        return new Literal(Source.EMPTY, value, type);
    }

    private static Expression mvContains(ReferenceAttribute a, Object v, DataType t) {
        return new MvContains(Source.EMPTY, a, lit(v, t));
    }

    /** {@code mv_intersects} carries ONE list-valued literal, unlike {@code In}. */
    private static Expression mvIntersects(ReferenceAttribute a, DataType t, Object... values) {
        List<Object> raw = new ArrayList<>(values.length);
        for (Object v : values) {
            if (t == DataType.KEYWORD && v instanceof String str) {
                raw.add(new BytesRef(str));
            } else if (t == DataType.IP && v instanceof String str) {
                raw.add(StringUtils.parseIP(str));
            } else {
                raw.add(v);
            }
        }
        return new MvIntersects(Source.EMPTY, a, new Literal(Source.EMPTY, raw, t));
    }

    private static Expression mvInRange(ReferenceAttribute a, DataType t, Object lower, Object upper) {
        return new MvInRange(Source.EMPTY, a, lit(lower, t), lit(upper, t));
    }

    /** {@code mv_in_range} over the open interval {@code (lower, upper)} — both bounds exclusive. */
    private static Expression mvInRangeExclusive(ReferenceAttribute a, DataType t, Object lower, Object upper) {
        Expression options = new MapExpression(
            Source.EMPTY,
            List.of(
                Literal.keyword(Source.EMPTY, "include_lower"),
                new Literal(Source.EMPTY, false, DataType.BOOLEAN),
                Literal.keyword(Source.EMPTY, "include_upper"),
                new Literal(Source.EMPTY, false, DataType.BOOLEAN)
            )
        );
        return new MvInRange(Source.EMPTY, a, lit(lower, t), lit(upper, t), options);
    }

    /** Reads an {@code include_lower} / {@code include_upper} option. Both default to true. */
    private static boolean boundOption(Expression options, String key) {
        if (options instanceof MapExpression map && map.keyFoldedMap().get(key) instanceof Literal literal) {
            return (Boolean) literal.value();
        }
        return true;
    }

    private static Expression mvLike(ReferenceAttribute a, String pattern) {
        return new MvLike(Source.EMPTY, a, lit(pattern, DataType.KEYWORD));
    }

    private static Expression mvRLike(ReferenceAttribute a, String pattern) {
        return new MvRLike(Source.EMPTY, a, lit(pattern, DataType.KEYWORD));
    }

    /** {@code pattern} beside the range it implies, as {@code PushFiltersToSource} hands the pair to the reader. */
    private static Expression withImpliedRange(Expression pattern) {
        MvInRange bound = PatternPrefixBound.of(pattern);
        assertNotNull(pattern + " must imply a range", bound);
        return and(bound, pattern);
    }

    private static Expression mvGreater(ReferenceAttribute a, Object v, DataType t) {
        return new MvGreater(Source.EMPTY, a, lit(v, t));
    }

    private static Expression mvLess(ReferenceAttribute a, Object v, DataType t) {
        return new MvLess(Source.EMPTY, a, lit(v, t));
    }

    private static Expression eq(ReferenceAttribute a, Object v, DataType t) {
        return new Equals(Source.EMPTY, a, lit(v, t), null);
    }

    private static Expression neq(ReferenceAttribute a, Object v, DataType t) {
        return new NotEquals(Source.EMPTY, a, lit(v, t), null);
    }

    private static Expression in(ReferenceAttribute a, DataType t, Object... values) {
        List<Expression> items = new ArrayList<>(values.length);
        for (Object v : values) {
            items.add(lit(v, t));
        }
        return new In(Source.EMPTY, a, items);
    }

    /** Numeric only: the pure-Java oracle's Range arm compares as {@code Number}. */
    private static Expression range(ReferenceAttribute a, DataType t, Object lower, Object upper) {
        return new Range(Source.EMPTY, a, lit(lower, t), true, lit(upper, t), true, ZoneOffset.UTC);
    }

    private static Expression gt(ReferenceAttribute a, Object v, DataType t) {
        return new GreaterThan(Source.EMPTY, a, lit(v, t), null);
    }

    private static Expression gte(ReferenceAttribute a, Object v, DataType t) {
        return new GreaterThanOrEqual(Source.EMPTY, a, lit(v, t), null);
    }

    private static Expression lt(ReferenceAttribute a, Object v, DataType t) {
        return new LessThan(Source.EMPTY, a, lit(v, t), null);
    }

    private static Expression lte(ReferenceAttribute a, Object v, DataType t) {
        return new LessThanOrEqual(Source.EMPTY, a, lit(v, t), null);
    }

    private static Expression and(Expression l, Expression r) {
        return new And(Source.EMPTY, l, r);
    }

    private static Expression or(Expression l, Expression r) {
        return new Or(Source.EMPTY, l, r);
    }

    private static Expression not(Expression e) {
        return new Not(Source.EMPTY, e);
    }

    private static Expression isNull(ReferenceAttribute a) {
        return new IsNull(Source.EMPTY, a);
    }

    private static Expression isNotNull(ReferenceAttribute a) {
        return new IsNotNull(Source.EMPTY, a);
    }

    private static Expression like(ReferenceAttribute a, String pattern) {
        return new WildcardLike(Source.EMPTY, a, new WildcardPattern(pattern));
    }

    private static Expression likeCaseInsensitive(ReferenceAttribute a, String pattern) {
        return new WildcardLike(Source.EMPTY, a, new WildcardPattern(pattern), true);
    }

    private static Expression startsWith(ReferenceAttribute a, String prefix) {
        return new StartsWith(Source.EMPTY, a, lit(prefix, DataType.KEYWORD));
    }

    @SuppressWarnings("unused")
    private static Expression rangeInt(ReferenceAttribute a, long lo, long hi) {
        return new Range(Source.EMPTY, a, lit(lo, DataType.LONG), true, lit(hi, DataType.LONG), false, ZoneOffset.UTC);
    }

    // ---------------------------------------------------------------------------------------
    // Dataset construction
    // ---------------------------------------------------------------------------------------

    /**
     * Parquet write configurations. Each one stresses a different optimization layer:
     * <ul>
     *   <li>{@link #SINGLE_BIG_GROUP}: no row-group pruning, no page pruning — pure late-mat.</li>
     *   <li>{@link #MANY_SMALL_GROUPS}: row-group level pruning matters; page pruning small.</li>
     *   <li>{@link #SMALL_PAGES_DICT}: dictionary encoding + page-level ColumnIndex active.</li>
     *   <li>{@link #SMALL_PAGES_NO_DICT}: same layout but plain encoding to disable dict
     *       short-circuit on the LIKE path.</li>
     * </ul>
     */
    private enum Layout {
        SINGLE_BIG_GROUP(64L * 1024 * 1024, 1024 * 1024, true),
        MANY_SMALL_GROUPS(64 * 1024L, 8 * 1024, true),
        SMALL_PAGES_DICT(1024 * 1024L, 1024, true),
        SMALL_PAGES_NO_DICT(1024 * 1024L, 1024, false);

        final long rowGroupSize;
        final int pageSize;
        final boolean dictionary;

        Layout(long rowGroupSize, int pageSize, boolean dictionary) {
            this.rowGroupSize = rowGroupSize;
            this.pageSize = pageSize;
            this.dictionary = dictionary;
        }
    }

    /**
     * Holds both the in-memory rows (oracle input) and the serialized Parquet bytes
     * (reader input). Built once per layout per test method.
     */
    private record DatasetAndBytes(List<Map<String, Object>> rows, byte[] parquetBytes) {}

    private DatasetAndBytes buildDataset(Layout layout) throws IOException {
        List<Map<String, Object>> rows = new ArrayList<>(ROW_COUNT);
        for (int i = 0; i < ROW_COUNT; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", (long) i);
            // status assignment is contiguous-block: rows 0..(ROW_COUNT/2)-1 are all 200, then
            // alternating 200/404/500 blocks of 50. The first half being uniformly 200 is
            // critical: with small row-group / page layouts, those row groups have stats
            // min=max=200, which makes "status = 200" stats-trivial and fires the
            // trivially-passes shortcut. That is the exact shape that the YES + non-translatable
            // (LIKE) bug exploits — without contiguous uniform blocks here, the differential
            // suite would silently agree with the bug.
            long status;
            if (i < ROW_COUNT / 2) {
                status = 200L;
            } else {
                int block = (i - ROW_COUNT / 2) / 50;
                status = switch (block % 3) {
                    case 0 -> 200L;
                    case 1 -> 404L;
                    default -> 500L;
                };
            }
            row.put("status", status);
            row.put("score", (i % 100) / 100.0);
            row.put("category", CATEGORIES[i % CATEGORIES.length]);
            row.put("url", "https://" + URL_HOSTS[i % URL_HOSTS.length] + "/page?id=" + i);
            row.put("description", "padding_" + ("p".repeat(50)) + "_row_" + i);
            // ~30% nulls in nullable_flag.
            row.put("nullable_flag", (i % 10 < 3) ? null : Integer.valueOf(i % 100));
            // Null in runs ALIGNED to the read batch size, so whole decoded batches are null and
            // the reader hands the pushed-filter evaluator a ConstantNullBlock. Exact under the
            // single-row-group layouts; under MANY_SMALL_GROUPS batches restart per row group, so
            // the runs additionally yield partially-null blocks through the typed BytesRefBlock
            // arm - extra coverage rather than a gap.
            boolean nullBatch = (i / READ_BATCH_SIZE) % 2 == 0;
            row.put("opt_label", nullBatch ? null : OPT_LABELS[i % OPT_LABELS.length]);
            // Coarser runs so the two optional columns do not go null in lockstep.
            boolean nullBoolBatch = (i / (READ_BATCH_SIZE * 2)) % 2 == 0;
            row.put("opt_bool", nullBoolBatch ? null : Boolean.valueOf(i % 2 == 0));
            // Offset from opt_label's phase so the two do not go null together.
            boolean nullNumBatch = ((i / READ_BATCH_SIZE) + 1) % 2 == 0;
            row.put("opt_num", nullNumBatch ? null : Long.valueOf(i % 500));
            // Millisecond of day, one second per row. Held as a Long because that is what the column
            // renders and what the pure-Java oracle must evaluate against; writeParquet narrows it to the
            // INT32 the file stores. Monotonic across the file, so each row group carries a tight min/max
            // and a range bound can actually prune.
            row.put("time_ms", Long.valueOf((i * 1_000L) % 86_400_000L));
            rows.add(row);
        }
        byte[] bytes = writeParquet(rows, layout);
        return new DatasetAndBytes(rows, bytes);
    }

    private static byte[] writeParquet(List<Map<String, Object>> rows, Layout layout) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        OutputFile outputFile = outputFile(out);
        SimpleGroupFactory factory = new SimpleGroupFactory(SCHEMA);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(SCHEMA)
                .withRowGroupSize(layout.rowGroupSize)
                .withPageSize(layout.pageSize)
                .withDictionaryEncoding(layout.dictionary)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (Map<String, Object> row : rows) {
                Group g = factory.newGroup();
                g.add("id", (Long) row.get("id"));
                g.add("status", (Long) row.get("status"));
                g.add("score", (Double) row.get("score"));
                g.add("category", (String) row.get("category"));
                g.add("url", (String) row.get("url"));
                g.add("description", (String) row.get("description"));
                Object flag = row.get("nullable_flag");
                if (flag != null) {
                    g.add("nullable_flag", ((Integer) flag).intValue());
                }
                Object label = row.get("opt_label");
                if (label != null) {
                    g.add("opt_label", (String) label);
                }
                Object optBool = row.get("opt_bool");
                if (optBool != null) {
                    g.add("opt_bool", ((Boolean) optBool).booleanValue());
                }
                Object optNum = row.get("opt_num");
                if (optNum != null) {
                    g.add("opt_num", ((Long) optNum).longValue());
                }
                g.add("time_ms", ((Long) row.get("time_ms")).intValue());
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    // ---------------------------------------------------------------------------------------
    // I/O helpers (storage object + output file). Mirror the helpers in OptimizedFilteredReaderTests
    // but kept self-contained so this test doesn't depend on that class's package-private state.
    // ---------------------------------------------------------------------------------------

    private static StorageObject inMemoryStorageObject(byte[] data) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://differential.parquet");
            }
        };
    }

    private static OutputFile outputFile(ByteArrayOutputStream out) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return positionOutputStream(out);
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return positionOutputStream(out);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }

            @Override
            public String getPath() {
                return "memory://differential.parquet";
            }
        };
    }

    private static PositionOutputStream positionOutputStream(ByteArrayOutputStream out) {
        return new PositionOutputStream() {
            @Override
            public long getPos() {
                return out.size();
            }

            @Override
            public void write(int b) {
                out.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) {
                out.write(b, off, len);
            }
        };
    }

    // ---------------------------------------------------------------------------------------
    // Declared IP guard & differential tests (elastic/esql-planning#2862)
    // ---------------------------------------------------------------------------------------

    private static final ReferenceAttribute SRC_IP = attr("src_ip", DataType.IP);
    private static final ReferenceAttribute IP_LABEL = attr("label", DataType.KEYWORD);
    private static final List<Attribute> IP_READ_SCHEMA = List.of(ID, SRC_IP, IP_LABEL);
    private static final List<Attribute> IP_ONLY_READ_SCHEMA = List.of(ID, SRC_IP);

    private static final ErrorPolicy SKIP_ROW_POLICY = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, Long.MAX_VALUE, 1.0, false);

    private static final MessageType IP_SCHEMA = new MessageType(
        "declared_ip_test_schema",
        Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
        Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip"),
        Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("label")
    );

    private static final List<Expression> IP_FILTERS = List.of(
        eq(SRC_IP, "10.0.0.1", DataType.IP),
        eq(SRC_IP, "2001:db8::1", DataType.IP),
        eq(SRC_IP, "::1", DataType.IP),
        eq(SRC_IP, "::ffff:10.0.0.1", DataType.IP),
        neq(SRC_IP, "10.0.0.1", DataType.IP),
        in(SRC_IP, DataType.IP, "10.0.0.1", "2001:db8::1", "192.168.1.1"),
        not(in(SRC_IP, DataType.IP, "10.0.0.1", "2001:db8::1")),
        lt(SRC_IP, "192.168.1.1", DataType.IP),
        lte(SRC_IP, "192.168.1.1", DataType.IP),
        gt(SRC_IP, "10.0.0.1", DataType.IP),
        gte(SRC_IP, "10.0.0.1", DataType.IP),
        new Range(Source.EMPTY, SRC_IP, lit("10.0.0.1", DataType.IP), true, lit("2001:db8::1", DataType.IP), false, ZoneOffset.UTC),
        isNull(SRC_IP),
        isNotNull(SRC_IP),
        or(eq(SRC_IP, "10.0.0.1", DataType.IP), eq(IP_LABEL, "api-beta", DataType.KEYWORD)),
        not(and(eq(SRC_IP, "10.0.0.1", DataType.IP), like(IP_LABEL, "*web*"))),
        and(eq(SRC_IP, "10.0.0.1", DataType.IP), eq(IP_LABEL, "clean-web-alpha", DataType.KEYWORD))
    );

    private record IpRow(Map<String, Object> rowMap, boolean validIp) {}

    private record IpDataset(List<IpRow> rows, byte[] parquetBytes) {}

    private record PhysicalIpCase(
        String tag,
        MessageType schema,
        int rowCount,
        BiConsumer<Integer, Group> populateRow,
        List<Expression> filters,
        List<Set<Long>> expectedIds
    ) {}

    /**
     * Differential suite for declared {@code ip} filters over UTF-8 string Parquet files across both
     * dictionary-encoded and {@code PLAIN} layouts ({@code >= 3} row groups) and all three
     * {@link ErrorPolicy} modes ({@code STRICT}, {@code PERMISSIVE}, {@code SKIP_ROW}).
     *
     * <p>Runs the full operator table against a clean fixture under {@link ErrorPolicy#STRICT} (both
     * pushed and unpushed must succeed) and against a dirty fixture (canonical IPv4/IPv6,
     * IPv4-mapped IPv6, non-canonical {@code 0:0::1}, uppercase hex {@code 2001:DB8::1},
     * leading-zero {@code 010.0.0.1}, unparseable tokens, and physical {@code null}s) under
     * {@link ErrorPolicy#PERMISSIVE} and {@code SKIP_ROW}. Also pins explicit dirty {@code STRICT}
     * coercion failure vs permitted keyword-pruned success.
     *
     * <p>Compares surviving row {@code id} sets only (never {@code Warning} headers). Under
     * {@link ErrorPolicy.Mode#SKIP_ROW}, filter pushdown is withheld whenever
     * {@link ParquetFormatReader#dropsRowsUnderPushedFilter()} is {@code false} (mirroring
     * {@code PushFiltersToSource}); Parquet answers {@code true}, so the pushed path, which drops
     * failed rows in late materialization, is compared against the unpushed one. Note on oracle aliasing: the pure-Java oracle
     * parses strings with {@link StringUtils#parseIP}, the same parser used by
     * {@code DeclaredTypeCoercions.castBlock} ({@code DeclaredTypeCoercions.java:692}), so this
     * harness catches pushdown, pruning, and coercion-wiring bugs rather than IP parser bugs.
     */
    public void testDeclaredIpFilterShapesDifferential() throws IOException {
        for (boolean dictionary : new boolean[] { true, false }) {
            String layoutTag = dictionary ? "DICT" : "PLAIN";
            IpDataset clean = buildDeclaredIpDataset(dictionary, true);
            for (Expression filter : IP_FILTERS) {
                assertIpOracleAgreement(clean, filter, IP_READ_SCHEMA, ErrorPolicy.STRICT, layoutTag + "_CLEAN");
            }

            IpDataset dirty = buildDeclaredIpDataset(dictionary, false);
            for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, SKIP_ROW_POLICY)) {
                for (Expression filter : IP_FILTERS) {
                    assertIpOracleAgreement(dirty, filter, IP_READ_SCHEMA, policy, layoutTag);
                }
            }

            assertStrictDirtyBehavior(
                dirty,
                eq(SRC_IP, "10.0.0.1", DataType.IP),
                and(eq(SRC_IP, "10.0.0.1", DataType.IP), eq(IP_LABEL, "clean-web-alpha", DataType.KEYWORD)),
                null,
                layoutTag
            );
        }
    }

    /**
     * <b>Guard test</b> for {@code WHERE ip IS NULL} over a declared {@code ip} column with zero
     * physical nulls in Parquet footer statistics.
     *
     * <p>Scenario: a single row group containing {@code "10.0.0.1"} (id=0) and
     * {@code "AWS Internal"} (id=1), with zero physical nulls. Under {@link ErrorPolicy#PERMISSIVE},
     * {@code "AWS Internal"} fails IP coercion at decode time and becomes {@code null}, so
     * {@code WHERE src_ip IS NULL} must return exactly {@code id = 1}. Any {@code IS NULL}
     * pushdown that trusts Parquet footer {@code nullCount == 0} prunes the row group and returns
     * 0 rows.
     */
    public void testDeclaredIpIsNullBlockerGuard() throws IOException {
        MessageType schema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")
        );
        List<String> rawIps = List.of("10.0.0.1", "AWS Internal");
        byte[] parquetBytes = writeIpParquet(schema, rawIps.size(), (i, g) -> g.add("src_ip", rawIps.get(i)));
        IpDataset dataset = buildIpDatasetFromRows(rawIps, null, parquetBytes);

        assertIpOracleAgreement(dataset, isNull(SRC_IP), IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, "IS_NULL_GUARD", Set.of(1L));
    }

    /**
     * <b>Guard test</b> for the physical type matrix of declared {@code ip} columns:
     * raw {@code FIXED_LEN_BYTE_ARRAY(16)}, {@code UUID}, raw {@code FIXED_LEN_BYTE_ARRAY(4)},
     * unannotated {@code BINARY} text, {@code BINARY DECIMAL}, {@code LIST<string>}, and bare
     * {@code repeated BINARY}.
     *
     * <p>Scenario: each physical representation is read with declared {@code DataType.IP} under
     * {@link ErrorPolicy#PERMISSIVE}. Asserts that the pushed path matches the unpushed path and
     * fixed expected ID sets for {@code ==}, {@code IN}, and {@code IS NULL}. An ungated
     * {@code BINARY}/{@code FLBA} predicate pushed for {@code IP} mis-prunes raw binary or text
     * encodings, falsely prunes {@code IS NULL} via {@code nullCount == 0} on {@code UUID}/
     * {@code BINARY DECIMAL}, or throws / drops rows on repeated/list columns.
     */
    public void testDeclaredIpPhysicalTypeMatrixGuard() throws IOException {
        List<Expression> uncoercibleFilters = List.of(
            eq(SRC_IP, "10.0.0.1", DataType.IP),
            in(SRC_IP, DataType.IP, "10.0.0.1", "::1"),
            isNull(SRC_IP)
        );
        List<Set<Long>> uncoercibleExpected = List.of(Set.of(), Set.of(), Set.of(0L, 1L));
        List<Expression> mvFilters = List.of(
            eq(SRC_IP, "10.0.0.1", DataType.IP),
            in(SRC_IP, DataType.IP, "10.0.0.1", "2001:db8::1"),
            isNull(SRC_IP)
        );
        List<Set<Long>> mvExpected = List.of(Set.of(0L), Set.of(0L, 3L), Set.of(2L));

        List<PhysicalIpCase> cases = List.of(
            new PhysicalIpCase(
                "FIXED_LEN_BYTE_ARRAY(16)",
                ipSchema(Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16).named("src_ip")),
                3,
                (i, g) -> {
                    if (i == 0) {
                        g.add("src_ip", Binary.fromConstantByteArray(StringUtils.parseIP("fe80::ff").bytes));
                    } else if (i == 1) {
                        g.add("src_ip", Binary.fromConstantByteArray(StringUtils.parseIP("::ffff:192.168.1.1").bytes));
                    }
                },
                List.of(eq(SRC_IP, "fe80::ff", DataType.IP), in(SRC_IP, DataType.IP, "fe80::ff", "192.168.1.1"), isNull(SRC_IP)),
                List.of(Set.of(0L), Set.of(0L, 1L), Set.of(2L))
            ),
            new PhysicalIpCase(
                "UUID",
                ipSchema(
                    Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                        .length(16)
                        .as(LogicalTypeAnnotation.uuidType())
                        .named("src_ip")
                ),
                3,
                (i, g) -> {
                    if (i == 0) {
                        g.add("src_ip", Binary.fromConstantByteArray(StringUtils.parseIP("fe80::1").bytes));
                    } else if (i == 1) {
                        g.add("src_ip", Binary.fromConstantByteArray(StringUtils.parseIP("::ffff:10.0.0.1").bytes));
                    }
                },
                List.of(eq(SRC_IP, "fe80::1", DataType.IP), in(SRC_IP, DataType.IP, "fe80::1", "10.0.0.1"), isNull(SRC_IP)),
                List.of(Set.of(0L), Set.of(0L, 1L), Set.of(2L))
            ),
            new PhysicalIpCase(
                "FIXED_LEN_BYTE_ARRAY(4)",
                ipSchema(Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(4).named("src_ip")),
                3,
                (i, g) -> {
                    if (i == 0) {
                        g.add("src_ip", Binary.fromConstantByteArray(new byte[] { 10, 0, 0, 1 }));
                    } else if (i == 1) {
                        g.add("src_ip", Binary.fromConstantByteArray(new byte[] { (byte) 192, (byte) 168, 1, 1 }));
                    }
                },
                List.of(eq(SRC_IP, "10.0.0.1", DataType.IP), in(SRC_IP, DataType.IP, "10.0.0.1", "192.168.1.1"), isNull(SRC_IP)),
                List.of(Set.of(0L), Set.of(0L, 1L), Set.of(2L))
            ),
            new PhysicalIpCase(
                "BINARY_UNANNOTATED_TEXT",
                ipSchema(Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).named("src_ip")),
                5,
                (i, g) -> {
                    String[] vals = { "1::1", "2001:0db8:0:0::1", "10.0.0.1", "2001:db8::1", "not-an-ip" };
                    g.add("src_ip", Binary.fromString(vals[i]));
                },
                List.of(eq(SRC_IP, "1::1", DataType.IP), in(SRC_IP, DataType.IP, "10.0.0.1", "2001:db8::1"), isNull(SRC_IP)),
                List.of(Set.of(0L), Set.of(1L, 2L, 3L), Set.of(4L))
            ),
            new PhysicalIpCase(
                "BINARY_DECIMAL",
                ipSchema(
                    Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.decimalType(2, 5)).named("src_ip")
                ),
                2,
                (i, g) -> g.add("src_ip", Binary.fromConstantByteArray(BigInteger.valueOf(1234L + i).toByteArray())),
                uncoercibleFilters,
                uncoercibleExpected
            ),
            new PhysicalIpCase(
                "LIST<string>",
                ipSchema(
                    Types.optionalList()
                        .element(
                            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("element")
                        )
                        .named("src_ip")
                ),
                4,
                (i, g) -> {
                    if (i == 0) {
                        g.addGroup("src_ip").addGroup("list").add("element", Binary.fromString("10.0.0.1"));
                    } else if (i == 1) {
                        Group list = g.addGroup("src_ip");
                        list.addGroup("list").add("element", Binary.fromString("10.0.0.1"));
                        list.addGroup("list").add("element", Binary.fromString("192.168.1.1"));
                    } else if (i == 3) {
                        g.addGroup("src_ip").addGroup("list").add("element", Binary.fromString("2001:db8::1"));
                    }
                },
                mvFilters,
                mvExpected
            ),
            new PhysicalIpCase(
                "repeated_BINARY",
                ipSchema(Types.repeated(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")),
                4,
                (i, g) -> {
                    if (i == 0) {
                        g.add("src_ip", Binary.fromString("10.0.0.1"));
                    } else if (i == 1) {
                        g.add("src_ip", Binary.fromString("10.0.0.1"));
                        g.add("src_ip", Binary.fromString("192.168.1.1"));
                    } else if (i == 3) {
                        g.add("src_ip", Binary.fromString("2001:db8::1"));
                    }
                },
                mvFilters,
                mvExpected
            )
        );

        for (PhysicalIpCase testCase : cases) {
            byte[] parquetBytes = writeIpParquet(testCase.schema(), testCase.rowCount(), testCase.populateRow());
            assertDeclaredIpPushedMatchesUnpushed(
                parquetBytes,
                testCase.tag(),
                ErrorPolicy.PERMISSIVE,
                testCase.filters(),
                testCase.expectedIds()
            );
        }
    }

    /**
     * <b>Guard test</b> for dictionary-encoded PyArrow string IP files with no Parquet
     * {@code ColumnIndex}.
     *
     * <p>Scenario: loads {@code pyarrow_ip_dict.parquet.base64}, verifies from the Parquet footer
     * that every row group's {@code src_ip} chunk has only dictionary-encoded data pages and no
     * {@code ColumnIndex}, then checks alias-only equality ({@code 2001:db8::1 -> "2001:DB8::1"}
     * at id=2, {@code ::1 -> "0:0::1"} at id=7), alias-only {@code IN}, {@code !=}, {@code NOT IN},
     * {@code IS NULL} / {@code IS NOT NULL}, {@code NOT(AND(ip, LIKE))}, and dirty {@code STRICT}
     * failure vs keyword-pruned success. Under {@link ErrorPolicy.Mode#SKIP_ROW}, pushdown is
     * withheld only if {@link ParquetFormatReader#dropsRowsUnderPushedFilter()} is {@code false}
     * (mirroring {@code PushFiltersToSource}); Parquet answers {@code true}.
     *
     * <p>Generated with {@code pyarrow 23.0.0}:
     * <pre>{@code
     * import base64, io, pyarrow as pa, pyarrow.parquet as pq
     * table = pa.table({
     *     "id": pa.array(list(range(12)), type=pa.int64()),
     *     "src_ip": pa.array([
     *         "10.0.0.1", "192.168.1.1", "2001:DB8::1", "::ffff:10.0.0.1", "172.16.0.1", None,
     *         "10.0.0.2", "0:0::1", "10.0.0.2", "::ffff:192.168.1.1", "AWS Internal", None,
     *     ], type=pa.string()),
     *     "label": pa.array(["rg0"] * 6 + ["rg1"] * 6, type=pa.string()),
     * })
     * buf = io.BytesIO()
     * pq.write_table(table, buf, row_group_size=6, use_dictionary=True, compression="NONE")
     * base64.b64encode(buf.getvalue()).decode("ascii")
     * }</pre>
     */
    public void testDeclaredIpPyArrowDictFixtureGuard() throws IOException {
        byte[] parquetBytes;
        try (InputStream in = getDataInputStream("pyarrow_ip_dict.parquet.base64")) {
            parquetBytes = Base64.getDecoder().decode(in.readAllBytes());
        }

        try (
            ParquetFileReader pf = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(inMemoryStorageObject(parquetBytes), footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            List<BlockMetaData> blocks = pf.getFooter().getBlocks();
            assertEquals("Expected 2 row groups in pyarrow fixture", 2, blocks.size());
            for (int i = 0; i < blocks.size(); i++) {
                ColumnChunkMetaData srcIpCol = findColumnChunk(blocks.get(i), "src_ip");
                assertNotNull("Expected src_ip column chunk in row group " + i, srcIpCol);
                assertTrue("Expected dictionary page for src_ip in row group " + i, srcIpCol.hasDictionaryPage());
                assertTrue("Expected dictionary page offset > 0 in row group " + i, srcIpCol.getDictionaryPageOffset() > 0);
                EncodingStats stats = srcIpCol.getEncodingStats();
                assertNotNull("Expected EncodingStats for src_ip in row group " + i, stats);
                assertTrue("Expected dictionary-encoded data pages in row group " + i, stats.hasDictionaryEncodedPages());
                assertFalse("Expected no non-dictionary data pages in row group " + i, stats.hasNonDictionaryEncodedPages());
                assertTrue(
                    "Expected dictionaryFilterReadsDictionary in row group " + i,
                    ParquetFormatReader.dictionaryFilterReadsDictionary(srcIpCol)
                );
                assertNull("Expected no ColumnIndex on pyarrow default fixture in row group " + i, srcIpCol.getColumnIndexReference());
            }
        }

        List<String> ipsWithNulls = Arrays.asList(
            "10.0.0.1",
            "192.168.1.1",
            "2001:DB8::1",
            "::ffff:10.0.0.1",
            "172.16.0.1",
            null,
            "10.0.0.2",
            "0:0::1",
            "10.0.0.2",
            "::ffff:192.168.1.1",
            "AWS Internal",
            null
        );
        List<String> labels = List.of("rg0", "rg0", "rg0", "rg0", "rg0", "rg0", "rg1", "rg1", "rg1", "rg1", "rg1", "rg1");
        IpDataset dataset = buildIpDatasetFromRows(ipsWithNulls, labels, parquetBytes);

        // Alias-only equality & IN have no canonical spelling anywhere in the file.
        List<Expression> filters = List.of(
            eq(SRC_IP, "2001:db8::1", DataType.IP),
            eq(SRC_IP, "::1", DataType.IP),
            in(SRC_IP, DataType.IP, "2001:db8::1", "::1"),
            neq(SRC_IP, "10.0.0.2", DataType.IP),
            not(in(SRC_IP, DataType.IP, "10.0.0.1", "::1")),
            isNull(SRC_IP),
            isNotNull(SRC_IP),
            not(and(eq(SRC_IP, "10.0.0.1", DataType.IP), like(IP_LABEL, "rg0*")))
        );
        List<Set<Long>> expectedAliasIds = List.of(Set.of(2L), Set.of(7L), Set.of(2L, 7L));

        for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, SKIP_ROW_POLICY)) {
            for (int i = 0; i < filters.size(); i++) {
                Set<Long> pinned = i < expectedAliasIds.size()
                    ? expectedAliasIds.get(i)
                    : (policy == ErrorPolicy.PERMISSIVE && filters.get(i) instanceof IsNull ? Set.of(5L, 10L, 11L) : null);
                assertIpOracleAgreement(dataset, filters.get(i), IP_READ_SCHEMA, policy, "PYARROW_DICT", pinned);
            }
        }

        assertStrictDirtyBehavior(
            dataset,
            eq(SRC_IP, "10.0.0.2", DataType.IP),
            and(eq(SRC_IP, "10.0.0.1", DataType.IP), eq(IP_LABEL, "rg0", DataType.KEYWORD)),
            Set.of(0L, 3L),
            "PYARROW_DICT"
        );

        // Verify dictionary pruning actually drops row group 1 on the real PyArrow fixture
        assertIpPruningCounters(parquetBytes, eq(SRC_IP, "2001:db8::1", DataType.IP), List.of(2L), 2L, 1L, 0L);
    }

    private IpDataset buildDeclaredIpDataset(boolean dictionary, boolean cleanOnly) throws IOException {
        String[] cleanIps = {
            "10.0.0.1",
            "192.168.1.1",
            "2001:db8::1",
            "::1",
            "::ffff:10.0.0.1",
            "0:0::1",
            "2001:DB8::1",
            "9.255.255.255",
            "10.0.0.0",
            "10.0.0.7",
            "10.0.0.8",
            "0.0.0.0",
            "255.255.255.255",
            null };
        String[] fullIps = {
            "10.0.0.1",
            "192.168.1.1",
            "2001:db8::1",
            "::1",
            "::ffff:10.0.0.1",
            "0:0::1",
            "2001:DB8::1",
            "9.255.255.255",
            "10.0.0.0",
            "10.0.0.7",
            "10.0.0.8",
            "0.0.0.0",
            "255.255.255.255",
            "010.0.0.1",
            "",
            "AWS Internal",
            "-",
            null };
        String[] labels = { "web-alpha", "api-beta", "db-gamma", "cache-delta" };

        int totalRows = 2400;
        List<String> rawIps = new ArrayList<>(totalRows);
        List<String> rowLabels = new ArrayList<>(totalRows);
        for (int i = 0; i < totalRows; i++) {
            if (cleanOnly) {
                rawIps.add(cleanIps[i % cleanIps.length]);
                rowLabels.add((i % 2 == 0) ? "clean-web-alpha" : "clean-api-beta");
            } else if (i < 400) {
                rawIps.add(cleanIps[i % cleanIps.length]);
                rowLabels.add("clean-web-alpha");
            } else if (i < 1200) {
                rawIps.add(cleanIps[i % cleanIps.length]);
                rowLabels.add("clean-api-beta");
            } else {
                rawIps.add(fullIps[i % fullIps.length]);
                rowLabels.add(labels[i % labels.length]);
            }
        }

        byte[] parquetBytes = writeIpParquet(IP_SCHEMA, dictionary, 8 * 1024L, 1024, totalRows, (i, g) -> {
            if (rawIps.get(i) != null) {
                g.add("src_ip", rawIps.get(i));
            }
            g.add("label", rowLabels.get(i));
        });

        try (
            ParquetFileReader pf = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(inMemoryStorageObject(parquetBytes), footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            List<BlockMetaData> blocks = pf.getFooter().getBlocks();
            assertTrue("Expected >= 3 row groups for dictionary=" + dictionary + ", got " + blocks.size(), blocks.size() >= 3);
            boolean anyDict = false;
            for (BlockMetaData block : blocks) {
                ColumnChunkMetaData col = findColumnChunk(block, "src_ip");
                assertNotNull(col);
                if (col.hasDictionaryPage()) {
                    anyDict = true;
                }
            }
            assertEquals("Dictionary layout expectation mismatch for dictionary=" + dictionary, dictionary, anyDict);
        }

        return buildIpDatasetFromRows(rawIps, rowLabels, parquetBytes);
    }

    private static IpDataset buildIpDatasetFromRows(List<String> rawIps, @Nullable List<String> labels, byte[] parquetBytes) {
        List<IpRow> rows = new ArrayList<>(rawIps.size());
        for (int i = 0; i < rawIps.size(); i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", (long) i);
            String raw = rawIps.get(i);
            boolean validIp = true;
            BytesRef parsed = null;
            if (raw != null) {
                try {
                    parsed = StringUtils.parseIP(raw);
                } catch (IllegalArgumentException e) {
                    validIp = false;
                }
            }
            row.put("src_ip", parsed);
            if (labels != null) {
                row.put("label", labels.get(i));
            }
            rows.add(new IpRow(row, validIp));
        }
        return new IpDataset(rows, parquetBytes);
    }

    private void assertIpOracleAgreement(
        IpDataset dataset,
        Expression filter,
        List<Attribute> readSchema,
        ErrorPolicy policy,
        String layoutTag
    ) throws IOException {
        assertIpOracleAgreement(dataset, filter, readSchema, policy, layoutTag, null);
    }

    private void assertIpOracleAgreement(
        IpDataset dataset,
        Expression filter,
        List<Attribute> readSchema,
        ErrorPolicy policy,
        String layoutTag,
        @Nullable Set<Long> expectedIds
    ) throws IOException {
        List<Long> pushed = readDeclaredIp(dataset.parquetBytes(), filter, readSchema, policy, true);
        List<Long> unpushed = readDeclaredIp(dataset.parquetBytes(), filter, readSchema, policy, false);
        List<Long> pureJava = evalIpPureJava(dataset.rows(), filter, policy.mode() == ErrorPolicy.Mode.SKIP_ROW);

        if (expectedIds != null) {
            List<Long> expected = sortedList(expectedIds);
            checkIp(layoutTag, policy, filter, "unpushed-vs-expected", unpushed, expected);
            checkIp(layoutTag, policy, filter, "pushed-vs-expected", pushed, expected);
        }
        checkIp(layoutTag, policy, filter, "unpushed-vs-pureJava", unpushed, pureJava);
        checkIp(layoutTag, policy, filter, "pushed-vs-unpushed", pushed, unpushed);
        checkIp(layoutTag, policy, filter, "pushed-vs-pureJava", pushed, pureJava);
    }

    private void assertStrictDirtyBehavior(
        IpDataset dirty,
        Expression unprunedFilter,
        Expression prunedFilter,
        @Nullable Set<Long> expectedPrunedIds,
        String layoutTag
    ) throws IOException {
        assertThrowsDeclaredIpCoercionFailure(
            () -> readDeclaredIp(dirty.parquetBytes(), unprunedFilter, IP_READ_SCHEMA, ErrorPolicy.STRICT, false)
        );
        assertThrowsDeclaredIpCoercionFailure(
            () -> readDeclaredIp(dirty.parquetBytes(), unprunedFilter, IP_READ_SCHEMA, ErrorPolicy.STRICT, true)
        );

        assertThrowsDeclaredIpCoercionFailure(
            () -> readDeclaredIp(dirty.parquetBytes(), prunedFilter, IP_READ_SCHEMA, ErrorPolicy.STRICT, false)
        );
        List<Long> prunedPushed = readDeclaredIp(dirty.parquetBytes(), prunedFilter, IP_READ_SCHEMA, ErrorPolicy.STRICT, true);
        List<Long> pureJavaValid = evalIpPureJava(dirty.rows(), prunedFilter, true);
        if (expectedPrunedIds != null) {
            checkIp(
                layoutTag + "_STRICT_PRUNED",
                ErrorPolicy.STRICT,
                prunedFilter,
                "pushed-vs-expected",
                prunedPushed,
                sortedList(expectedPrunedIds)
            );
        }
        checkIp(layoutTag + "_STRICT_PRUNED", ErrorPolicy.STRICT, prunedFilter, "pushed-vs-pureJavaValid", prunedPushed, pureJavaValid);
    }

    private static void assertThrowsDeclaredIpCoercionFailure(ThrowingRunnable action) throws IOException {
        InvalidArgumentException ex = expectThrows(InvalidArgumentException.class, action);
        String msg = ex.getMessage();
        assertTrue(
            "Expected declared IP coercion failure message, got: " + msg,
            msg != null && msg.contains("column [src_ip]: cannot read [") && msg.contains("as [ip]")
        );
    }

    private void assertDeclaredIpPushedMatchesUnpushed(
        byte[] parquetBytes,
        String matrixTag,
        ErrorPolicy policy,
        List<Expression> filters,
        List<Set<Long>> expectedIds
    ) throws IOException {
        assertEquals(filters.size(), expectedIds.size());
        for (int i = 0; i < filters.size(); i++) {
            Expression filter = filters.get(i);
            List<Long> unpushed = readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, policy, false);
            List<Long> pushed = readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, policy, true);
            checkIp(matrixTag, policy, filter, "unpushed-vs-expected", unpushed, sortedList(expectedIds.get(i)));
            checkIp(matrixTag, policy, filter, "pushed-vs-unpushed", pushed, unpushed);
        }
    }

    private static List<Long> evalIpPureJava(List<IpRow> rows, Expression filter, boolean skipInvalidRows) {
        List<Long> ids = new ArrayList<>();
        for (IpRow ipRow : rows) {
            if (skipInvalidRows && ipRow.validIp() == false) {
                continue;
            }
            if (Boolean.TRUE.equals(evalNode(filter, ipRow.rowMap()))) {
                ids.add((Long) ipRow.rowMap().get("id"));
            }
        }
        Collections.sort(ids);
        return ids;
    }

    private static List<Long> sortedList(Set<Long> ids) {
        List<Long> list = new ArrayList<>(ids);
        Collections.sort(list);
        return list;
    }

    private List<Long> readDeclaredIp(
        byte[] parquetBytes,
        Expression filter,
        List<Attribute> readSchema,
        ErrorPolicy policy,
        boolean pushdown
    ) throws IOException {
        return readDeclaredIp(parquetBytes, filter, readSchema, policy, pushdown, true, true);
    }

    private List<Long> readDeclaredIp(
        byte[] parquetBytes,
        Expression filter,
        List<Attribute> readSchema,
        ErrorPolicy policy,
        boolean pushdown,
        boolean applyRemainder
    ) throws IOException {
        return readDeclaredIp(parquetBytes, filter, readSchema, policy, pushdown, applyRemainder, true);
    }

    private List<Long> readDeclaredIp(
        byte[] parquetBytes,
        Expression filter,
        List<Attribute> readSchema,
        ErrorPolicy policy,
        boolean pushdown,
        boolean applyRemainder,
        boolean pruningEnabled
    ) throws IOException {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, pruningEnabled).withDeclaredTypeColumns(
            Set.of("src_ip")
        );
        List<Expression> remainder = splitTopLevelAnd(filter);
        // Mirror PushFiltersToSource.java:296: withhold filter pushdown when the read uses
        // SKIP_ROW on declared columns and the reader does not drop rows under a pushed filter.
        if (pushdown && (reader.dropsRowsUnderPushedFilter() || policy.mode() != ErrorPolicy.Mode.SKIP_ROW)) {
            FilterPushdownSupport.PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(remainder);
            if (result.hasPushedFilter()) {
                reader = reader.withPushedFilter(result.pushedFilter());
            }
            remainder = result.remainder();
        }
        if (applyRemainder == false) {
            remainder = List.of();
        }
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(readSchema))
            .errorPolicy(policy)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .build();
        return collectIds(reader, parquetBytes, ctx, remainder, (page, rowIndex) -> ipPageRowToMap(page, readSchema, rowIndex));
    }

    private static Map<String, Object> ipPageRowToMap(Page page, List<Attribute> readSchema, int rowIndex) {
        Map<String, Object> row = new LinkedHashMap<>();
        BytesRef scratch = new BytesRef();
        for (int colIdx = 0; colIdx < readSchema.size(); colIdx++) {
            Attribute attr = readSchema.get(colIdx);
            Block block = page.getBlock(colIdx);
            if (block.isNull(rowIndex)) {
                row.put(attr.name(), null);
            } else if (attr.dataType() == DataType.LONG) {
                row.put(attr.name(), ((LongBlock) block).getLong(block.getFirstValueIndex(rowIndex)));
            } else if (attr.dataType() == DataType.KEYWORD) {
                row.put(attr.name(), ((BytesRefBlock) block).getBytesRef(block.getFirstValueIndex(rowIndex), scratch).utf8ToString());
            } else if (attr.dataType() == DataType.IP) {
                if (block.getValueCount(rowIndex) > 1) {
                    row.put(attr.name(), MULTIVALUE_CELL);
                } else {
                    BytesRef br = ((BytesRefBlock) block).getBytesRef(block.getFirstValueIndex(rowIndex), scratch);
                    row.put(attr.name(), BytesRef.deepCopyOf(br));
                }
            } else {
                throw new AssertionError("Unsupported attribute type in ipPageRowToMap: " + attr.dataType());
            }
        }
        return row;
    }

    private static void checkIp(
        String layoutTag,
        ErrorPolicy policy,
        Expression filter,
        String pair,
        Collection<Long> a,
        Collection<Long> b
    ) {
        check(null, layoutTag + "/" + policy.modeName(), filter, pair, a, b);
    }

    @Nullable
    private static ColumnChunkMetaData findColumnChunk(BlockMetaData block, String columnName) {
        for (ColumnChunkMetaData col : block.getColumns()) {
            if (col.getPath().toDotString().equals(columnName)) {
                return col;
            }
        }
        return null;
    }

    public void testDeclaredIpMultiGroupDictionaryPruningAcceptance() throws IOException {
        MessageType schema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")
        );
        int rowsPerGroup = 40;
        List<String> rawIps = new ArrayList<>(rowsPerGroup * 3);
        // Group 0: IPv6 values (< 10.0.0.0), includes non-canonical "0:0::1"
        rawIps.add("0:0::1");
        for (int i = 1; i < rowsPerGroup; i++) {
            rawIps.add("0:0::" + Integer.toHexString(2 + (i % 4)));
        }
        // Group 1: 10.0.0.1..10.0.0.5, includes non-canonical "::ffff:10.0.0.1"
        rawIps.add("::ffff:10.0.0.1");
        for (int i = 1; i < rowsPerGroup; i++) {
            rawIps.add("10.0.0." + (2 + (i % 4)));
        }
        // Group 2: 192.168.1.1..192.168.1.4
        for (int i = 0; i < rowsPerGroup; i++) {
            rawIps.add("192.168.1." + (1 + (i % 4)));
        }

        byte[] parquetBytes = writeMultiGroupDictIpParquet(schema, rowsPerGroup, rawIps);

        // Verify 3 dictionary-encoded row groups with 0 nulls
        assertThreeDictRowGroups(parquetBytes);

        // 1. == "::1" (matches non-canonical "0:0::1" in group 0 only)
        assertIpPruningCounters(parquetBytes, eq(SRC_IP, "::1", DataType.IP), List.of(0L), 3L, 1L, 0L);

        // 2. == "10.0.0.1" (matches non-canonical "::ffff:10.0.0.1" in group 1 only)
        assertIpPruningCounters(parquetBytes, eq(SRC_IP, "10.0.0.1", DataType.IP), List.of((long) rowsPerGroup), 3L, 1L, 0L);

        // 3. IN with 500 addresses (matches only group 1)
        Object[] fiveHundredIps = new Object[500];
        fiveHundredIps[0] = "10.0.0.1";
        for (int i = 1; i < 500; i++) {
            fiveHundredIps[i] = "172.16." + (i / 256) + "." + (i % 256);
        }
        assertIpPruningCounters(parquetBytes, in(SRC_IP, DataType.IP, fiveHundredIps), List.of((long) rowsPerGroup), 3L, 1L, 0L);

        // 4. < "10.0.0.0" (matches only group 0)
        List<Long> group0Ids = new ArrayList<>(rowsPerGroup);
        for (int i = 0; i < rowsPerGroup; i++) {
            group0Ids.add((long) i);
        }
        assertIpPruningCounters(parquetBytes, lt(SRC_IP, "10.0.0.0", DataType.IP), group0Ids, 3L, 1L, 0L);
    }

    public void testDeclaredIpNotInDictionaryPruningAcceptance() throws IOException {
        MessageType schema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")
        );
        List<String> rawIps = new ArrayList<>(30);
        // Group 0: subset of excluded {"10.0.0.1", "10.0.0.2"} -> must be pruned
        for (int i = 0; i < 10; i++) {
            rawIps.add(i % 2 == 0 ? "10.0.0.1" : "10.0.0.2");
        }
        // Group 1: {"10.0.0.1", "10.0.0.3"} -> kept
        for (int i = 0; i < 10; i++) {
            rawIps.add(i % 2 == 0 ? "10.0.0.1" : "10.0.0.3");
        }
        // Group 2: {"192.168.1.1", "192.168.1.2"} -> kept
        for (int i = 0; i < 10; i++) {
            rawIps.add(i % 2 == 0 ? "192.168.1.1" : "192.168.1.2");
        }

        byte[] parquetBytes = writeMultiGroupDictIpParquet(schema, 10, rawIps);
        assertThreeDictRowGroups(parquetBytes);

        List<Long> expectedIds = new ArrayList<>();
        for (int i = 10; i < 30; i++) {
            if (rawIps.get(i).equals("10.0.0.1") == false && rawIps.get(i).equals("10.0.0.2") == false) {
                expectedIds.add((long) i);
            }
        }
        assertIpPruningCounters(parquetBytes, not(in(SRC_IP, DataType.IP, "10.0.0.1", "10.0.0.2")), expectedIds, 3L, 2L, 0L);
    }

    /**
     * Acceptance test: null-free 3-group dictionary fixture prunes to 1 group with
     * {@code rowGroupsDictionaryFilterSkipped == 0} for single-block, multi-block, and no-slash
     * {@code CIDR_MATCH} predicates.
     */
    public void testCidrMatchMultiGroupDictionaryPruningAcceptance() throws IOException {
        MessageType schema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")
        );
        int rowsPerGroup = 30;
        List<String> rawIps = new ArrayList<>(rowsPerGroup * 3);
        // Group 0: 10.0.0.x (includes non-canonical ::ffff:10.0.0.1)
        rawIps.add("::ffff:10.0.0.1");
        for (int i = 1; i < rowsPerGroup; i++) {
            rawIps.add("10.0.0." + (2 + (i % 4)));
        }
        // Group 1: 192.168.1.x
        for (int i = 0; i < rowsPerGroup; i++) {
            rawIps.add("192.168.1." + (1 + (i % 4)));
        }
        // Group 2: 2001:db8::x
        for (int i = 0; i < rowsPerGroup; i++) {
            rawIps.add("2001:db8::" + Integer.toHexString(1 + (i % 4)));
        }

        byte[] parquetBytes = writeMultiGroupDictIpParquet(schema, rowsPerGroup, rawIps);
        assertThreeDictRowGroups(parquetBytes);

        List<Long> group0Ids = new ArrayList<>(rowsPerGroup);
        for (int i = 0; i < rowsPerGroup; i++) {
            group0Ids.add((long) i);
        }
        List<Long> group1Ids = new ArrayList<>(rowsPerGroup);
        for (int i = rowsPerGroup; i < rowsPerGroup * 2; i++) {
            group1Ids.add((long) i);
        }
        List<Long> group2Ids = new ArrayList<>(rowsPerGroup);
        for (int i = rowsPerGroup * 2; i < rowsPerGroup * 3; i++) {
            group2Ids.add((long) i);
        }

        // Single-block IPv4 CIDR (matches ::ffff:10.0.0.1 and 10.0.0.x in group 0 only)
        assertIpPruningCounters(parquetBytes, cidrMatch(SRC_IP, "10.0.0.0/24"), group0Ids, 3L, 1L, 0L);

        // Multi-block IPv4 + IPv6 CIDR (only group 2 matches 2001:db8::/32, plus disjoint 172.16.0.0/16)
        assertIpPruningCounters(parquetBytes, cidrMatch(SRC_IP, "172.16.0.0/16", "2001:db8::/32"), group2Ids, 3L, 1L, 0L);

        // No-slash single-address CIDR (matches ::ffff:10.0.0.1 at id 0 in group 0 only)
        assertIpPruningCounters(parquetBytes, cidrMatch(SRC_IP, "10.0.0.1"), List.of(0L), 3L, 1L, 0L);

        // Control: single-block matching group 1 only
        assertIpPruningCounters(parquetBytes, cidrMatch(SRC_IP, "192.168.1.0/24"), group1Ids, 3L, 1L, 0L);

        // Compound AND(..., CIDR_MATCH(...)) kept unsplit also prunes groups 1 and 2 via dictionary pruning;
        // OR and NOT remain conservatively unpushed.
        Expression nonSelectiveId = new GreaterThanOrEqual(Source.EMPTY, ID, new Literal(Source.EMPTY, 0L, DataType.LONG), null);
        Expression cidr = cidrMatch(SRC_IP, "10.0.0.0/24");
        Expression andCidr = new And(Source.EMPTY, nonSelectiveId, cidr);
        FilterPushdownSupport support = new ParquetFilterPushdownSupport();
        FilterPushdownSupport.PushdownResult andPush = support.pushFilters(List.of(andCidr));
        assertTrue(andPush.hasPushedFilter());
        ParquetFormatReader andReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("src_ip")
        ).withPushedFilter(andPush.pushedFilter());
        ParquetReaderCounters andCounters = (ParquetReaderCounters) andReader.newReadCounters();
        FormatReadContext andCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(IP_ONLY_READ_SCHEMA))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .readCounters(andCounters)
            .build();
        List<Long> andIds = collectIds(
            andReader,
            parquetBytes,
            andCtx,
            andPush.remainder(),
            (page, rowIndex) -> ipPageRowToMap(page, IP_ONLY_READ_SCHEMA, rowIndex)
        );
        assertEquals(group0Ids, andIds);
        ParquetReaderStatus andStatus = andCounters.snapshot();
        assertEquals(3L, andStatus.rowGroupsTotal());
        assertEquals(1L, andStatus.rowGroupsKept());
        assertEquals(0L, andStatus.rowGroupsDictionaryFilterSkipped());

        assertFalse(support.pushFilters(List.of(new Or(Source.EMPTY, nonSelectiveId, cidr))).hasPushedFilter());
        assertNull(new ParquetPushedExpressions(List.of(not(cidr))).toFilterPredicate(schema));
    }

    /**
     * <b>Guard test</b>: invalid CIDRs decline pushdown without producing an empty match;
     * {@code NOT CIDR_MATCH} with nulls and unparseables matches unpushed.
     */
    public void testCidrMatchGuards() throws IOException {
        MessageType stringSchema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")
        );
        byte[] mixedBytes = writeIpParquet(stringSchema, 4, (i, g) -> {
            if (i == 0) {
                g.add("src_ip", "10.0.0.1");
            } else if (i == 2) {
                g.add("src_ip", "not-an-ip");
            } else if (i == 3) {
                g.add("src_ip", "192.168.1.1");
            }
        });

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        for (String badSpec : List.of("::ffff:10.0.0.0/104", "999.0.0.0/8")) {
            Expression badCidr = cidrMatch(SRC_IP, badSpec);
            assertFalse("Invalid CIDR must decline pushdown: " + badSpec, support.pushFilters(List.of(badCidr)).hasPushedFilter());
            assertNull(new ParquetPushedExpressions(List.of(badCidr)).toFilterPredicate(stringSchema));
            assertEquals(List.of(0L, 1L, 2L, 3L), readAllIdsRawWithoutRemainderEval(mixedBytes, badCidr, true));
        }

        // NOT CIDR_MATCH with nulls and unparseables matches unpushed and pure-Java
        Expression notCidr = not(cidrMatch(SRC_IP, "10.0.0.0/8"));
        assertEquals(
            readDeclaredIp(mixedBytes, notCidr, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, false),
            readDeclaredIp(mixedBytes, notCidr, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, true)
        );
        assertEquals(List.of(3L), readDeclaredIp(mixedBytes, notCidr, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, true));
    }

    private void assertIpPruningCounters(
        byte[] parquetBytes,
        Expression filter,
        List<Long> expectedIds,
        long expectedTotalGroups,
        long expectedKeptGroups,
        long expectedDictSkipped
    ) throws IOException {
        assertIpPruningCounters(
            parquetBytes,
            filter,
            expectedIds,
            expectedTotalGroups,
            expectedKeptGroups,
            expectedDictSkipped,
            ErrorPolicy.STRICT
        );
    }

    private void assertIpPruningCounters(
        byte[] parquetBytes,
        Expression filter,
        List<Long> expectedIds,
        long expectedTotalGroups,
        long expectedKeptGroups,
        long expectedDictSkipped,
        ErrorPolicy policy
    ) throws IOException {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("src_ip")
        );
        List<Expression> remainder = splitTopLevelAnd(filter);
        FilterPushdownSupport.PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(remainder);
        assertTrue("Expected pushed filter for " + filter, result.hasPushedFilter());
        reader = reader.withPushedFilter(result.pushedFilter());
        remainder = result.remainder();
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(IP_ONLY_READ_SCHEMA))
            .errorPolicy(policy)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .readCounters(counters)
            .build();
        List<Long> actualIds = collectIds(
            reader,
            parquetBytes,
            ctx,
            remainder,
            (page, rowIndex) -> ipPageRowToMap(page, IP_ONLY_READ_SCHEMA, rowIndex)
        );
        assertEquals("Matched IDs for " + filter, expectedIds, actualIds);
        ParquetReaderStatus status = counters.snapshot();
        assertEquals("rowGroupsTotal for " + filter, expectedTotalGroups, status.rowGroupsTotal());
        assertEquals("rowGroupsKept for " + filter, expectedKeptGroups, status.rowGroupsKept());
        assertEquals("rowGroupsDictionaryFilterSkipped for " + filter, expectedDictSkipped, status.rowGroupsDictionaryFilterSkipped());
    }

    private void assertThreeDictRowGroups(byte[] parquetBytes) throws IOException {
        try (
            ParquetFileReader pf = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(inMemoryStorageObject(parquetBytes), footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            List<BlockMetaData> rowGroups = pf.getFooter().getBlocks();
            assertEquals(3, rowGroups.size());
            for (int i = 0; i < rowGroups.size(); i++) {
                ColumnChunkMetaData col = findColumnChunk(rowGroups.get(i), "src_ip");
                assertNotNull(col);
                assertEquals(0L, col.getStatistics().getNumNulls());
                assertTrue(
                    "Expected dictionaryFilterReadsDictionary in group " + i,
                    ParquetFormatReader.dictionaryFilterReadsDictionary(col)
                );
            }
        }
    }

    private static byte[] writeMultiGroupDictIpParquet(MessageType schema, int rowsPerGroup, List<String> rawIps) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withPageSize(4 * 1024)
                .withDictionaryPageSize(64 * 1024)
                .withDictionaryEncoding(true)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rawIps.size(); i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                if (rawIps.get(i) != null) {
                    g.add("src_ip", rawIps.get(i));
                }
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    /**
     * <b>Guard test</b> for genuine mid-chunk dictionary overflow ({@code PLAIN_DICTIONARY}
     * first page followed by {@code PLAIN} tail pages within the same column chunk): asserts both
     * {@code hasDictionaryEncodedPages()} and {@code hasNonDictionaryEncodedPages()} on
     * {@code EncodingStats}, {@code !dictionaryFilterReadsDictionary}, {@code rowGroupsDictionaryFilterSkipped == 1},
     * and exact matching for an {@code ==} target exclusively in the {@code PLAIN} tail and {@code NOT IN}.
     */
    public void testDeclaredIpMidChunkDictionaryOverflowGuard() throws IOException {
        MessageType schema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")
        );
        // Write >= 100 repeated rows first so page 0 flushes while still dictionary-encoded
        // (ColumnWriteStoreBase checks page size at row 100), then write unique IPs so the
        // 256-byte dictionary overflows and falls back to PLAIN for tail pages in the same chunk.
        int dictRows = 200;
        int plainTailRows = 100;
        int rowCount = dictRows + plainTailRows;
        List<String> rawIps = new ArrayList<>(rowCount);
        for (int i = 0; i < dictRows; i++) {
            rawIps.add(i % 2 == 0 ? "10.0.0.0" : "10.0.0.1");
        }
        for (int i = 0; i < plainTailRows; i++) {
            rawIps.add("10.0.1." + i);
        }

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageSize(128)
                .withDictionaryPageSize(256)
                .withDictionaryEncoding(true)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("src_ip", rawIps.get(i));
                writer.write(g);
            }
        }
        byte[] parquetBytes = out.toByteArray();

        try (
            ParquetFileReader pf = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(inMemoryStorageObject(parquetBytes), footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            List<BlockMetaData> rowGroups = pf.getFooter().getBlocks();
            assertEquals(1, rowGroups.size());
            ColumnChunkMetaData col = findColumnChunk(rowGroups.get(0), "src_ip");
            assertNotNull(col);
            assertTrue("Expected dictionary-encoded pages before overflow", col.getEncodingStats().hasDictionaryEncodedPages());
            assertTrue("Expected non-dictionary PLAIN tail pages after overflow", col.getEncodingStats().hasNonDictionaryEncodedPages());
            assertFalse("Expected dictionary overflow to PLAIN fallback", ParquetFormatReader.dictionaryFilterReadsDictionary(col));
        }

        // Target in the PLAIN tail exclusively & NOT IN excluding the dictionary-page values
        assertIpPruningCounters(parquetBytes, eq(SRC_IP, "10.0.1.90", DataType.IP), List.of(290L), 1L, 1L, 1L);

        List<Long> expectedNotIn = new ArrayList<>(plainTailRows);
        for (int i = dictRows; i < rowCount; i++) {
            expectedNotIn.add((long) i);
        }
        assertIpPruningCounters(parquetBytes, not(in(SRC_IP, DataType.IP, "10.0.0.0", "10.0.0.1")), expectedNotIn, 1L, 1L, 1L);
    }

    /**
     * <b>Guard test</b> pinning an all-null row group alongside a non-null dictionary group: verifies
     * positive comparison drops the all-null group via {@code acceptsNullValue() == false}, inverted
     * comparison conservatively preserves TVL correctness, and {@code IS NULL} returns the all-null rows.
     */
    public void testDeclaredIpAllNullRowGroupGuard() throws IOException {
        MessageType schema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")
        );
        int rowsPerGroup = 10;
        List<String> rawIps = new ArrayList<>(rowsPerGroup * 2);
        for (int i = 0; i < rowsPerGroup; i++) {
            rawIps.add(null);
        }
        for (int i = 0; i < rowsPerGroup; i++) {
            rawIps.add(i % 2 == 0 ? "10.0.0.1" : "10.0.0.2");
        }
        byte[] parquetBytes = writeMultiGroupDictIpParquet(schema, rowsPerGroup, rawIps);

        try (
            ParquetFileReader pf = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(inMemoryStorageObject(parquetBytes), footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            List<BlockMetaData> rowGroups = pf.getFooter().getBlocks();
            assertEquals(2, rowGroups.size());
            ColumnChunkMetaData nullChunk = findColumnChunk(rowGroups.get(0), "src_ip");
            assertNotNull(nullChunk);
            assertEquals(rowsPerGroup, nullChunk.getStatistics().getNumNulls());
            ColumnChunkMetaData dictChunk = findColumnChunk(rowGroups.get(1), "src_ip");
            assertNotNull(dictChunk);
            assertEquals(0L, dictChunk.getStatistics().getNumNulls());
            assertTrue(ParquetFormatReader.dictionaryFilterReadsDictionary(dictChunk));
        }

        // Positive comparison drops all-null group 0 via stats (acceptsNullValue == false)
        assertIpPruningCounters(parquetBytes, eq(SRC_IP, "10.0.0.1", DataType.IP), List.of(10L, 12L, 14L, 16L, 18L), 2L, 1L, 1L);

        // Positive, inverted, and IS NULL all match unpushed and pure-Java oracle
        IpDataset allNullDataset = buildIpDatasetFromRows(rawIps, null, parquetBytes);
        for (Expression filter : List.of(
            eq(SRC_IP, "10.0.0.1", DataType.IP),
            not(in(SRC_IP, DataType.IP, "10.0.0.1")),
            neq(SRC_IP, "10.0.0.1", DataType.IP),
            isNull(SRC_IP)
        )) {
            assertIpOracleAgreement(allNullDataset, filter, IP_ONLY_READ_SCHEMA, ErrorPolicy.STRICT, "ALL_NULL_RG");
        }
    }

    /**
     * <b>Guard test</b> comparing the baseline non-pruning reader path
     * ({@code new ParquetFormatReader(blockFactory, false)}) against the pruning path
     * ({@code new ParquetFormatReader(blockFactory, true)}) and pure-Java oracle across clean and
     * dirty multi-row-group dictionary datasets, including {@code NOT IN}, {@code !=}, nulls, and
     * unparseable values.
     */
    public void testDeclaredIpBaselinePathDifferentialGuard() throws IOException {
        IpDataset clean = buildDeclaredIpDataset(true, true);
        for (Expression filter : IP_FILTERS) {
            List<Long> baseline = readDeclaredIp(clean.parquetBytes(), filter, IP_READ_SCHEMA, ErrorPolicy.STRICT, true, true, false);
            List<Long> pruning = readDeclaredIp(clean.parquetBytes(), filter, IP_READ_SCHEMA, ErrorPolicy.STRICT, true, true, true);
            List<Long> pureJava = evalIpPureJava(clean.rows(), filter, false);
            checkIp("BASELINE_CLEAN", ErrorPolicy.STRICT, filter, "baseline-vs-pruning", baseline, pruning);
            checkIp("BASELINE_CLEAN", ErrorPolicy.STRICT, filter, "baseline-vs-pureJava", baseline, pureJava);
        }

        IpDataset dirty = buildDeclaredIpDataset(true, false);
        for (ErrorPolicy policy : List.of(ErrorPolicy.PERMISSIVE, SKIP_ROW_POLICY)) {
            for (Expression filter : IP_FILTERS) {
                List<Long> baseline = readDeclaredIp(dirty.parquetBytes(), filter, IP_READ_SCHEMA, policy, true, true, false);
                List<Long> pruning = readDeclaredIp(dirty.parquetBytes(), filter, IP_READ_SCHEMA, policy, true, true, true);
                List<Long> pureJava = evalIpPureJava(dirty.rows(), filter, policy.mode() == ErrorPolicy.Mode.SKIP_ROW);
                checkIp("BASELINE_DIRTY", policy, filter, "baseline-vs-pruning", baseline, pruning);
                checkIp("BASELINE_DIRTY", policy, filter, "baseline-vs-pureJava", baseline, pureJava);
            }
        }
    }

    /**
     * <b>Guard test</b> for additional query shapes on declared {@code ip}: {@code NOT(IS NOT NULL)} on the
     * 1-row unparseable guard, {@code OR} with keyword arm, {@code NOT(AND(ip == x, LIKE))},
     * {@code LIMIT}-style early drain, and {@code mv_*} on both flat {@code BINARY} and
     * {@code LIST<string>}.
     */
    public void testDeclaredIpQueryShapesAndMvGuard() throws IOException {
        // 1. NOT(src_ip IS NOT NULL) on 1-row "AWS Internal" (nullCount == 0) must keep row 0 under PERMISSIVE
        MessageType ipOnlySchema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip")
        );
        byte[] awsInternalBytes = writeIpParquet(ipOnlySchema, 1, (i, g) -> g.add("src_ip", "AWS Internal"));
        IpDataset awsInternalDataset = buildIpDatasetFromRows(List.of("AWS Internal"), null, awsInternalBytes);
        assertIpOracleAgreement(
            awsInternalDataset,
            not(isNotNull(SRC_IP)),
            IP_ONLY_READ_SCHEMA,
            ErrorPolicy.PERMISSIVE,
            "NOT_IS_NOT_NULL_GUARD",
            Set.of(0L)
        );

        // 2. OR with keyword, NOT(AND(ip == x, LIKE)), LIMIT-style partial drain, and flat mv_* shapes
        int rowsPerGroup = 30;
        List<String> rawIps = new ArrayList<>(rowsPerGroup * 3);
        List<String> labels = new ArrayList<>(rowsPerGroup * 3);
        for (int i = 0; i < rowsPerGroup; i++) {
            rawIps.add(i % 2 == 0 ? "::1" : "::2");
            labels.add("rg0");
        }
        for (int i = rowsPerGroup; i < rowsPerGroup * 2; i++) {
            rawIps.add(i % 2 == 0 ? "10.0.0.1" : "10.0.0.2");
            labels.add("rg1");
        }
        for (int i = rowsPerGroup * 2; i < rowsPerGroup * 3; i++) {
            rawIps.add(i % 2 == 0 ? "192.168.1.1" : "192.168.1.2");
            labels.add("rg2");
        }
        ByteArrayOutputStream rgOut = new ByteArrayOutputStream();
        SimpleGroupFactory gf = new SimpleGroupFactory(IP_SCHEMA);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(rgOut))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(IP_SCHEMA)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withPageSize(4 * 1024)
                .withDictionaryPageSize(64 * 1024)
                .withDictionaryEncoding(true)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rawIps.size(); i++) {
                Group g = gf.newGroup();
                g.add("id", (long) i);
                g.add("src_ip", rawIps.get(i));
                g.add("label", labels.get(i));
                writer.write(g);
            }
        }
        byte[] multiBytes = rgOut.toByteArray();
        assertThreeDictRowGroups(multiBytes);
        IpDataset multiDataset = buildIpDatasetFromRows(rawIps, labels, multiBytes);

        List<Expression> flatShapes = List.of(
            or(eq(SRC_IP, "::1", DataType.IP), eq(IP_LABEL, "rg2", DataType.KEYWORD)),
            not(and(eq(SRC_IP, "::1", DataType.IP), like(IP_LABEL, "rg0*"))),
            mvContains(SRC_IP, "10.0.0.1", DataType.IP),
            mvIntersects(SRC_IP, DataType.IP, "::1", "192.168.1.2"),
            mvInRange(SRC_IP, DataType.IP, "10.0.0.0", "10.0.0.255"),
            mvGreater(SRC_IP, "10.0.0.1", DataType.IP),
            mvLess(SRC_IP, "10.0.0.2", DataType.IP)
        );
        for (Expression shape : flatShapes) {
            assertIpOracleAgreement(multiDataset, shape, IP_READ_SCHEMA, ErrorPolicy.STRICT, "FLAT_SHAPES");
        }

        // Early LIMIT-style stop (close iterator as soon as 2 matching rows are read) matches unpushed
        Expression eqIp = eq(SRC_IP, "10.0.0.1", DataType.IP);
        assertEquals(List.of(30L, 32L), readFirstNMatchingIds(multiBytes, eqIp, false, 2, 2));
        assertEquals(readFirstNMatchingIds(multiBytes, eqIp, false, 2, 2), readFirstNMatchingIds(multiBytes, eqIp, true, 2, 2));

        // 3. mv_* on LIST<string> declared IP: pushdown declines cleanly and emits exact unpushed rows
        MessageType listSchema = ipSchema(
            Types.optionalList()
                .element(Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("element"))
                .named("src_ip")
        );
        byte[] listBytes = writeIpParquet(listSchema, 3, (i, g) -> {
            if (i == 0) {
                g.addGroup("src_ip").addGroup("list").add("element", Binary.fromString("10.0.0.1"));
            } else if (i == 1) {
                Group list = g.addGroup("src_ip");
                list.addGroup("list").add("element", Binary.fromString("10.0.0.1"));
                list.addGroup("list").add("element", Binary.fromString("192.168.1.1"));
            }
        });
        for (Expression mvExpr : List.of(
            mvContains(SRC_IP, "192.168.1.1", DataType.IP),
            mvIntersects(SRC_IP, DataType.IP, "192.168.1.1", "::1"),
            mvInRange(SRC_IP, DataType.IP, "192.168.0.0", "192.168.255.255"),
            mvGreater(SRC_IP, "10.0.0.1", DataType.IP),
            mvLess(SRC_IP, "10.0.0.1", DataType.IP)
        )) {
            assertEquals(
                "LIST<string> mv_* must pass all rows identically to unpushed for " + mvExpr,
                readAllIdsRawWithoutRemainderEval(listBytes, mvExpr, false),
                readAllIdsRawWithoutRemainderEval(listBytes, mvExpr, true)
            );
        }
    }

    private List<Long> readFirstNMatchingIds(byte[] parquetBytes, Expression filter, boolean pushdown, int batchSize, int limit)
        throws IOException {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("src_ip")
        );
        List<Expression> remainder = splitTopLevelAnd(filter);
        if (pushdown) {
            FilterPushdownSupport.PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(remainder);
            if (result.hasPushedFilter()) {
                reader = reader.withPushedFilter(result.pushedFilter());
            }
            remainder = result.remainder();
        }
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(IP_READ_SCHEMA))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(batchSize)
            .build();
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(parquetBytes), ctx)) {
            while (iter.hasNext() && ids.size() < limit) {
                Page page = iter.next();
                try {
                    for (int i = 0; i < page.getPositionCount() && ids.size() < limit; i++) {
                        Map<String, Object> row = ipPageRowToMap(page, IP_READ_SCHEMA, i);
                        boolean keep = true;
                        for (Expression conj : remainder) {
                            if (Boolean.TRUE.equals(evalNode(conj, row)) == false) {
                                keep = false;
                                break;
                            }
                        }
                        if (keep) {
                            ids.add((Long) row.get("id"));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    private List<Long> readAllIdsRawWithoutRemainderEval(byte[] parquetBytes, Expression filter, boolean pushdown) throws IOException {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("src_ip")
        );
        if (pushdown) {
            FilterPushdownSupport.PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(splitTopLevelAnd(filter));
            if (result.hasPushedFilter()) {
                reader = reader.withPushedFilter(result.pushedFilter());
            }
        }
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(IP_ONLY_READ_SCHEMA))
            .errorPolicy(ErrorPolicy.PERMISSIVE)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .build();
        return collectIds(reader, parquetBytes, ctx, List.of(), (page, rowIndex) -> ipPageRowToMap(page, IP_ONLY_READ_SCHEMA, rowIndex));
    }

    private static MessageType ipSchema(Type srcIpField) {
        return new MessageType("declared_ip_schema", Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"), srcIpField);
    }

    private static byte[] writeIpParquet(MessageType schema, int rowCount, BiConsumer<Integer, Group> populateRow) throws IOException {
        return writeIpParquet(schema, true, 64 * 1024L, 1024, rowCount, populateRow);
    }

    private static byte[] writeIpParquet(
        MessageType schema,
        boolean dictionary,
        long rowGroupSize,
        int pageSize,
        int rowCount,
        BiConsumer<Integer, Group> populateRow
    ) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(rowGroupSize)
                .withPageSize(pageSize)
                .withDictionaryEncoding(dictionary)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                populateRow.accept(i, g);
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    /**
     * Custom-schema differential test for the numeric vector fast paths: one constant-run column
     * (length >= {@link #READ_BATCH_SIZE} to trigger {@code Constant*Vector} batches) and one
     * nullable column per numeric type ({@code int}, {@code long}, {@code double} including
     * {@code -0.0}/{@code 0.0}/{@code NaN}), across all 6 operators and {@code NOT}.
     */
    public void testNumericConstantRunAndNullableDifferential() throws IOException {
        MessageType numericSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("c_int")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("n_int")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("c_long")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("n_long")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("c_double")
            .optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("n_double")
            .named("numeric_vector_differential_schema");

        ReferenceAttribute cIntAttr = attr("c_int", DataType.INTEGER);
        ReferenceAttribute nIntAttr = attr("n_int", DataType.INTEGER);
        ReferenceAttribute cLongAttr = attr("c_long", DataType.LONG);
        ReferenceAttribute nLongAttr = attr("n_long", DataType.LONG);
        ReferenceAttribute cDoubleAttr = attr("c_double", DataType.DOUBLE);
        ReferenceAttribute nDoubleAttr = attr("n_double", DataType.DOUBLE);
        List<Attribute> readSchema = List.of(attr("id", DataType.LONG), cIntAttr, nIntAttr, cLongAttr, nLongAttr, cDoubleAttr, nDoubleAttr);

        int constantRun = READ_BATCH_SIZE + 128;
        int totalRows = constantRun + 256;
        int[] intMixed = { Integer.MIN_VALUE, -1, 0, 42, Integer.MAX_VALUE };
        long[] longMixed = { Long.MIN_VALUE, -1L, 0L, 1_000_000_000_000L, Long.MAX_VALUE };
        double[] doubleMixed = { -0.0, 0.0, -1.0, 1.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY };

        List<Map<String, Object>> rows = new ArrayList<>(totalRows);
        for (int i = 0; i < totalRows; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", (long) i);
            row.put("c_int", i < constantRun ? 42 : intMixed[(i - constantRun) % intMixed.length]);
            row.put("n_int", i % 5 == 0 ? null : intMixed[i % intMixed.length]);
            row.put("c_long", i < constantRun ? 1_000_000_000_000L : longMixed[(i - constantRun) % longMixed.length]);
            row.put("n_long", i % 5 == 1 ? null : longMixed[i % longMixed.length]);
            row.put("c_double", i < constantRun ? -0.0 : doubleMixed[(i - constantRun) % doubleMixed.length]);
            row.put("n_double", i % 5 == 2 ? null : doubleMixed[i % doubleMixed.length]);
            rows.add(row);
        }

        boolean dictionary = randomBoolean();
        byte[] parquetBytes = writeIpParquet(numericSchema, dictionary, 32 * 1024L, 1024, totalRows, (i, g) -> {
            Map<String, Object> r = rows.get(i);
            g.add("c_int", (Integer) r.get("c_int"));
            if (r.get("n_int") != null) {
                g.add("n_int", (Integer) r.get("n_int"));
            }
            g.add("c_long", (Long) r.get("c_long"));
            if (r.get("n_long") != null) {
                g.add("n_long", (Long) r.get("n_long"));
            }
            g.add("c_double", (Double) r.get("c_double"));
            if (r.get("n_double") != null) {
                g.add("n_double", (Double) r.get("n_double"));
            }
        });

        List<Expression> baseComparisons = new ArrayList<>();
        for (Attribute col : List.of(cIntAttr, nIntAttr)) {
            Literal lit = new Literal(Source.EMPTY, 42, DataType.INTEGER);
            addAllSixComparisons(baseComparisons, col, lit);
        }
        for (Attribute col : List.of(cLongAttr, nLongAttr)) {
            Literal lit = new Literal(Source.EMPTY, 1_000_000_000_000L, DataType.LONG);
            addAllSixComparisons(baseComparisons, col, lit);
        }
        for (Attribute col : List.of(cDoubleAttr, nDoubleAttr)) {
            for (double bound : new double[] { 0.0, Double.NaN }) {
                Literal lit = new Literal(Source.EMPTY, bound, DataType.DOUBLE);
                addAllSixComparisons(baseComparisons, col, lit);
            }
        }

        ParquetFilterPushdownSupport pushdownSupport = new ParquetFilterPushdownSupport();
        boolean checkedDeclinedDoublePreRecheck = false;
        for (Expression cmp : baseComparisons) {
            for (Expression filter : List.of(cmp, new Not(Source.EMPTY, cmp))) {
                Set<Long> pureJava = new TreeSet<>();
                for (Map<String, Object> r : rows) {
                    if (Boolean.TRUE.equals(evalExactNumeric(filter, r))) {
                        pureJava.add((Long) r.get("id"));
                    }
                }

                Set<Long> unpushed = readNumericIds(parquetBytes, readSchema, filter, false, true, pushdownSupport);
                Set<Long> pushed = readNumericIds(parquetBytes, readSchema, filter, true, true, pushdownSupport);
                assertEquals("unpushed vs pureJava for " + filter + " (dict=" + dictionary + ")", pureJava, unpushed);
                assertEquals("pushed vs pureJava for " + filter + " (dict=" + dictionary + ")", pureJava, pushed);

                if (new ParquetPushedExpressions(List.of(filter)).toTranslatedFilter(numericSchema, Map.of(), Set.of())
                    .predicate() == null) {
                    Set<Long> preRecheck = readNumericIds(parquetBytes, readSchema, filter, true, false, pushdownSupport);
                    assertEquals("pre-recheck pushed vs pureJava for " + filter + " (dict=" + dictionary + ")", pureJava, preRecheck);
                    if (filter instanceof NotEquals ne
                        && ne.left().equals(cDoubleAttr)
                        && ne.right() instanceof Literal lit
                        && Double.valueOf(0.0).equals(lit.value())) {
                        checkedDeclinedDoublePreRecheck = true;
                    }
                }
            }
        }
        assertTrue("expected c_double != 0.0 footer translation to be declined and checked pre-recheck", checkedDeclinedDoublePreRecheck);
    }

    private static void addAllSixComparisons(List<Expression> out, Attribute col, Literal lit) {
        out.add(new Equals(Source.EMPTY, col, lit, null));
        out.add(new NotEquals(Source.EMPTY, col, lit, null));
        out.add(new LessThan(Source.EMPTY, col, lit, null));
        out.add(new LessThanOrEqual(Source.EMPTY, col, lit, null));
        out.add(new GreaterThan(Source.EMPTY, col, lit, null));
        out.add(new GreaterThanOrEqual(Source.EMPTY, col, lit, null));
    }

    private Set<Long> readNumericIds(
        byte[] parquetBytes,
        List<Attribute> readSchema,
        Expression filter,
        boolean pushdown,
        boolean applyRemainder,
        ParquetFilterPushdownSupport pushdownSupport
    ) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true);
        boolean checkRemainder = applyRemainder;
        if (pushdown) {
            reader = reader.withPushedFilter(new ParquetPushedExpressions(List.of(filter)));
            if (applyRemainder) {
                checkRemainder = pushdownSupport.canPush(filter) != FilterPushdownSupport.Pushability.YES;
            }
        }
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(readSchema))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .build();
        Set<Long> ids = new TreeSet<>();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(parquetBytes), ctx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        Map<String, Object> row = numericPageRowToMap(page, readSchema, i);
                        if (checkRemainder == false || Boolean.TRUE.equals(evalExactNumeric(filter, row))) {
                            ids.add((Long) row.get("id"));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    private static Map<String, Object> numericPageRowToMap(Page page, List<Attribute> readSchema, int rowIndex) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (int colIdx = 0; colIdx < readSchema.size(); colIdx++) {
            Attribute attr = readSchema.get(colIdx);
            Block block = page.getBlock(colIdx);
            if (block.isNull(rowIndex)) {
                row.put(attr.name(), null);
            } else if (attr.dataType() == DataType.INTEGER) {
                row.put(attr.name(), ((IntBlock) block).getInt(rowIndex));
            } else if (attr.dataType() == DataType.LONG) {
                row.put(attr.name(), ((LongBlock) block).getLong(rowIndex));
            } else if (attr.dataType() == DataType.DOUBLE) {
                row.put(attr.name(), ((DoubleBlock) block).getDouble(rowIndex));
            } else {
                throw new AssertionError("Unsupported attribute type: " + attr.dataType());
            }
        }
        return row;
    }

    @Nullable
    private static Boolean evalExactNumeric(Expression expr, Map<String, Object> row) {
        if (expr instanceof Not not) {
            Boolean inner = evalExactNumeric(not.field(), row);
            return inner == null ? null : (inner ? Boolean.FALSE : Boolean.TRUE);
        }
        if (expr instanceof EsqlBinaryComparison bc) {
            String name = ((ReferenceAttribute) bc.left()).name();
            Object v = row.get(name);
            if (v == null) {
                return null;
            }
            Object litVal = ((Literal) bc.right()).value();
            if (v instanceof Integer iv && litVal instanceof Integer lv) {
                return evalPrimitiveComparison(iv.intValue(), lv.intValue(), bc);
            }
            if (v instanceof Long lv && litVal instanceof Long llv) {
                return evalPrimitiveComparison(lv.longValue(), llv.longValue(), bc);
            }
            if (v instanceof Double dv && litVal instanceof Double dlv) {
                return evalIeeeComparison(dv.doubleValue(), dlv.doubleValue(), bc);
            }
            throw new AssertionError("Unexpected value/literal types: " + v.getClass() + " vs " + litVal.getClass());
        }
        throw new AssertionError("Unexpected expression: " + expr);
    }

    private static boolean evalPrimitiveComparison(int v, int lit, EsqlBinaryComparison bc) {
        if (bc instanceof Equals) return v == lit;
        if (bc instanceof NotEquals) return v != lit;
        if (bc instanceof LessThan) return v < lit;
        if (bc instanceof LessThanOrEqual) return v <= lit;
        if (bc instanceof GreaterThan) return v > lit;
        if (bc instanceof GreaterThanOrEqual) return v >= lit;
        throw new AssertionError("Unexpected comparison: " + bc);
    }

    private static boolean evalPrimitiveComparison(long v, long lit, EsqlBinaryComparison bc) {
        if (bc instanceof Equals) return v == lit;
        if (bc instanceof NotEquals) return v != lit;
        if (bc instanceof LessThan) return v < lit;
        if (bc instanceof LessThanOrEqual) return v <= lit;
        if (bc instanceof GreaterThan) return v > lit;
        if (bc instanceof GreaterThanOrEqual) return v >= lit;
        throw new AssertionError("Unexpected comparison: " + bc);
    }

    private static boolean evalIeeeComparison(double v, double lit, EsqlBinaryComparison bc) {
        if (bc instanceof Equals) return v == lit;
        if (bc instanceof NotEquals) return v != lit;
        if (bc instanceof LessThan) return v < lit;
        if (bc instanceof LessThanOrEqual) return v <= lit;
        if (bc instanceof GreaterThan) return v > lit;
        if (bc instanceof GreaterThanOrEqual) return v >= lit;
        throw new AssertionError("Unexpected comparison: " + bc);
    }

    /**
     * <b>Pin test</b>: a standalone IP UDP predicate on an indexed {@code PLAIN} Parquet file with
     * no TopN must neither fetch unused {@code ColumnIndex} bytes nor set {@code page_index_used},
     * while preserving {@code ColumnIndex} for useful {@code AND} siblings and {@code OffsetIndex}
     * for projection-only late-materialization clipping.
     */
    public void testDeclaredIpPlainIndexedSkipsUnusedColumnIndex() throws IOException {
        MessageType schema = new MessageType(
            "plain_indexed_ip_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("src_ip"),
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("payload")
        );
        int rowCount = 400;
        String pad = "x".repeat(512);
        byte[] parquetBytes = writeIpParquet(schema, false, 64 * 1024 * 1024L, 1024, rowCount, (i, g) -> {
            g.add("src_ip", i == 150 ? "10.0.0.1" : "10.0.1." + (i % 100));
            g.add("payload", i + "_" + pad);
        });

        IndexReference ipCi;
        IndexReference idCi;
        IndexReference payloadOi;
        try (
            ParquetFileReader pf = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(inMemoryStorageObject(parquetBytes), footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            List<BlockMetaData> blocks = pf.getFooter().getBlocks();
            assertEquals(1, blocks.size());
            ColumnChunkMetaData ipCol = findColumnChunk(blocks.get(0), "src_ip");
            ColumnChunkMetaData idCol = findColumnChunk(blocks.get(0), "id");
            ColumnChunkMetaData payloadCol = findColumnChunk(blocks.get(0), "payload");
            assertNotNull(ipCol);
            assertNotNull(idCol);
            assertNotNull(payloadCol);
            assertFalse("Expected PLAIN encoding", ParquetFormatReader.dictionaryFilterReadsDictionary(ipCol));
            ipCi = ipCol.getColumnIndexReference();
            idCi = idCol.getColumnIndexReference();
            payloadOi = payloadCol.getOffsetIndexReference();
            assertNotNull("Expected ColumnIndex on src_ip", ipCi);
            assertTrue(ipCi.getLength() > 0);
            assertNotNull("Expected ColumnIndex on id", idCi);
            assertTrue(idCi.getLength() > 0);
            assertNotNull("Expected OffsetIndex on payload", payloadOi);
            assertTrue(payloadOi.getLength() > 0);
        }

        Settings noFooterCache = Settings.builder().put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "1b").build();
        // 1. Standalone IP predicate, no TopN: no ColumnIndex read and page_index_used == false
        var standaloneStorage = new ParquetLimitIoClipTests.RecordingStorageObject(parquetBytes);
        ParquetReaderCounters standaloneCounters = runPlainIpQuery(
            noFooterCache,
            standaloneStorage,
            eq(SRC_IP, "10.0.0.1", DataType.IP),
            IP_ONLY_READ_SCHEMA,
            FormatReader.NO_LIMIT,
            List.of(150L)
        );
        assertFalse("Standalone IP UDP must not mark page_index_used", standaloneCounters.snapshot().pageIndexUsed());
        assertEquals(
            "Standalone IP UDP must not read src_ip ColumnIndex",
            0L,
            nonFooterOverlapBytes(standaloneStorage, ipCi.getOffset(), ipCi.getLength())
        );

        // 2. Standalone IP predicate with projection-only column + LIMIT: keeps payload OffsetIndex, skips src_ip ColumnIndex
        var lateMatStorage = new ParquetLimitIoClipTests.RecordingStorageObject(parquetBytes);
        List<Attribute> withPayloadSchema = List.of(ID, SRC_IP, new ReferenceAttribute(Source.EMPTY, "payload", DataType.KEYWORD));
        ParquetReaderCounters lateMatCounters = runPlainIpQuery(
            noFooterCache,
            lateMatStorage,
            eq(SRC_IP, "10.0.0.1", DataType.IP),
            withPayloadSchema,
            1,
            List.of(150L)
        );
        assertFalse(lateMatCounters.snapshot().pageIndexUsed());
        assertEquals(0L, nonFooterOverlapBytes(lateMatStorage, ipCi.getOffset(), ipCi.getLength()));
        assertTrue(
            "Late-materialization clipping must retain projection-only OffsetIndex",
            nonFooterOverlapBytes(lateMatStorage, payloadOi.getOffset(), payloadOi.getLength()) > 0
        );

        // 3. Compounded AND with useful sibling id == 150: preserves id ColumnIndex and page_index_used == true
        var andStorage = new ParquetLimitIoClipTests.RecordingStorageObject(parquetBytes);
        ParquetReaderCounters andCounters = runPlainIpQuery(
            noFooterCache,
            andStorage,
            new And(Source.EMPTY, eq(SRC_IP, "10.0.0.1", DataType.IP), eq(ID, 150L, DataType.LONG)),
            IP_ONLY_READ_SCHEMA,
            FormatReader.NO_LIMIT,
            List.of(150L)
        );
        assertTrue("Useful AND sibling must mark page_index_used", andCounters.snapshot().pageIndexUsed());
        assertTrue(
            "Useful AND sibling id must read its ColumnIndex",
            nonFooterOverlapBytes(andStorage, idCi.getOffset(), idCi.getLength()) > 0
        );

        // 4. Standalone IP predicate with dynamic TopN threshold on id: preserves id ColumnIndex, skips src_ip ColumnIndex
        var topNStorage = new ParquetLimitIoClipTests.RecordingStorageObject(parquetBytes);
        SharedNumericThreshold channel = new SharedNumericThreshold.Supplier(true, false).get();
        channel.offer(200L);
        try (DynamicThreshold threshold = new DynamicThreshold("id", ElementType.LONG, true, false, channel)) {
            ParquetFormatReader topNReader = (ParquetFormatReader) new ParquetFormatReader(noFooterCache, blockFactory)
                .withDynamicThreshold(threshold)
                .withDeclaredTypeColumns(Set.of("src_ip"));
            FilterPushdownSupport.PushdownResult topNPush = new ParquetFilterPushdownSupport().pushFilters(
                List.of(eq(SRC_IP, "10.0.0.1", DataType.IP))
            );
            topNReader = topNReader.withPushedFilter(topNPush.pushedFilter());
            ParquetReaderCounters topNCounters = (ParquetReaderCounters) topNReader.newReadCounters();
            FormatReadContext topNCtx = FormatReadContext.builder()
                .readSchema(ExternalSchema.fieldsOf(IP_ONLY_READ_SCHEMA))
                .errorPolicy(ErrorPolicy.STRICT)
                .informationalWarningSink(w -> {})
                .batchSize(READ_BATCH_SIZE)
                .readCounters(topNCounters)
                .build();
            List<Long> topNIds = new ArrayList<>();
            try (CloseableIterator<Page> iter = topNReader.read(topNStorage, topNCtx)) {
                while (iter.hasNext()) {
                    Page page = iter.next();
                    try {
                        LongBlock idBlock = (LongBlock) page.getBlock(0);
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            topNIds.add(idBlock.getLong(i));
                        }
                    } finally {
                        page.releaseBlocks();
                    }
                }
            }
            assertEquals(List.of(150L), topNIds);
            assertFalse(topNCounters.snapshot().pageIndexUsed());
            assertTrue(
                "Dynamic TopN must retain threshold column ColumnIndex",
                nonFooterOverlapBytes(topNStorage, idCi.getOffset(), idCi.getLength()) > 0
            );
        }

        // 5. Standalone CIDR_MATCH predicate, no TopN: no ColumnIndex read and page_index_used == false
        var cidrStorage = new ParquetLimitIoClipTests.RecordingStorageObject(parquetBytes);
        ParquetReaderCounters cidrCounters = runPlainIpQuery(
            noFooterCache,
            cidrStorage,
            cidrMatch(SRC_IP, "10.0.0.0/24"),
            IP_ONLY_READ_SCHEMA,
            FormatReader.NO_LIMIT,
            List.of(150L)
        );
        assertFalse("Standalone CIDR_MATCH UDP must not mark page_index_used", cidrCounters.snapshot().pageIndexUsed());
        assertEquals(
            "Standalone CIDR_MATCH UDP must not read src_ip ColumnIndex",
            0L,
            nonFooterOverlapBytes(cidrStorage, ipCi.getOffset(), ipCi.getLength())
        );
    }

    private static long nonFooterOverlapBytes(ParquetLimitIoClipTests.RecordingStorageObject storage, long offset, long length) {
        long fileLength = storage.length();
        long end = offset + length;
        long total = 0L;
        for (long[] range : storage.gets) {
            // Exclude the footer tail prefetch ending at EOF so overlap reflects metadata/data reads only.
            if (range[0] + range[1] < fileLength) {
                total += Math.max(0L, Math.min(range[0] + range[1], end) - Math.max(range[0], offset));
            }
        }
        return total;
    }

    private ParquetReaderCounters runPlainIpQuery(
        Settings settings,
        StorageObject storage,
        Expression filter,
        List<Attribute> readSchema,
        int rowLimit,
        List<Long> expectedIds
    ) throws IOException {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(settings, blockFactory).withDeclaredTypeColumns(
            Set.of("src_ip")
        );
        FilterPushdownSupport.PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(splitTopLevelAnd(filter));
        assertTrue(result.hasPushedFilter());
        reader = reader.withPushedFilter(result.pushedFilter());
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(readSchema))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .rowLimit(rowLimit)
            .readCounters(counters)
            .build();
        List<Long> actualIds = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(storage, ctx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    LongBlock idBlock = (LongBlock) page.getBlock(0);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        actualIds.add(idBlock.getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(expectedIds, actualIds);
        return counters;
    }

    public void testNumericUint32IpPruningAndDifferential() throws IOException {
        MessageType schema = ipSchema(
            Types.optional(PrimitiveType.PrimitiveTypeName.INT32).as(LogicalTypeAnnotation.intType(32, false)).named("src_ip")
        );
        Integer[] values = {
            0x0A000001,
            0x0A000002,
            null,
            0x0A000003,
            (int) 0x80000001L,
            (int) 0x80000002L,
            (int) 0x80000003L,
            (int) 0x80000004L,
            (int) 0xC0A80101L,
            (int) 0xC0A80102L,
            (int) 0xC0A80103L,
            (int) 0xC0A80104L };
        byte[] parquetBytes = writeMultiGroupPlainIpParquet(schema, 4, values.length, (i, g) -> {
            if (values[i] != null) {
                g.add("src_ip", values[i]);
            }
        });
        assertThreePlainRowGroups(parquetBytes);

        // Pruning counters + differential checks on key operators across 0x80000000 sign boundary
        List<Expression> extraDifferential = List.of(
            eq(SRC_IP, "2001:db8::1", DataType.IP),
            not(eq(SRC_IP, "2001:db8::1", DataType.IP)),
            neq(SRC_IP, "128.0.0.1", DataType.IP),
            lt(SRC_IP, "128.0.0.2", DataType.IP),
            in(SRC_IP, DataType.IP, "10.0.0.1", "2001:db8::1"),
            not(in(SRC_IP, DataType.IP, "10.0.0.1", "2001:db8::1")),
            not(in(SRC_IP, DataType.IP, "2001:db8::1")),
            isNotNull(SRC_IP),
            cidrMatch(SRC_IP, "2001:db8::/32"),
            not(cidrMatch(SRC_IP, "10.0.0.0/8")),
            mvContains(SRC_IP, "128.0.0.1", DataType.IP),
            mvIntersects(SRC_IP, DataType.IP, "10.0.0.1", "192.168.1.1")
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "UINT32_PLAIN",
            eq(SRC_IP, "10.0.0.1", DataType.IP),
            List.of(0L),
            3L,
            1L,
            3L,
            ErrorPolicy.STRICT
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "UINT32_PLAIN",
            gt(SRC_IP, "128.0.0.4", DataType.IP),
            List.of(8L, 9L, 10L, 11L),
            3L,
            1L,
            3L,
            ErrorPolicy.STRICT
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "UINT32_PLAIN",
            in(SRC_IP, DataType.IP, "10.0.0.1", "128.0.0.1"),
            List.of(0L, 4L),
            3L,
            2L,
            3L,
            ErrorPolicy.STRICT
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "UINT32_PLAIN",
            in(SRC_IP, DataType.IP, "128.0.0.1", "192.168.1.1"),
            List.of(4L, 8L),
            3L,
            2L,
            3L,
            ErrorPolicy.STRICT
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "UINT32_PLAIN",
            in(SRC_IP, DataType.IP, "10.0.0.1", "192.168.1.1"),
            List.of(0L, 8L),
            3L,
            3L,
            3L,
            ErrorPolicy.STRICT
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "UINT32_PLAIN",
            cidrMatch(SRC_IP, "192.168.0.0/16"),
            List.of(8L, 9L, 10L, 11L),
            3L,
            1L,
            3L,
            ErrorPolicy.STRICT
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "UINT32_PLAIN",
            cidrMatch(SRC_IP, "128.0.0.0/1"),
            List.of(4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L),
            3L,
            2L,
            3L,
            ErrorPolicy.STRICT
        );
        assertIpCounterAndDiff(parquetBytes, "UINT32_PLAIN", isNull(SRC_IP), List.of(2L), 3L, 1L, 3L, ErrorPolicy.STRICT);
        for (ErrorPolicy policy : List.of(ErrorPolicy.STRICT, ErrorPolicy.PERMISSIVE)) {
            for (Expression filter : extraDifferential) {
                checkIp(
                    "UINT32_PLAIN",
                    policy,
                    filter,
                    "pushed-vs-unpushed",
                    readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, policy, true),
                    readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, policy, false)
                );
            }
        }
    }

    public void testNumericInt64IpPruningAndDifferential() throws IOException {
        MessageType schema = ipSchema(Types.optional(PrimitiveType.PrimitiveTypeName.INT64).named("src_ip"));
        Long[] values = {
            0x0A000001L,
            0x0A000002L,
            null,
            0x0A000003L,
            -5L,
            5_000_000_000L,
            0x80000001L,
            -1L,
            0xC0A80101L,
            0xC0A80102L,
            0xC0A80103L,
            0xC0A80104L };
        byte[] parquetBytes = writeMultiGroupPlainIpParquet(schema, 4, values.length, (i, g) -> {
            if (values[i] != null) {
                g.add("src_ip", values[i]);
            }
        });
        assertThreePlainRowGroups(parquetBytes);

        assertIpCounterAndDiff(
            parquetBytes,
            "INT64_PLAIN",
            eq(SRC_IP, "10.0.0.1", DataType.IP),
            List.of(0L),
            3L,
            2L,
            3L,
            ErrorPolicy.PERMISSIVE
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "INT64_PLAIN",
            lt(SRC_IP, "10.0.0.1", DataType.IP),
            List.of(),
            3L,
            1L,
            3L,
            ErrorPolicy.PERMISSIVE
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "INT64_PLAIN",
            neq(SRC_IP, "192.168.1.1", DataType.IP),
            List.of(0L, 1L, 3L, 6L, 9L, 10L, 11L),
            3L,
            3L,
            3L,
            ErrorPolicy.PERMISSIVE
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "INT64_PLAIN",
            not(lt(SRC_IP, "192.168.1.1", DataType.IP)),
            List.of(8L, 9L, 10L, 11L),
            3L,
            2L,
            3L,
            ErrorPolicy.PERMISSIVE
        );
        assertIpCounterAndDiff(
            parquetBytes,
            "INT64_PLAIN",
            cidrMatch(SRC_IP, "192.168.0.0/16"),
            List.of(8L, 9L, 10L, 11L),
            3L,
            2L,
            3L,
            ErrorPolicy.PERMISSIVE
        );
        assertNull(new ParquetPushedExpressions(List.of(isNull(SRC_IP))).toFilterPredicate(schema));
        assertIpCounterAndDiff(parquetBytes, "INT64_PLAIN", isNull(SRC_IP), List.of(2L, 4L, 5L, 7L), 0L, 0L, 0L, ErrorPolicy.PERMISSIVE);

        for (Expression filter : List.of(
            eq(SRC_IP, "2001:db8::1", DataType.IP),
            gt(SRC_IP, "128.0.0.1", DataType.IP),
            in(SRC_IP, DataType.IP, "10.0.0.1", "192.168.1.1"),
            in(SRC_IP, DataType.IP, "10.0.0.1", "2001:db8::1"),
            not(in(SRC_IP, DataType.IP, "10.0.0.1", "2001:db8::1")),
            isNotNull(SRC_IP),
            cidrMatch(SRC_IP, "10.0.0.0/8"),
            not(cidrMatch(SRC_IP, "10.0.0.0/8"))
        )) {
            checkIp(
                "INT64_PLAIN",
                ErrorPolicy.PERMISSIVE,
                filter,
                "pushed-vs-unpushed",
                readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, true),
                readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, false)
            );
        }

        // Under STRICT, an unpruned invalid group fails coercion
        expectThrows(
            Exception.class,
            () -> readDeclaredIp(parquetBytes, eq(SRC_IP, "128.0.0.1", DataType.IP), IP_ONLY_READ_SCHEMA, ErrorPolicy.STRICT, true)
        );
    }

    private void assertIpCounterAndDiff(
        byte[] parquetBytes,
        String tag,
        Expression filter,
        List<Long> expectedIds,
        long expectedTotalGroups,
        long expectedKeptGroups,
        long expectedDictSkipped,
        ErrorPolicy policy
    ) throws IOException {
        assertIpPruningCounters(parquetBytes, filter, expectedIds, expectedTotalGroups, expectedKeptGroups, expectedDictSkipped, policy);
        checkIp(
            tag,
            policy,
            filter,
            "pushed-vs-unpushed",
            expectedIds,
            readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, policy, false)
        );
    }

    private void assertThreePlainRowGroups(byte[] parquetBytes) throws IOException {
        try (
            ParquetFileReader pf = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(inMemoryStorageObject(parquetBytes), footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            List<BlockMetaData> rowGroups = pf.getFooter().getBlocks();
            assertEquals(3, rowGroups.size());
            for (int i = 0; i < rowGroups.size(); i++) {
                ColumnChunkMetaData col = findColumnChunk(rowGroups.get(i), "src_ip");
                assertNotNull(col);
                assertFalse("Expected PLAIN encoding in group " + i, col.getEncodingStats().hasDictionaryEncodedPages());
            }
        }
    }

    private static byte[] writeMultiGroupPlainIpParquet(
        MessageType schema,
        int rowsPerGroup,
        int rowCount,
        BiConsumer<Integer, Group> populateRow
    ) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withPageSize(4 * 1024)
                .withDictionaryEncoding(false)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                populateRow.accept(i, g);
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    /**
     * Differential and pruning test for raw binary IP physical encodings ({@code FLBA(16)},
     * {@code UUID}, and {@code FLBA(4)}): verifies pushed == unpushed across comparisons, null
     * checks, {@code IN}/{@code NOT IN}, {@code CIDR_MATCH}, and {@code NOT(...)} guards
     * (including high-bit IPv4 {@code >= 128.0.0.0} and pure-IPv6 literals on {@code FLBA(4)}),
     * plus actual row-group and ColumnIndex page skipping.
     */
    public void testRawBinaryIpFlba16UuidAndFlba4DifferentialAndPruning() throws IOException {
        int rowsPerGroup = 300;
        int totalRows = rowsPerGroup * 3;
        String pad = "p".repeat(256);

        // 1. FLBA(16) and UUID: 3 sorted row groups (RG0: 10.0.0-2.x + nulls, RG1: 192.168.0-2.x, RG2: 2001:db8::x + fe80::x)
        List<String> v16Values = new ArrayList<>(totalRows);
        for (int i = 0; i < totalRows; i++) {
            int rg = i / rowsPerGroup;
            int off = i % rowsPerGroup;
            if (rg == 0) {
                v16Values.add(off % 75 == 0 ? null : "10.0." + (off / 100) + "." + ((off % 100) + 1));
            } else if (rg == 1) {
                v16Values.add("192.168." + (off / 100) + "." + ((off % 100) + 1));
            } else if (off < 150) {
                v16Values.add("2001:db8:" + (off / 100) + "::" + Integer.toHexString((off % 100) + 1));
            } else {
                v16Values.add("fe80::" + Integer.toHexString(off - 149));
            }
        }

        List<MessageType> v16Schemas = List.of(
            new MessageType(
                "flba16_ip_schema",
                Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
                Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16).named("src_ip"),
                Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("payload")
            ),
            new MessageType(
                "uuid_ip_schema",
                Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
                Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(16)
                    .as(LogicalTypeAnnotation.uuidType())
                    .named("src_ip"),
                Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("payload")
            )
        );

        List<Expression> v16Filters = List.of(
            eq(SRC_IP, "192.168.1.5", DataType.IP),
            eq(SRC_IP, "fe80::5", DataType.IP),
            neq(SRC_IP, "10.0.0.2", DataType.IP),
            lt(SRC_IP, "fe80::5", DataType.IP),
            lte(SRC_IP, "192.168.0.10", DataType.IP),
            gt(SRC_IP, "fe80::1", DataType.IP),
            gte(SRC_IP, "2001:db8::1", DataType.IP),
            isNull(SRC_IP),
            isNotNull(SRC_IP),
            not(isNotNull(SRC_IP)),
            in(SRC_IP, DataType.IP, "10.0.0.2", "fe80::5"),
            not(in(SRC_IP, DataType.IP, "10.0.0.2", "192.168.1.5")),
            not(eq(SRC_IP, "192.168.1.5", DataType.IP)),
            not(lt(SRC_IP, "192.168.0.5", DataType.IP)),
            cidrMatch(SRC_IP, "192.168.1.0/24"),
            cidrMatch(SRC_IP, "10.0.0.1", "fe80::/64"),
            cidrMatch(SRC_IP, "192.168.1.5"),
            not(cidrMatch(SRC_IP, "10.0.0.0/8")),
            new Or(
                Source.EMPTY,
                new And(Source.EMPTY, gte(ID, 100L, DataType.LONG), cidrMatch(SRC_IP, "192.168.1.0/24")),
                eq(SRC_IP, "fe80::5", DataType.IP)
            )
        );

        for (MessageType schema : v16Schemas) {
            byte[] parquetBytes = writeMultiGroupRawIpParquet(schema, rowsPerGroup, 1024, totalRows, (i, g) -> {
                String ip = v16Values.get(i);
                if (ip != null) {
                    g.add("src_ip", Binary.fromConstantByteArray(StringUtils.parseIP(ip).bytes));
                }
                g.add("payload", i + "_" + pad);
            });
            for (Expression filter : v16Filters) {
                List<Long> unpushed = readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, false);
                List<Long> pushed = readDeclaredIp(parquetBytes, filter, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, true);
                assertEquals("Mismatch on " + schema.getName() + " for " + filter, unpushed, pushed);
            }
            assertRawBinaryIpPruning(parquetBytes, eq(SRC_IP, "192.168.1.5", DataType.IP), List.of(404L), 3, 1, true);
            assertRawBinaryIpPruning(parquetBytes, isNull(SRC_IP), List.of(0L, 75L, 150L, 225L), 3, 1, false);
            assertRawBinaryIpPruning(
                parquetBytes,
                cidrMatch(SRC_IP, "192.168.1.0/24"),
                readDeclaredIp(parquetBytes, cidrMatch(SRC_IP, "192.168.1.0/24"), IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, false),
                3,
                1,
                true
            );
        }

        // 2. FLBA(4): 3 sorted row groups including high-bit >= 128.0.0.0
        List<String> v4Values = new ArrayList<>(totalRows);
        for (int i = 0; i < totalRows; i++) {
            int rg = i / rowsPerGroup;
            int off = i % rowsPerGroup;
            if (rg == 0) {
                v4Values.add(off % 75 == 0 ? null : "10.0." + (off / 100) + "." + ((off % 100) + 1));
            } else if (rg == 1) {
                v4Values.add("128.0." + (off / 100) + "." + ((off % 100) + 1));
            } else {
                v4Values.add("192.168." + (off / 100) + "." + ((off % 100) + 1));
            }
        }
        MessageType flba4Schema = new MessageType(
            "flba4_ip_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(4).named("src_ip"),
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("payload")
        );
        byte[] flba4Bytes = writeMultiGroupRawIpParquet(flba4Schema, rowsPerGroup, 1024, totalRows, (i, g) -> {
            String ip = v4Values.get(i);
            if (ip != null) {
                byte[] ip16 = StringUtils.parseIP(ip).bytes;
                g.add("src_ip", Binary.fromConstantByteArray(Arrays.copyOfRange(ip16, 12, 16)));
            }
            g.add("payload", i + "_" + pad);
        });

        List<Expression> flba4Filters = List.of(
            eq(SRC_IP, "128.0.1.5", DataType.IP),
            eq(SRC_IP, "2001:db8::1", DataType.IP),
            neq(SRC_IP, "192.168.1.5", DataType.IP),
            lt(SRC_IP, "128.0.1.5", DataType.IP),
            lte(SRC_IP, "192.168.0.10", DataType.IP),
            gt(SRC_IP, "192.168.1.5", DataType.IP),
            gte(SRC_IP, "128.0.0.1", DataType.IP),
            lt(SRC_IP, "2001:db8::1", DataType.IP),
            gt(SRC_IP, "2001:db8::1", DataType.IP),
            isNull(SRC_IP),
            isNotNull(SRC_IP),
            not(isNotNull(SRC_IP)),
            in(SRC_IP, DataType.IP, "10.0.0.2", "192.168.1.5"),
            in(SRC_IP, DataType.IP, "128.0.1.5", "2001:db8::1"),
            in(SRC_IP, DataType.IP, "2001:db8::1", "::1"),
            not(in(SRC_IP, DataType.IP, "10.0.0.2", "192.168.1.5")),
            not(in(SRC_IP, DataType.IP, "128.0.1.5", "2001:db8::1")),
            not(in(SRC_IP, DataType.IP, "2001:db8::1")),
            not(eq(SRC_IP, "2001:db8::1", DataType.IP)),
            not(lt(SRC_IP, "2001:db8::1", DataType.IP)),
            not(eq(SRC_IP, "192.168.1.5", DataType.IP)),
            cidrMatch(SRC_IP, "192.168.1.0/24"),
            cidrMatch(SRC_IP, "128.0.1.5"),
            cidrMatch(SRC_IP, "2001:db8::/32"),
            cidrMatch(SRC_IP, "2001:db8::/32", "128.0.1.0/24"),
            not(cidrMatch(SRC_IP, "128.0.0.0/16"))
        );
        for (Expression filter : flba4Filters) {
            List<Long> unpushed = readDeclaredIp(flba4Bytes, filter, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, false);
            List<Long> pushed = readDeclaredIp(flba4Bytes, filter, IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, true);
            assertEquals("Mismatch on FLBA(4) for " + filter, unpushed, pushed);
        }
        assertRawBinaryIpPruning(flba4Bytes, eq(SRC_IP, "128.0.1.5", DataType.IP), List.of(404L), 3, 1, true);
        assertRawBinaryIpPruning(flba4Bytes, isNull(SRC_IP), List.of(0L, 75L, 150L, 225L), 3, 1, false);
        assertRawBinaryIpPruning(
            flba4Bytes,
            cidrMatch(SRC_IP, "192.168.1.0/24"),
            readDeclaredIp(flba4Bytes, cidrMatch(SRC_IP, "192.168.1.0/24"), IP_ONLY_READ_SCHEMA, ErrorPolicy.PERMISSIVE, false),
            3,
            1,
            true
        );
    }

    private void assertRawBinaryIpPruning(
        byte[] parquetBytes,
        Expression filter,
        List<Long> expectedIds,
        long expectedTotalGroups,
        long expectedKeptGroups,
        boolean expectColumnIndexNarrowing
    ) throws IOException {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("src_ip")
        );
        List<Expression> remainder = splitTopLevelAnd(filter);
        FilterPushdownSupport.PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(remainder);
        assertTrue("Expected pushed filter for " + filter, result.hasPushedFilter());
        reader = reader.withPushedFilter(result.pushedFilter());
        remainder = result.remainder();
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(IP_ONLY_READ_SCHEMA))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .readCounters(counters)
            .build();
        List<Long> actualIds = collectIds(
            reader,
            parquetBytes,
            ctx,
            remainder,
            (page, rowIndex) -> ipPageRowToMap(page, IP_ONLY_READ_SCHEMA, rowIndex)
        );
        assertEquals("Matched IDs for " + filter, expectedIds, actualIds);
        ParquetReaderStatus status = counters.snapshot();
        assertEquals("rowGroupsTotal for " + filter, expectedTotalGroups, status.rowGroupsTotal());
        assertEquals("rowGroupsKept for " + filter, expectedKeptGroups, status.rowGroupsKept());
        if (expectColumnIndexNarrowing) {
            assertTrue("Expected ColumnIndex usage for " + filter, status.pageIndexUsed());
            assertTrue(
                "Expected ColumnIndex to narrow rows ("
                    + status.rowsAfterPageIndex()
                    + " < "
                    + status.rowsInKeptRowGroups()
                    + ") for "
                    + filter,
                status.rowsAfterPageIndex() < status.rowsInKeptRowGroups()
            );
        }
    }

    private static byte[] writeMultiGroupRawIpParquet(
        MessageType schema,
        int rowsPerGroup,
        int pageSize,
        int rowCount,
        BiConsumer<Integer, Group> rowPopulator
    ) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withPageSize(pageSize)
                .withPageRowCountLimit(100)
                .withDictionaryEncoding(false)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                rowPopulator.accept(i, g);
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    // ---------------------------------------------------------------------------------------
    // Exact scalar/IN YES pushdown end-to-end differential tests
    // ---------------------------------------------------------------------------------------

    private static StorageObject asyncCapableStorageObject(byte[] data) {
        return new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://async-differential.parquet");
            }

            @Override
            public boolean supportsNativeAsync() {
                return true;
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                try (InputStream stream = newStream(position, length)) {
                    byte[] bytes = stream.readAllBytes();
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(bytes), () -> {}));
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            }
        };
    }

    public void testExactYesMissingColumnAllThreeOpciPaths() throws IOException {
        // File has id, k (Stage-0 non-cast), s_num (Stage-1 cast/warn STRING -> LONG), wide payload
        // (>0.4 ratio for two-phase), and NO missing_col.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("k")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s_num")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("missing_col_schema");

        String widePad = "p".repeat(256);
        int rowCount = 400;
        byte[] bytes = writeMultiGroupRawIpParquet(schema, 200, 4096, rowCount, (i, g) -> {
            boolean alpha = i % 4 == 0;
            g.add("k", alpha ? "alpha" : "beta");
            // Stage-0 rejected rows (k == "beta") hold an unparseable string so STRICT mode proves
            // Stage 0 actually gated Stage 1 before s_num was decoded/cast.
            g.add("s_num", alpha ? Integer.toString(i) : "not-a-number");
            g.add("payload", widePad + "_" + i);
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute kAttr = new ReferenceAttribute(Source.EMPTY, "k", DataType.KEYWORD);
        ReferenceAttribute sNumAttr = new ReferenceAttribute(Source.EMPTY, "s_num", DataType.LONG);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.KEYWORD);
        ReferenceAttribute missingAttr = new ReferenceAttribute(Source.EMPTY, "missing_col", DataType.INTEGER);
        List<Attribute> readSchemaWithSNum = List.of(idAttr, kAttr, sNumAttr, payloadAttr, missingAttr);
        List<Attribute> readSchemaWithoutSNum = List.of(idAttr, kAttr, payloadAttr, missingAttr);

        Expression missingEq = new Equals(Source.EMPTY, missingAttr, new Literal(Source.EMPTY, 1, DataType.INTEGER), null);
        Expression missingIn = new In(
            Source.EMPTY,
            missingAttr,
            List.of(new Literal(Source.EMPTY, 1, DataType.INTEGER), new Literal(Source.EMPTY, 2, DataType.INTEGER))
        );
        Expression kAlpha = eq(kAttr, "alpha", DataType.KEYWORD);
        Expression sNumGt = gt(sNumAttr, 250L, DataType.LONG);

        // Unstaged missing-only (0 physical predicate cols), unstaged two-phase (k physical),
        // and staged single/two-phase (k + s_num physical cast/warn).
        record OpciCase(Expression filter, boolean expectStaged, boolean expectTwoPhaseOnAsync, boolean projectSNum) {}
        List<OpciCase> cases = List.of(
            new OpciCase(missingEq, false, false, true),
            new OpciCase(missingIn, false, false, true),
            new OpciCase(not(missingEq), false, false, true),
            new OpciCase(not(missingIn), false, false, true),
            new OpciCase(and(not(missingEq), kAlpha), false, true, true),
            new OpciCase(and(not(missingEq), and(kAlpha, sNumGt)), true, true, true),
            new OpciCase(and(not(missingIn), and(kAlpha, sNumGt)), true, true, true),
            new OpciCase(and(missingEq, and(kAlpha, sNumGt)), true, true, true),
            new OpciCase(or(missingEq, kAlpha), false, true, true),
            // beta rows match NOT(AND(NULL, FALSE)) = TRUE, so exclude s_num (invalid on beta) from output projection.
            new OpciCase(not(and(missingEq, kAlpha)), false, true, false),
            new OpciCase(not(or(missingEq, kAlpha)), false, true, true)
        );

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        for (OpciCase c : cases) {
            Expression filter = c.filter();
            List<Attribute> readSchema = c.projectSNum() ? readSchemaWithSNum : readSchemaWithoutSNum;
            Set<String> declaredCols = c.projectSNum() ? Set.of("s_num") : Set.of();
            List<Long> expectedIds = expectedIdsFromRows(rowCount, filter);

            // Unpushed oracle: omit s_num from evaluation rows on rejected rows via evalNode over in-memory rows.
            List<Expression> conjuncts = splitTopLevelAnd(filter);
            FilterPushdownSupport.PushdownResult push = support.pushFilters(conjuncts);
            assertTrue("Expected pushed filter for " + filter, push.hasPushedFilter());

            // 1. Single-phase (unstaged or staged depending on predicate columns; nativeAsync=false)
            List<Long> singlePhaseIds = readIdsWithPushResultAndAssertions(
                inMemoryStorageObject(bytes),
                readSchema,
                declaredCols,
                push,
                c.expectStaged(),
                false
            );
            assertEquals("Single-phase mismatch for " + filter, expectedIds, singlePhaseIds);

            // 2. Async storage: two-phase triggers iff at least one physical predicate path exists.
            List<Long> twoPhaseIds = readIdsWithPushResultAndAssertions(
                asyncCapableStorageObject(bytes),
                readSchema,
                declaredCols,
                push,
                c.expectStaged(),
                c.expectTwoPhaseOnAsync()
            );
            assertEquals("Two-phase mismatch for " + filter, singlePhaseIds, twoPhaseIds);
        }
    }

    private static List<Long> expectedIdsFromRows(int rowCount, Expression filter) {
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            boolean alpha = i % 4 == 0;
            Map<String, Object> row = new HashMap<>();
            row.put("id", (long) i);
            row.put("k", new BytesRef(alpha ? "alpha" : "beta"));
            row.put("s_num", alpha ? (long) i : null);
            row.put("missing_col", null);
            if (Boolean.TRUE.equals(evalNode(filter, row))) {
                ids.add((long) i);
            }
        }
        return ids;
    }

    private List<Long> readIdsWithPushResult(
        StorageObject storageObject,
        List<Attribute> readSchema,
        FilterPushdownSupport.PushdownResult push
    ) throws IOException {
        return readIdsWithPushResultAndAssertions(storageObject, readSchema, Set.of(), push, null, null);
    }

    private List<Long> readIdsWithPushResultAndAssertions(
        StorageObject storageObject,
        List<Attribute> readSchema,
        Set<String> declaredTypeColumns,
        FilterPushdownSupport.PushdownResult push,
        @Nullable Boolean expectStaged,
        @Nullable Boolean expectTwoPhase
    ) throws IOException {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            declaredTypeColumns
        );
        if (push.hasPushedFilter()) {
            reader = reader.withPushedFilter(push.pushedFilter());
        }
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(readSchema))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .build();
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(storageObject, ctx)) {
            if (expectStaged != null || expectTwoPhase != null) {
                OptimizedParquetColumnIterator opci = ParquetFormatReader.unwrapOpciForTesting(iter);
                assertNotNull("Expected OptimizedParquetColumnIterator, got " + iter.getClass(), opci);
                if (expectStaged != null) {
                    assertEquals("stagedPredicateEval mismatch", expectStaged.booleanValue(), opci.usesStagedPredicateEvalForTesting());
                }
                if (expectTwoPhase != null) {
                    assertEquals("useTwoPhase mismatch", expectTwoPhase.booleanValue(), opci.usesTwoPhaseForTesting());
                }
            }
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        Map<String, Object> row = readGenericRow(page, readSchema, i);
                        boolean keep = true;
                        for (Expression rem : push.remainder()) {
                            if (Boolean.TRUE.equals(evalNode(rem, row)) == false) {
                                keep = false;
                                break;
                            }
                        }
                        if (keep) {
                            ids.add((Long) row.get("id"));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    public void testMixedNumericAndDoubleSpecialInPreRewriteOracleEndToEnd() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("i")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("l")
            .optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("d")
            .named("mixed_in_oracle_schema");

        int rowCount = 7;
        long[] lVals = { 9007199254740993L, 9007199254740992L, 0L, 1L, 9007199254740993L, 5L, -1L };
        Integer[] iVals = { 0, 1, 2, null, 0, 2, -1 };
        Double[] dVals = { -0.0d, 0.0d, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 20.0d, null };
        byte[] bytes = writeMultiGroupRawIpParquet(schema, 4, 4096, rowCount, (row, g) -> {
            if (iVals[row] != null) {
                g.add("i", iVals[row]);
            }
            if (row != 6) {
                g.add("l", lVals[row]);
            }
            if (dVals[row] != null) {
                g.add("d", dVals[row]);
            }
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute iAttr = new ReferenceAttribute(Source.EMPTY, "i", DataType.INTEGER);
        ReferenceAttribute lAttr = new ReferenceAttribute(Source.EMPTY, "l", DataType.LONG);
        ReferenceAttribute dAttr = new ReferenceAttribute(Source.EMPTY, "d", DataType.DOUBLE);
        List<Attribute> readSchema = List.of(idAttr, iAttr, lAttr, dAttr);
        org.elasticsearch.xpack.esql.planner.Layout layout = new org.elasticsearch.xpack.esql.planner.Layout.Builder().append(
            List.of(idAttr)
        ).append(List.of(iAttr)).append(List.of(lAttr)).append(List.of(dAttr)).build();
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);

        Expression intMixedIn = new In(
            Source.EMPTY,
            iAttr,
            List.of(new Literal(Source.EMPTY, -0.0d, DataType.DOUBLE), new Literal(Source.EMPTY, 2.0d, DataType.DOUBLE))
        );
        Expression longMixedIn = new In(
            Source.EMPTY,
            lAttr,
            List.of(new Literal(Source.EMPTY, 9007199254740992L, DataType.LONG), new Literal(Source.EMPTY, 0.5d, DataType.DOUBLE))
        );
        Expression dblNanIn = new In(Source.EMPTY, dAttr, List.of(new Literal(Source.EMPTY, Double.NaN, DataType.DOUBLE)));
        Expression dblNegZeroIn = new In(Source.EMPTY, dAttr, List.of(new Literal(Source.EMPTY, -0.0d, DataType.DOUBLE)));
        Expression dblPosZeroIn = new In(Source.EMPTY, dAttr, List.of(new Literal(Source.EMPTY, 0.0d, DataType.DOUBLE)));
        Expression dblAllSpecialIn = new In(
            Source.EMPTY,
            dAttr,
            List.of(
                new Literal(Source.EMPTY, Double.NaN, DataType.DOUBLE),
                new Literal(Source.EMPTY, -0.0d, DataType.DOUBLE),
                new Literal(Source.EMPTY, 0.0d, DataType.DOUBLE),
                new Literal(Source.EMPTY, Double.POSITIVE_INFINITY, DataType.DOUBLE),
                new Literal(Source.EMPTY, Double.NEGATIVE_INFINITY, DataType.DOUBLE)
            )
        );

        Expression notIntMixedIn = not(intMixedIn);
        Expression notLongMixedIn = not(longMixedIn);
        List<Expression> filters = List.of(
            intMixedIn,
            notIntMixedIn,
            longMixedIn,
            notLongMixedIn,
            dblNanIn,
            not(dblNanIn),
            dblNegZeroIn,
            dblPosZeroIn,
            dblAllSpecialIn,
            not(dblAllSpecialIn)
        );

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        for (Expression filter : filters) {
            // Oracle: unpushed scan + real ES|QL EvalMapper on the pre-rewrite expression.
            List<Long> expectedIds = readWithEvalMapper(bytes, readSchema, null, List.of(filter), layout, driverContext);

            FilterPushdownSupport.PushdownResult push = support.pushFilters(List.of(filter));
            if (filter == intMixedIn || filter == notIntMixedIn || filter == longMixedIn || filter == notLongMixedIn) {
                assertFalse("Unsafe mixed IN must stay unpushed: " + filter, push.hasPushedFilter());
            } else {
                assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
                assertTrue("Same-type DOUBLE IN must drop FilterExec: " + filter, push.remainder().isEmpty());
            }
            List<Long> actualIds = readWithEvalMapper(bytes, readSchema, push.pushedFilter(), push.remainder(), layout, driverContext);
            assertEquals("End-to-end EvalMapper parity mismatch for " + filter, expectedIds, actualIds);
        }

        // Pin exact expected IDs for the two mixed-numeric IN bugs:
        assertEquals(List.of(2L, 5L), readWithEvalMapper(bytes, readSchema, null, List.of(intMixedIn), layout, driverContext));
        assertEquals(List.of(0L, 1L, 4L), readWithEvalMapper(bytes, readSchema, null, List.of(longMixedIn), layout, driverContext));
        assertEquals(List.of(2L), readWithEvalMapper(bytes, readSchema, null, List.of(dblNanIn), layout, driverContext));
        assertEquals(List.of(0L), readWithEvalMapper(bytes, readSchema, null, List.of(dblNegZeroIn), layout, driverContext));
        assertEquals(List.of(1L), readWithEvalMapper(bytes, readSchema, null, List.of(dblPosZeroIn), layout, driverContext));
    }

    private List<Long> readWithEvalMapper(
        byte[] bytes,
        List<Attribute> readSchema,
        @Nullable Object pushedFilter,
        List<Expression> remainder,
        org.elasticsearch.xpack.esql.planner.Layout layout,
        DriverContext driverContext
    ) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true);
        if (pushedFilter != null) {
            reader = reader.withPushedFilter(pushedFilter);
        }
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(readSchema))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .build();
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(bytes), ctx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    boolean[] keep = new boolean[page.getPositionCount()];
                    Arrays.fill(keep, true);
                    for (Expression rem : remainder) {
                        try (
                            var evaluator = EvalMapper.toEvaluator(FoldContext.small(), rem, layout).get(driverContext);
                            Block res = evaluator.eval(page)
                        ) {
                            BooleanBlock bb = (BooleanBlock) res;
                            for (int r = 0; r < keep.length; r++) {
                                keep[r] &= bb.isNull(r) == false && bb.getBoolean(bb.getFirstValueIndex(r));
                            }
                        }
                    }
                    LongBlock idBlock = (LongBlock) page.getBlock(0);
                    for (int r = 0; r < keep.length; r++) {
                        if (keep[r]) {
                            ids.add(idBlock.getLong(r));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    public void testExactYesIntegratedRenameAndUnionByName() throws Exception {
        // File 1: id, phys_k, phys_num (INT32 -> widened to LONG), missing phys_missing.
        MessageType f1Schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("phys_k")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("phys_num")
            .named("ubn_f1");
        byte[] f1Bytes = writeMultiGroupRawIpParquet(f1Schema, 10, 4096, 12, (i, g) -> {
            g.add("phys_k", i % 2 == 0 ? "alpha" : "beta");
            g.add("phys_num", i * 5);
        });

        // File 2: id, phys_k, phys_num (INT64), phys_missing (INT32) present.
        MessageType f2Schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("phys_k")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("phys_num")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("phys_missing")
            .named("ubn_f2");
        byte[] f2Bytes = writeMultiGroupRawIpParquet(f2Schema, 10, 4096, 12, (i, g) -> {
            g.add("phys_k", i % 2 == 0 ? "alpha" : "beta");
            g.add("phys_num", 100L + i * 5L);
            if (i % 3 != 0) {
                g.add("phys_missing", i % 2 == 0 ? 1 : 2);
            }
        });

        // File 3: id, phys_k, phys_num (BINARY -> KEYWORD fallback when widened), phys_missing (INT32).
        MessageType f3Schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("phys_k")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("phys_num")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("phys_missing")
            .named("ubn_f3");
        byte[] f3Bytes = writeMultiGroupRawIpParquet(f3Schema, 10, 4096, 12, (i, g) -> {
            g.add("phys_k", i % 2 == 0 ? "alpha" : "beta");
            g.add("phys_num", Integer.toString(200 + i));
            g.add("phys_missing", 2);
        });

        StoragePath p1 = StoragePath.of("memory://ubn/f1.parquet");
        StoragePath p2 = StoragePath.of("memory://ubn/f2.parquet");
        StoragePath p3 = StoragePath.of("memory://ubn/f3.parquet");

        // Sub-case A: UBN over f1 (INT32->LONG cast, missing phys_missing) + f2 (INT64, present phys_missing)
        // with logical->physical renames across all three predicate columns.
        Map<String, String> renames = Map.of("logical_k", "phys_k", "logical_num", "phys_num", "logical_missing", "phys_missing");
        Map<String, String> physToLogical = PhysicalNames.inverse(renames);

        runIntegratedRenameAndUbnCheck(
            Map.of(p1, f1Bytes, p2, f2Bytes),
            renames,
            physToLogical,
            DataType.LONG,
            (idAttr, kAttr, numAttr, missingAttr) -> List.of(
                eq((ReferenceAttribute) kAttr, "alpha", DataType.KEYWORD),
                not(new Equals(Source.EMPTY, missingAttr, new Literal(Source.EMPTY, 1, DataType.INTEGER), null)),
                new GreaterThanOrEqual(Source.EMPTY, numAttr, new Literal(Source.EMPTY, 10L, DataType.LONG), null)
            )
        );

        // Sub-case B: UBN including f3 (INT32/INT64 widened to KEYWORD via CastType.KEYWORD):
        // logical_num conjunct is dropped on cast files -> adapted.isEmpty() when paired with YES
        // missing-column conjunct, exercising readerForMapping's yesConjuncts preservation path!
        runIntegratedRenameAndUbnCheck(
            Map.of(p1, f1Bytes, p2, f2Bytes, p3, f3Bytes),
            renames,
            physToLogical,
            DataType.KEYWORD,
            (idAttr, kAttr, numAttr, missingAttr) -> List.of(
                not(new Equals(Source.EMPTY, missingAttr, new Literal(Source.EMPTY, 1, DataType.INTEGER), null)),
                eq((ReferenceAttribute) numAttr, "202", DataType.KEYWORD)
            )
        );
    }

    @FunctionalInterface
    private interface FilterBuilder {
        List<Expression> build(Attribute idAttr, Attribute kAttr, Attribute numAttr, Attribute missingAttr);
    }

    private void runIntegratedRenameAndUbnCheck(
        Map<StoragePath, byte[]> files,
        Map<String, String> renames,
        Map<String, String> physToLogical,
        DataType expectedNumType,
        FilterBuilder filterBuilder
    ) throws Exception {
        StorageProvider provider = new StorageProvider() {
            @Override
            public StorageObject newObject(StoragePath path) {
                return inMemoryStorageObject(files.get(path));
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                return newObject(path);
            }

            @Override
            public org.elasticsearch.xpack.esql.datasources.StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                return null;
            }

            @Override
            public boolean exists(StoragePath path) {
                return files.containsKey(path);
            }

            @Override
            public List<String> supportedSchemes() {
                return List.of("memory");
            }

            @Override
            public void close() {}
        };

        ParquetFormatReader baseReader = new ParquetFormatReader(blockFactory, true);
        Map<StoragePath, SourceMetadata> logicalMeta = new LinkedHashMap<>();
        for (Map.Entry<StoragePath, byte[]> e : files.entrySet()) {
            SourceMetadata physMeta = baseReader.metadata(inMemoryStorageObject(e.getValue()));
            List<DatasetField> logicalFields = physMeta.schema()
                .stream()
                .map(f -> DatasetField.value(physToLogical.getOrDefault(f.name(), f.name()), f.dataType(), f.nullable()))
                .toList();
            logicalMeta.put(e.getKey(), new SimpleSourceMetadata(logicalFields, "parquet", e.getKey().toString()));
        }

        SchemaReconciliation.Result reconciled = SchemaReconciliation.reconcileUnionByName(logicalMeta, w -> {});
        List<Attribute> attrs = reconciled.unifiedSchema()
            .attributes()
            .stream()
            .map(f -> (Attribute) new ReferenceAttribute(Source.EMPTY, f.name(), f.dataType()))
            .toList();
        Attribute idAttr = attrs.stream().filter(a -> a.name().equals("id")).findFirst().orElseThrow();
        Attribute kAttr = attrs.stream().filter(a -> a.name().equals("logical_k")).findFirst().orElseThrow();
        Attribute numAttr = attrs.stream().filter(a -> a.name().equals("logical_num")).findFirst().orElseThrow();
        Attribute missingAttr = attrs.stream().filter(a -> a.name().equals("logical_missing")).findFirst().orElseThrow();
        assertEquals(expectedNumType, numAttr.dataType());

        List<Expression> logicalFilter = filterBuilder.build(idAttr, kAttr, numAttr, missingAttr);
        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        List<Expression> physicalFilter = PhysicalNames.translateExpressionNames(logicalFilter, renames);
        FilterPushdownSupport.PushdownResult push = support.pushFilters(physicalFilter);
        assertTrue(push.hasPushedFilter());
        assertTrue("All conjuncts should push as YES", push.remainder().isEmpty());

        // Plan-level widened cast conjuncts must stay in FilterExec; non-cast YES conjuncts are omitted.
        Set<String> castCols = new java.util.HashSet<>();
        for (SourceMetadata sm : logicalMeta.values()) {
            for (DatasetField f : sm.schema()) {
                DataType unifiedType = reconciled.unifiedSchema()
                    .attributes()
                    .stream()
                    .filter(u -> u.name().equals(f.name()))
                    .findFirst()
                    .orElseThrow()
                    .dataType();
                if (f.dataType() != unifiedType) {
                    castCols.add(f.name());
                }
            }
        }
        List<Expression> retainedCastConjuncts = logicalFilter.stream()
            .filter(e -> e.references().stream().anyMatch(r -> castCols.contains(r.name())))
            .toList();

        List<FileSplit> splits = new ArrayList<>();
        for (Map.Entry<StoragePath, byte[]> e : files.entrySet()) {
            SchemaReconciliation.FileSchemaInfo info = reconciled.perFileInfo().get(e.getKey());
            splits.add(
                FileSplit.withReadSchema(
                    "parquet",
                    e.getKey(),
                    0,
                    e.getValue().length,
                    "parquet",
                    Map.of(),
                    Map.of(),
                    info.mapping(),
                    info.fileSchema().attributes()
                )
            );
        }

        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
        org.elasticsearch.xpack.esql.planner.Layout layout = new org.elasticsearch.xpack.esql.planner.Layout.Builder().append(attrs)
            .build();

        // 1. Pushed path through AsyncExternalSourceOperatorFactory + retained castConjuncts.
        List<String> pushedRows = readFactoryRows(
            provider,
            baseReader.withPushedFilter(push.pushedFilter()),
            attrs,
            renames,
            logicalFilter,
            support,
            splits,
            retainedCastConjuncts,
            layout,
            driverContext
        );

        // 2. Unpushed oracle through AsyncExternalSourceOperatorFactory + full logicalFilter via EvalMapper.
        List<String> expectedRows = readFactoryRows(
            provider,
            baseReader,
            attrs,
            renames,
            null,
            null,
            splits,
            logicalFilter,
            layout,
            driverContext
        );

        assertEquals("Integrated rename + UBN YES pushdown mismatch", expectedRows, pushedRows);
    }

    private List<String> readFactoryRows(
        StorageProvider provider,
        FormatReader reader,
        List<Attribute> attrs,
        Map<String, String> renames,
        @Nullable List<Expression> pushedExprs,
        @Nullable FilterPushdownSupport support,
        List<FileSplit> splits,
        List<Expression> postFilterExprs,
        org.elasticsearch.xpack.esql.planner.Layout layout,
        DriverContext driverContext
    ) throws Exception {
        AsyncExternalSourceOperatorFactory.Builder builder = AsyncExternalSourceOperatorFactory.builder(
            provider,
            reader,
            StoragePath.of("memory://ubn/*.parquet"),
            attrs,
            READ_BATCH_SIZE,
            4,
            Runnable::run
        ).renames(renames).sliceQueue(new ExternalSliceQueue(new ArrayList<>(splits))).errorPolicy(ErrorPolicy.STRICT);
        if (pushedExprs != null && support != null) {
            builder.pushedExpressions(pushedExprs).pushdownSupport(support);
        }
        AsyncExternalSourceOperatorFactory factory = builder.build();
        List<String> out = new ArrayList<>();
        try (SourceOperator operator = factory.get(driverContext)) {
            while (operator.isFinished() == false) {
                Page page = operator.getOutput();
                if (page == null) {
                    continue;
                }
                try {
                    boolean[] keep = new boolean[page.getPositionCount()];
                    Arrays.fill(keep, true);
                    for (Expression expr : postFilterExprs) {
                        try (
                            var evaluator = EvalMapper.toEvaluator(FoldContext.small(), expr, layout).get(driverContext);
                            Block res = evaluator.eval(page)
                        ) {
                            BooleanBlock bb = (BooleanBlock) res;
                            for (int r = 0; r < keep.length; r++) {
                                keep[r] &= bb.isNull(r) == false && bb.getBoolean(bb.getFirstValueIndex(r));
                            }
                        }
                    }
                    for (int r = 0; r < keep.length; r++) {
                        if (keep[r]) {
                            Map<String, Object> row = readGenericRow(page, attrs, r);
                            out.add(
                                row.get("id") + ":" + row.get("logical_k") + ":" + row.get("logical_num") + ":" + row.get("logical_missing")
                            );
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        Collections.sort(out);
        return out;
    }

    private static Map<String, Object> readGenericRow(Page page, List<Attribute> readSchema, int rowIndex) {
        Map<String, Object> row = new HashMap<>();
        for (int c = 0; c < readSchema.size(); c++) {
            Block b = page.getBlock(c);
            if (b.isNull(rowIndex)) {
                row.put(readSchema.get(c).name(), null);
                continue;
            }
            DataType dt = readSchema.get(c).dataType();
            Object v = switch (dt) {
                case INTEGER -> ((IntBlock) b).getInt(rowIndex);
                case LONG, DATETIME, DATE_NANOS -> ((LongBlock) b).getLong(rowIndex);
                case DOUBLE -> ((DoubleBlock) b).getDouble(rowIndex);
                case BOOLEAN -> ((BooleanBlock) b).getBoolean(rowIndex);
                case KEYWORD -> {
                    BytesRef scratch = new BytesRef();
                    ((BytesRefBlock) b).getBytesRef(rowIndex, scratch);
                    yield scratch;
                }
                default -> throw new AssertionError("Unsupported test type: " + dt);
            };
            row.put(readSchema.get(c).name(), v);
        }
        return row;
    }

    public void testPushdownLiteralConversionExactnessEndToEnd() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("i")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("dt")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("dn")
            .optional(PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("b")
            .named("literal_conv_schema");

        byte[] bytes = writeMultiGroupRawIpParquet(schema, 50, 4096, 100, (i, g) -> {
            if (i % 7 != 0) {
                g.add("i", i % 15);
            }
            if (i % 11 != 0) {
                g.add("dt", 1_700_000_000_000L + (i % 10));
            }
            if (i % 9 != 0) {
                g.add("dn", 1_700_000_000_000_000_000L + (i % 5) * 1_000_000L + (i % 3));
            }
            if (i % 5 != 0) {
                g.add("b", i % 2 == 0);
            }
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute iAttr = new ReferenceAttribute(Source.EMPTY, "i", DataType.INTEGER);
        ReferenceAttribute dtAttr = new ReferenceAttribute(Source.EMPTY, "dt", DataType.DATETIME);
        ReferenceAttribute dnAttr = new ReferenceAttribute(Source.EMPTY, "dn", DataType.DATE_NANOS);
        ReferenceAttribute bAttr = new ReferenceAttribute(Source.EMPTY, "b", DataType.BOOLEAN);
        List<Attribute> readSchema = List.of(idAttr, iAttr, dtAttr, dnAttr, bAttr);

        // Pre-rewrite expressions -> pushFilters rewrites mixed literals into YES exact bounds/contradictions
        List<Expression> filters = List.of(
            new LessThan(Source.EMPTY, iAttr, new Literal(Source.EMPTY, 5.5d, DataType.DOUBLE), null),
            new GreaterThan(Source.EMPTY, iAttr, new Literal(Source.EMPTY, 3_000_000_000L, DataType.LONG), null),
            new Equals(Source.EMPTY, iAttr, new Literal(Source.EMPTY, 3_000_000_000L, DataType.LONG), null),
            new Not(Source.EMPTY, new Equals(Source.EMPTY, iAttr, new Literal(Source.EMPTY, 3_000_000_000L, DataType.LONG), null)),
            new Equals(Source.EMPTY, dtAttr, new Literal(Source.EMPTY, 1_700_000_000_002_000_123L, DataType.DATE_NANOS), null),
            new LessThan(Source.EMPTY, dtAttr, new Literal(Source.EMPTY, 1_700_000_000_002_000_123L, DataType.DATE_NANOS), null),
            new Equals(Source.EMPTY, dnAttr, new Literal(Source.EMPTY, 1_700_000_000_001_000_001L, DataType.DATE_NANOS), null),
            new LessThan(Source.EMPTY, dnAttr, new Literal(Source.EMPTY, 1_700_000_000_002_000_000L, DataType.DATE_NANOS), null),
            new Equals(Source.EMPTY, bAttr, new Literal(Source.EMPTY, Boolean.TRUE, DataType.BOOLEAN), null),
            new Not(Source.EMPTY, new Equals(Source.EMPTY, bAttr, new Literal(Source.EMPTY, Boolean.TRUE, DataType.BOOLEAN), null))
        );

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        for (int fIdx = 0; fIdx < filters.size(); fIdx++) {
            Expression filter = filters.get(fIdx);
            FilterPushdownSupport.PushdownResult push = support.pushFilters(List.of(filter));
            assertTrue("Expected empty remainder for YES filter " + filter, push.remainder().isEmpty());
            List<Long> pushedIds = readIdsWithPushResult(inMemoryStorageObject(bytes), readSchema, push);

            List<Long> expectedIds = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Integer iVal = (i % 7 != 0) ? (i % 15) : null;
                Long dtVal = (i % 11 != 0) ? (1_700_000_000_000L + (i % 10)) : null;
                Long dnVal = (i % 9 != 0) ? (1_700_000_000_000_000_000L + (i % 5) * 1_000_000L + (i % 3)) : null;
                Boolean bVal = (i % 5 != 0) ? (i % 2 == 0) : null;
                boolean match = switch (fIdx) {
                    case 0 -> iVal != null && iVal < 5.5d;
                    case 1, 2, 4 -> false;
                    case 3 -> iVal != null;
                    case 5 -> dtVal != null && dtVal <= 1_700_000_000_002L;
                    case 6 -> dnVal != null && dnVal == 1_700_000_000_001_000_001L;
                    case 7 -> dnVal != null && dnVal < 1_700_000_000_002_000_000L;
                    case 8 -> Boolean.TRUE.equals(bVal);
                    case 9 -> Boolean.FALSE.equals(bVal);
                    default -> throw new AssertionError();
                };
                if (match) {
                    expectedIds.add((long) i);
                }
            }
            assertEquals("Pushed vs exact oracle mismatch for " + filter, expectedIds, pushedIds);
        }
    }

    public void testExactYesParquetPhysicalTypeVariants() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(8, true))
            .named("i8")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(16, true))
            .named("i16")
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("i32")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("i64")
            .optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .named("dbl")
            .optional(PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("flag")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts_ms")
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts_ns")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("kw")
            .named("physical_variants_schema");

        byte[] bytes = writeMultiGroupRawIpParquet(schema, 60, 4096, 120, (i, g) -> {
            if (i % 10 != 0) {
                g.add("i8", (i % 50) - 25);
                g.add("i16", (i % 200) - 100);
                g.add("i32", i * 10);
                g.add("i64", i * 1000L);
                g.add("dbl", i * 0.5d);
                g.add("flag", i % 2 == 0);
                g.add("ts_ms", 1_700_000_000_000L + i * 100L);
                g.add("ts_ns", 1_700_000_000_000_000_000L + i * 1000L + (i % 3));
                g.add("kw", "v_" + (i % 7));
            }
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute i8 = new ReferenceAttribute(Source.EMPTY, "i8", DataType.INTEGER);
        ReferenceAttribute i16 = new ReferenceAttribute(Source.EMPTY, "i16", DataType.INTEGER);
        ReferenceAttribute i32 = new ReferenceAttribute(Source.EMPTY, "i32", DataType.INTEGER);
        ReferenceAttribute i64 = new ReferenceAttribute(Source.EMPTY, "i64", DataType.LONG);
        ReferenceAttribute dbl = new ReferenceAttribute(Source.EMPTY, "dbl", DataType.DOUBLE);
        ReferenceAttribute flag = new ReferenceAttribute(Source.EMPTY, "flag", DataType.BOOLEAN);
        ReferenceAttribute tsMs = new ReferenceAttribute(Source.EMPTY, "ts_ms", DataType.DATETIME);
        ReferenceAttribute tsNs = new ReferenceAttribute(Source.EMPTY, "ts_ns", DataType.DATE_NANOS);
        ReferenceAttribute kw = new ReferenceAttribute(Source.EMPTY, "kw", DataType.KEYWORD);
        List<Attribute> readSchema = List.of(idAttr, i8, i16, i32, i64, dbl, flag, tsMs, tsNs, kw);

        List<Expression> yesFilters = List.of(
            new Equals(Source.EMPTY, i8, new Literal(Source.EMPTY, -5, DataType.INTEGER), null),
            new Not(Source.EMPTY, new Equals(Source.EMPTY, i16, new Literal(Source.EMPTY, 10, DataType.INTEGER), null)),
            new In(
                Source.EMPTY,
                i32,
                List.of(new Literal(Source.EMPTY, 100, DataType.INTEGER), new Literal(Source.EMPTY, 200, DataType.INTEGER))
            ),
            new GreaterThanOrEqual(Source.EMPTY, i64, new Literal(Source.EMPTY, 50_000L, DataType.LONG), null),
            new LessThan(Source.EMPTY, dbl, new Literal(Source.EMPTY, 15.5d, DataType.DOUBLE), null),
            new Equals(Source.EMPTY, flag, new Literal(Source.EMPTY, Boolean.FALSE, DataType.BOOLEAN), null),
            new GreaterThan(Source.EMPTY, tsMs, new Literal(Source.EMPTY, 1_700_000_005_000L, DataType.DATETIME), null),
            new Equals(Source.EMPTY, tsNs, new Literal(Source.EMPTY, 1_700_000_000_000_005_002L, DataType.DATE_NANOS), null),
            new Not(
                Source.EMPTY,
                new In(
                    Source.EMPTY,
                    kw,
                    List.of(
                        new Literal(Source.EMPTY, new BytesRef("v_0"), DataType.KEYWORD),
                        new Literal(Source.EMPTY, new BytesRef("v_3"), DataType.KEYWORD)
                    )
                )
            )
        );

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        for (Expression expr : yesFilters) {
            assertEquals("Expected YES for " + expr, FilterPushdownSupport.Pushability.YES, support.canPush(expr));
            FilterPushdownSupport.PushdownResult push = support.pushFilters(List.of(expr));
            assertTrue("Expected empty remainder for YES expression " + expr, push.remainder().isEmpty());
            List<Long> pushedIds = readIdsWithPushResult(inMemoryStorageObject(bytes), readSchema, push);
            List<Long> unpushedIds = readIdsWithPushResult(
                inMemoryStorageObject(bytes),
                readSchema,
                new FilterPushdownSupport.PushdownResult(null, List.of(expr))
            );
            assertEquals("Physical variant mismatch for " + expr, unpushedIds, pushedIds);
        }
    }

    public void testExactYesUnprojectedPredicateColumnAndLateRowGroupLimit() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("unprojected_schema");

        // Matching rows sit ONLY in the 3rd row group (ids 200..209)
        byte[] bytes = writeMultiGroupRawIpParquet(
            schema,
            100,
            4096,
            300,
            (i, g) -> { g.add("tag", (i >= 200 && i < 210) ? "target" : "other"); }
        );

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute tagAttr = new ReferenceAttribute(Source.EMPTY, "tag", DataType.KEYWORD);
        Expression filter = eq(tagAttr, "target", DataType.KEYWORD);

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        FilterPushdownSupport.PushdownResult push = support.pushFilters(List.of(filter));
        assertTrue(push.remainder().isEmpty());

        // Read ONLY id (tag is unprojected!) — reader must decode tag internally to enforce YES filter
        List<Attribute> tableSchema = List.of(idAttr, tagAttr);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(push.pushedFilter());
        FormatReadContext fullCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(tableSchema))
            .projectedColumns(List.of("id"))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .build();
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(bytes), fullCtx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        ids.add(((LongBlock) page.getBlock(0)).getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(List.of(200L, 201L, 202L, 203L, 204L, 205L, 206L, 207L, 208L, 209L), ids);

        // With LIMIT 5 + small batch size, late row group still yields the first 5 matching rows
        FormatReadContext ctx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(tableSchema))
            .projectedColumns(List.of("id"))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(3)
            .build();
        List<Long> firstFive = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(bytes), ctx)) {
            while (iter.hasNext() && firstFive.size() < 5) {
                Page page = iter.next();
                try {
                    for (int i = 0; i < page.getPositionCount() && firstFive.size() < 5; i++) {
                        firstFive.add(((LongBlock) page.getBlock(0)).getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(List.of(200L, 201L, 202L, 203L, 204L), firstFive);
    }

    /**
     * Regression pin for narrowed {@code readSchema} (e.g. {@link ParquetPreWarmReleaseTests}):
     * when {@code FormatReadContext#readSchema()} lists only projected columns and omits a
     * physical predicate column that exists in the Parquet file, {@code buildProjectedAttributes}
     * must still resolve it from the file schema so {@code missingColumnMask} does not mistake
     * an unprojected physical column for a missing column (yielding 0 rows) and the reader still
     * enforces it.
     */
    public void testExactYesUnprojectedPredicateColumnWithNarrowReadSchema() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .named("narrow_schema");

        // Rows 200..209 have tag="target"; rows 210..219 have tag="other" (both satisfy id >= 205).
        byte[] bytes = writeMultiGroupRawIpParquet(
            schema,
            100,
            4096,
            300,
            (i, g) -> { g.add("tag", (i >= 200 && i < 210) ? "target" : "other"); }
        );

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute tagAttr = new ReferenceAttribute(Source.EMPTY, "tag", DataType.KEYWORD);
        Expression filter = and(
            new GreaterThanOrEqual(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 205L, DataType.LONG), null),
            eq(tagAttr, "target", DataType.KEYWORD)
        );

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        FilterPushdownSupport.PushdownResult push = support.pushFilters(List.of(filter));
        assertTrue(push.remainder().isEmpty());

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(push.pushedFilter());
        // Narrow readSchema lists only [id], omitting physical column [tag].
        FormatReadContext narrowCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(List.of(idAttr)))
            .projectedColumns(List.of("id"))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .build();
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(bytes), narrowCtx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        ids.add(((LongBlock) page.getBlock(0)).getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(List.of(205L, 206L, 207L, 208L, 209L), ids);
    }

    /**
     * Regression pin for narrow {@code readSchema} + widened predicate type (t39 P2 #1):
     * physical {@code INT32 x} with a {@code LONG} predicate {@code x >= 2147483648L} and narrow
     * {@code readSchema = [id]}. Falling back to physical {@code INTEGER} decodes {@code x} into
     * an {@code IntBlock} where {@code literal.intValue()} wraps {@code 2147483648L} to
     * {@code Integer.MIN_VALUE} and admits every row; preserving the predicate's {@code LONG}
     * type decodes {@code x} into a {@code LongBlock} and matches 0 rows.
     */
    public void testExactYesWidenedLongPredicateOnNarrowInt32ColumnWithNarrowReadSchema() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("x")
            .named("narrow_widened_schema");

        byte[] bytes = writeMultiGroupRawIpParquet(schema, 5, 4096, 5, (i, g) -> { g.add("x", i); });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute xLongAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();

        Expression geWrap = new GreaterThanOrEqual(Source.EMPTY, xLongAttr, new Literal(Source.EMPTY, 2147483648L, DataType.LONG), null);
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(geWrap));
        FilterPushdownSupport.PushdownResult gePush = support.pushFilters(List.of(geWrap));
        assertTrue(gePush.remainder().isEmpty());

        FormatReadContext narrowCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(List.of(idAttr)))
            .projectedColumns(List.of("id"))
            .errorPolicy(ErrorPolicy.STRICT)
            .informationalWarningSink(w -> {})
            .batchSize(READ_BATCH_SIZE)
            .build();

        ParquetFormatReader geReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(gePush.pushedFilter());
        assertEquals(List.of(), readLongColumn(geReader, bytes, narrowCtx));

        Expression ltWrap = new LessThan(Source.EMPTY, xLongAttr, new Literal(Source.EMPTY, 2147483648L, DataType.LONG), null);
        FilterPushdownSupport.PushdownResult ltPush = support.pushFilters(List.of(ltWrap));
        ParquetFormatReader ltReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(ltPush.pushedFilter());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L), readLongColumn(ltReader, bytes, narrowCtx));
    }

    /**
     * Regression pin for narrow {@code readSchema} + literal-top-level vs STRUCT dotted collision
     * (t39 P2 #2): literal top-level {@code LONG a.b} must always take precedence over
     * {@code STRUCT a { KEYWORD b }} regardless of footer field order.
     */
    public void testExactYesLiteralTopLevelWinsOverStructCollisionWithNarrowReadSchema() throws IOException {
        for (boolean structFirst : new boolean[] { false, true }) {
            MessageType schema = structFirst
                ? Types.buildMessage()
                    .required(PrimitiveType.PrimitiveTypeName.INT64)
                    .named("id")
                    .requiredGroup()
                    .required(PrimitiveType.PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("b")
                    .named("a")
                    .required(PrimitiveType.PrimitiveTypeName.INT64)
                    .named("a.b")
                    .named("collision_schema_true")
                : Types.buildMessage()
                    .required(PrimitiveType.PrimitiveTypeName.INT64)
                    .named("id")
                    .required(PrimitiveType.PrimitiveTypeName.INT64)
                    .named("a.b")
                    .requiredGroup()
                    .required(PrimitiveType.PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("b")
                    .named("a")
                    .named("collision_schema_false");

            byte[] bytes = writeMultiGroupRawIpParquet(schema, 4, 4096, 4, (i, g) -> {
                g.add("a.b", 100L + i);
                g.addGroup("a").add("b", "k" + i);
            });

            ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
            ReferenceAttribute abLongAttr = new ReferenceAttribute(Source.EMPTY, "a.b", DataType.LONG);
            ReferenceAttribute abKeywordAttr = new ReferenceAttribute(Source.EMPTY, "a.b", DataType.KEYWORD);
            ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();

            FormatReadContext narrowCtx = FormatReadContext.builder()
                .readSchema(ExternalSchema.fieldsOf(List.of(idAttr)))
                .projectedColumns(List.of("id"))
                .errorPolicy(ErrorPolicy.STRICT)
                .informationalWarningSink(w -> {})
                .batchSize(READ_BATCH_SIZE)
                .build();

            Expression matchTopLevel = eq(abLongAttr, 102L, DataType.LONG);
            FilterPushdownSupport.PushdownResult longPush = support.pushFilters(List.of(matchTopLevel));
            assertTrue(longPush.remainder().isEmpty());
            ParquetFormatReader longReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(longPush.pushedFilter());
            assertEquals("structFirst=" + structFirst, List.of(2L), readLongColumn(longReader, bytes, narrowCtx));

            // Keyword predicate against winning top-level LONG a.b must null-fill via validatePlannerTypesAgainstFile,
            // never falling through to STRUCT a.b.
            Expression mismatchStruct = eq(abKeywordAttr, "k2", DataType.KEYWORD);
            FilterPushdownSupport.PushdownResult kwPush = support.pushFilters(List.of(mismatchStruct));
            assertTrue(kwPush.remainder().isEmpty());
            ParquetFormatReader kwReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(kwPush.pushedFilter());
            assertEquals("structFirst=" + structFirst, List.of(), readLongColumn(kwReader, bytes, narrowCtx));
        }
    }

    /**
     * Regression pin for Libra 4983190475: {@code ParquetFormatReader#metadata} stamps
     * {@code LIST}-backed columns in {@code sourceMetadata}, {@link ParquetFilterPushdownSupport}
     * keeps single-value predicates on those columns at {@link FilterPushdownSupport.Pushability#RECHECK},
     * and {@link ParquetPushedExpressions} preserves multivalued rows so {@code FilterExec} emits
     * the standard ES|QL multi-value warning while still evaluating non-MV companion conjuncts.
     */
    public void testListColumnScalarPredicateKeepsMultivaluedRowsForRecheck() throws IOException {
        MessageType mvSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .repeatedGroup()
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("element")
            .named("list")
            .named("v")
            .optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .repeatedGroup()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("element")
            .named("list")
            .named("tags")
            .named("mv_warning_schema");

        byte[] bytes = writeMvParquet(mvSchema);
        ParquetFormatReader baseReader = new ParquetFormatReader(blockFactory, true);
        SourceMetadata metadata = baseReader.metadata(inMemoryStorageObject(bytes));
        Set<String> mvCols = SourceStatisticsSerializer.multivaluedColumnNames(metadata.sourceMetadata());
        assertEquals(Set.of("v", "tags"), mvCols);

        ReferenceAttribute tagsAttr = attr("tags", DataType.KEYWORD);
        Expression eqTags = eq(tagsAttr, "Manager", DataType.KEYWORD);
        FilterPushdownSupport support = baseReader.filterPushdownSupport().withMultivaluedColumns(mvCols);
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(eqTags));
        FilterPushdownSupport.PushdownResult push = support.pushFilters(List.of(eqTags));
        assertEquals(List.of(eqTags), push.remainder());

        ParquetFormatReader reader = baseReader.withPushedFilter(push.pushedFilter());
        Set<Long> actualIds = new TreeSet<>();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(bytes), FormatReadContext.of(null, READ_BATCH_SIZE))) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    LongBlock idBlock = (LongBlock) page.getBlock(0);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        actualIds.add(idBlock.getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        // Row 1 (tags=["Architect","Senior X"]) must NOT be dropped inside the reader so FilterExec
        // observes getValueCount(1) == 2 and emits "single-value function encountered multi-value".
        assertTrue("Multivalued row 1 must reach FilterExec", actualIds.contains(1L));
        assertEquals(Set.of(0L, 1L, 2L, 3L), actualIds);
    }

    /**
     * Regression pin for colliding literal top-level {@code ["a.b"]} and nested {@code ["a", "b"]}
     * leaves in {@link OptimizedParquetColumnIterator}: projection-only page skipping and
     * {@code allProjectionPagesPresent} must resolve each column's {@code OffsetIndex} by
     * {@code ColumnPath} rather than dot-string fallback.
     */
    public void testCollidingProjectionOffsetIndexesUseExactColumnPath() throws IOException {
        for (boolean structFirst : new boolean[] { false, true }) {
            MessageType schema = structFirst
                ? Types.buildMessage()
                    .required(PrimitiveType.PrimitiveTypeName.INT64)
                    .named("id")
                    .requiredGroup()
                    .required(PrimitiveType.PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("b")
                    .named("a")
                    .required(PrimitiveType.PrimitiveTypeName.INT64)
                    .named("a.b")
                    .named("colliding_proj_true")
                : Types.buildMessage()
                    .required(PrimitiveType.PrimitiveTypeName.INT64)
                    .named("id")
                    .required(PrimitiveType.PrimitiveTypeName.INT64)
                    .named("a.b")
                    .requiredGroup()
                    .required(PrimitiveType.PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("b")
                    .named("a")
                    .named("colliding_proj_false");

            // 400 rows in 1 row group with pageRowCountLimit=100 -> 4+ data pages per column and
            // distinct OffsetIndex layouts between literal ["a.b"] (INT64) and nested ["a", "b"] (STRING).
            byte[] bytes = writeMultiGroupRawIpParquet(schema, 400, 128, 400, (i, g) -> {
                g.add("a.b", 10_000L + i);
                g.addGroup("a").add("b", "nested-value-" + i + "-" + "x".repeat(i % 24));
            });

            // Verify both colliding columns have OffsetIndex references in the footer.
            try (
                ParquetFileReader fileReader = ParquetFileReader.open(
                    new ParquetStorageObjectAdapter(asyncCapableStorageObject(bytes), footerByteCache, NoopCircuitBreaker.INSTANCE),
                    PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
                )
            ) {
                for (ColumnChunkMetaData col : fileReader.getRowGroups().get(0).getColumns()) {
                    assertNotNull("Expected OffsetIndex reference for " + col.getPath(), col.getOffsetIndexReference());
                }
            }

            ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
            ReferenceAttribute abLongAttr = new ReferenceAttribute(Source.EMPTY, "a.b", DataType.LONG);
            Expression idFilter = eq(idAttr, 350L, DataType.LONG);
            FilterPushdownSupport.PushdownResult push = new ParquetFilterPushdownSupport().pushFilters(List.of(idFilter));
            assertTrue(push.remainder().isEmpty());

            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(push.pushedFilter());
            FormatReadContext ctx = FormatReadContext.builder()
                .readSchema(ExternalSchema.fieldsOf(List.of(idAttr, abLongAttr)))
                .projectedColumns(List.of("id", "a.b"))
                .errorPolicy(ErrorPolicy.STRICT)
                .informationalWarningSink(w -> {})
                .batchSize(READ_BATCH_SIZE)
                .build();

            List<Long> ids = new ArrayList<>();
            List<Long> abs = new ArrayList<>();
            try (CloseableIterator<Page> iter = reader.read(asyncCapableStorageObject(bytes), ctx)) {
                while (iter.hasNext()) {
                    Page page = iter.next();
                    try {
                        LongBlock idBlock = (LongBlock) page.getBlock(0);
                        LongBlock abBlock = (LongBlock) page.getBlock(1);
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            ids.add(idBlock.getLong(i));
                            abs.add(abBlock.getLong(i));
                        }
                    } finally {
                        page.releaseBlocks();
                    }
                }
            }
            assertEquals("structFirst=" + structFirst, List.of(350L), ids);
            assertEquals("structFirst=" + structFirst, List.of(10_350L), abs);
        }
    }

    /**
     * Regression pin for t39 P2 #2: under {@code FIRST_FILE_WINS} where an earlier scalar anchor
     * keeps {@code WHERE tags == "x"} (and {@code WHERE NOT (tags == "x")}) at {@code Pushability.YES},
     * reading a follower file whose actual footer has {@code LIST<STRING> tags} must emit
     * {@link ParquetPushedExpressions#MULTI_VALUE_WARNING} through {@code informationalWarningSink}
     * while matching unpushed {@code FilterExec} row survival (both positive and negated 3VL).
     * When {@code tags} is in {@code recheckMultivaluedColumns} or when rows have only single-element
     * lists, the reader must stay silent.
     */
    public void testFirstFileWinsScalarAnchorListFollowerEmitsMultiValueWarningAndMatchesFilterExec() throws IOException {
        MessageType listSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optionalGroup()
            .as(LogicalTypeAnnotation.listType())
            .repeatedGroup()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("element")
            .named("list")
            .named("tags")
            .named("list_follower");

        ByteArrayOutputStream mvOut = new ByteArrayOutputStream();
        SimpleGroupFactory mvFactory = new SimpleGroupFactory(listSchema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(mvOut))
                .withConf(new PlainParquetConfiguration())
                .withType(listSchema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            // Row 1: ["x"] (single-element match)
            Group r1 = mvFactory.newGroup();
            r1.add("id", 1L);
            r1.addGroup("tags").addGroup("list").add("element", "x");
            writer.write(r1);

            // Row 2: ["x", "y"] (multivalued -> 3VL NULL, MUST emit MV warning, dropped by == AND NOT(==))
            Group r2 = mvFactory.newGroup();
            r2.add("id", 2L);
            Group t2 = r2.addGroup("tags");
            t2.addGroup("list").add("element", "x");
            t2.addGroup("list").add("element", "y");
            writer.write(r2);

            // Row 3: ["z"] (single-element mismatch -> FALSE for ==, TRUE for NOT(==))
            Group r3 = mvFactory.newGroup();
            r3.add("id", 3L);
            r3.addGroup("tags").addGroup("list").add("element", "z");
            writer.write(r3);

            // Row 4: [] (empty list -> 3VL NULL, dropped by == AND NOT(==))
            Group r4 = mvFactory.newGroup();
            r4.add("id", 4L);
            r4.addGroup("tags");
            writer.write(r4);
        }
        byte[] mvBytes = mvOut.toByteArray();

        // Single-element-only LIST file: no multivalued rows -> must NOT emit MV warning.
        ByteArrayOutputStream singleOnlyOut = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(singleOnlyOut))
                .withConf(new PlainParquetConfiguration())
                .withType(listSchema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group r1 = mvFactory.newGroup();
            r1.add("id", 10L);
            r1.addGroup("tags").addGroup("list").add("element", "x");
            writer.write(r1);
        }
        byte[] singleOnlyBytes = singleOnlyOut.toByteArray();

        ReferenceAttribute idAttr = attr("id", DataType.LONG);
        ReferenceAttribute tagsAttr = attr("tags", DataType.KEYWORD);
        Expression eqTags = eq(tagsAttr, "x", DataType.KEYWORD);
        Expression notEqTags = not(eqTags);

        // Simulate FIRST_FILE_WINS scalar anchor: FilterPushdownSupport has NO multivalued columns -> YES!
        ParquetFilterPushdownSupport yesSupport = new ParquetFilterPushdownSupport();
        assertEquals(FilterPushdownSupport.Pushability.YES, yesSupport.canPush(eqTags));
        assertEquals(FilterPushdownSupport.Pushability.YES, yesSupport.canPush(notEqTags));

        FilterPushdownSupport.PushdownResult eqPush = yesSupport.pushFilters(List.of(eqTags));
        assertTrue(eqPush.remainder().isEmpty());
        FilterPushdownSupport.PushdownResult notEqPush = yesSupport.pushFilters(List.of(notEqTags));
        assertTrue(notEqPush.remainder().isEmpty());

        ParquetFormatReader eqReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(eqPush.pushedFilter());
        ParquetFormatReader notEqReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(notEqPush.pushedFilter());

        List<String> expectedPair = List.of(
            ParquetPushedExpressions.formatMultiValueWarningHeader(eqTags.source()),
            ParquetPushedExpressions.formatMultiValueWarningDetail(eqTags.source())
        );

        List<String> eqWarnings = new ArrayList<>();
        FormatReadContext eqCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(List.of(idAttr, tagsAttr)))
            .projectedColumns(List.of("id"))
            .errorPolicy(ErrorPolicy.LENIENT)
            .informationalWarningSink(eqWarnings::add)
            .batchSize(READ_BATCH_SIZE)
            .build();
        assertEquals(List.of(1L), readLongColumn(eqReader, mvBytes, eqCtx));
        assertEquals(expectedPair, eqWarnings);

        List<String> notEqWarnings = new ArrayList<>();
        FormatReadContext notEqCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(List.of(idAttr, tagsAttr)))
            .projectedColumns(List.of("id"))
            .errorPolicy(ErrorPolicy.LENIENT)
            .informationalWarningSink(notEqWarnings::add)
            .batchSize(READ_BATCH_SIZE)
            .build();
        assertEquals(List.of(3L), readLongColumn(notEqReader, mvBytes, notEqCtx));
        assertEquals(expectedPair, notEqWarnings);

        // Null warningSink must fall back to HeaderWarning instead of dropping the warning pair.
        threadContext.stashContext();
        try {
            FormatReadContext noSinkCtx = FormatReadContext.builder()
                .readSchema(ExternalSchema.fieldsOf(List.of(idAttr, tagsAttr)))
                .projectedColumns(List.of("id"))
                .errorPolicy(ErrorPolicy.LENIENT)
                .batchSize(READ_BATCH_SIZE)
                .build();
            assertEquals(List.of(1L), readLongColumn(eqReader, mvBytes, noSinkCtx));
            List<String> headerWarnings = threadContext.getResponseHeaders()
                .getOrDefault("Warning", List.of())
                .stream()
                .map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false))
                .toList();
            assertEquals(expectedPair, headerWarnings);
        } finally {
            threadContext.stashContext();
        }

        // Single-element-only LIST rows: no MV warning emitted.
        List<String> singleOnlyWarnings = new ArrayList<>();
        FormatReadContext singleOnlyCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(List.of(idAttr, tagsAttr)))
            .projectedColumns(List.of("id"))
            .errorPolicy(ErrorPolicy.LENIENT)
            .informationalWarningSink(singleOnlyWarnings::add)
            .batchSize(READ_BATCH_SIZE)
            .build();
        assertEquals(List.of(10L), readLongColumn(eqReader, singleOnlyBytes, singleOnlyCtx));
        assertTrue(singleOnlyWarnings.isEmpty());

        // RECHECK Or expression (FilterExec retained even when tags is absent from recheckMultivaluedColumns):
        // reader must stay silent so FilterExec emits the single standard warning without duplication.
        Expression orExpr = new Or(Source.EMPTY, eqTags, eq(idAttr, 2L, DataType.LONG));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, yesSupport.canPush(orExpr));
        FilterPushdownSupport.PushdownResult orPush = yesSupport.pushFilters(List.of(orExpr));
        ParquetFormatReader orReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(orPush.pushedFilter());
        List<String> orWarnings = new ArrayList<>();
        FormatReadContext orCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(List.of(idAttr, tagsAttr)))
            .projectedColumns(List.of("id", "tags"))
            .errorPolicy(ErrorPolicy.LENIENT)
            .informationalWarningSink(orWarnings::add)
            .batchSize(READ_BATCH_SIZE)
            .build();
        assertEquals(List.of(1L, 2L), readLongColumn(orReader, mvBytes, orCtx));
        assertTrue("RECHECK Or must not emit reader-side MV warning: " + orWarnings, orWarnings.isEmpty());

        // Known LIST column (RECHECK): reader preserves multivalued row for FilterExec and stays silent.
        FilterPushdownSupport recheckSupport = yesSupport.withMultivaluedColumns(Set.of("tags"));
        FilterPushdownSupport.PushdownResult recheckPush = recheckSupport.pushFilters(List.of(eqTags));
        ParquetFormatReader recheckReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(recheckPush.pushedFilter());
        List<String> recheckWarnings = new ArrayList<>();
        FormatReadContext recheckCtx = FormatReadContext.builder()
            .readSchema(ExternalSchema.fieldsOf(List.of(idAttr, tagsAttr)))
            .projectedColumns(List.of("id", "tags"))
            .errorPolicy(ErrorPolicy.LENIENT)
            .informationalWarningSink(recheckWarnings::add)
            .batchSize(READ_BATCH_SIZE)
            .build();
        assertEquals(List.of(1L, 2L, 3L, 4L), readLongColumn(recheckReader, mvBytes, recheckCtx));
        assertTrue(recheckWarnings.isEmpty());
    }

    private static List<Long> readLongColumn(ParquetFormatReader reader, byte[] bytes, FormatReadContext ctx) throws IOException {
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(inMemoryStorageObject(bytes), ctx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                try {
                    if (ctx.projectedColumns() != null && ctx.projectedColumns().isEmpty() == false) {
                        assertEquals("emitted page block count must match projection", ctx.projectedColumns().size(), page.getBlockCount());
                    }
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        ids.add(((LongBlock) page.getBlock(0)).getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }
}
