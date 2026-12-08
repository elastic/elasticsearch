/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.not;

/**
 * Integration tests verifying that the optimized reader produces correct results when
 * filters are active and that page-level RowRanges filtering actually reduces I/O.
 * Sorted data with small page sizes ensures ColumnIndex is useful for page skipping.
 */
public class OptimizedFilteredReaderTests extends ESTestCase {

    private static final int TOTAL_ROWS = 1000;

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * Filtered optimized reads produce the same rows as filtered baseline reads.
     */
    public void testFilteredOptimizedMatchesBaseline() throws IOException {
        byte[] parquetData = createSortedIntFile();
        FilterPredicate filter = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("id"), 200),
            FilterApi.lt(FilterApi.intColumn("id"), 400)
        );

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    /**
     * Equality filter on sorted data: optimized path should produce same results as baseline.
     */
    public void testEqualityFilterParity() throws IOException {
        byte[] parquetData = createSortedIntFile();
        FilterPredicate filter = FilterApi.eq(FilterApi.intColumn("id"), 500);

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    /**
     * OR of equality filters: optimized path should produce same results as baseline.
     */
    public void testOrEqualityFilterParity() throws IOException {
        byte[] parquetData = createSortedIntFile();
        FilterPredicate filter = FilterApi.or(FilterApi.eq(FilterApi.intColumn("id"), 100), FilterApi.eq(FilterApi.intColumn("id"), 900));

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    /**
     * Optimized path with no filter still works (regression check).
     */
    public void testOptimizedWithoutFilter() throws IOException {
        byte[] parquetData = createSortedIntFile();

        List<Page> baselinePages = readWithFilter(parquetData, null, false);
        List<Page> optimizedPages = readWithFilter(parquetData, null, true);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    /**
     * Multi-column file with filter: optimized path produces correct results
     * for projected columns alongside the filtered column.
     */
    public void testMultiColumnFilteredParity() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(INT64)
            .named("big_id")
            .required(DOUBLE)
            .named("score")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .named("multi_col_test");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < TOTAL_ROWS; i++) {
                groups.add(
                    factory.newGroup().append("id", i).append("big_id", (long) i * 1000).append("score", i * 1.5).append("name", "row_" + i)
                );
            }
            return groups;
        });

        FilterPredicate filter = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("id"), 100),
            FilterApi.lt(FilterApi.intColumn("id"), 300)
        );

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    /**
     * Filter that eliminates all rows: both paths should produce no data.
     */
    public void testFilterEliminatesAllRows() throws IOException {
        byte[] parquetData = createSortedIntFile();
        FilterPredicate filter = FilterApi.eq(FilterApi.intColumn("id"), -1);

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);

        int baselineRows = baselinePages.stream().mapToInt(Page::getPositionCount).sum();
        int optimizedRows = optimizedPages.stream().mapToInt(Page::getPositionCount).sum();
        assertEquals(baselineRows, optimizedRows);
        assertEquals(0, optimizedRows);
        assertEquals("No pages should be emitted when all rows eliminated", 0, optimizedPages.size());
    }

    public void testEmptyCurrentRowRangesPreservesLaterPrefetch() throws IOException {
        byte[] parquetData = createEmptyThenMatchingLargeRowGroups();
        CountingAsyncStorageObject storage = new CountingAsyncStorageObject(parquetData);
        FilterPredicate filter = FilterApi.eq(FilterApi.intColumn("id"), 500);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(FilterCompat.get(filter));

        try (CloseableIterator<Page> iter = reader.read(storage, FormatReadContext.of(null, 1024))) {
            OptimizedParquetColumnIterator optimized = (OptimizedParquetColumnIterator) iter;
            // Empty page-index ranges admit no I/O, so fillPrefetchQueue skips ordinal 0 and
            // seeds only the matching group. Later prefetch must still be intact.
            assertTrue("fixture must queue ahead of the empty first group", optimized.prefetchDepth() > 1);
            assertEquals(List.of(1), optimized.pendingPrefetchOrdinals());
            assertTrue("first row group must have empty page-index ranges", optimized.rowRanges(0).isEmpty());
            assertFalse("later row group must retain matching page-index ranges", optimized.rowRanges(1).isEmpty());
            assertEquals("matching row group must be prefetched once during queue seeding", 1, storage.largeAsyncReads.get());
            assertEquals("queue seeding must not need a synchronous chunk read", 0, storage.largeSyncReads.get());

            assertTrue(iter.hasNext());
            assertEquals("empty current ranges must not drain and refetch the matching row group", 1, storage.largeAsyncReads.get());
            assertEquals("empty current prefetch must not trigger synchronous fallback", 0, storage.largeSyncReads.get());
            Page page = iter.next();
            try {
                assertEquals(2, page.getPositionCount());
                IntBlock ids = (IntBlock) page.getBlock(0);
                assertEquals(500, ids.getInt(ids.getFirstValueIndex(0)));
                assertEquals(500, ids.getInt(ids.getFirstValueIndex(1)));
            } finally {
                page.releaseBlocks();
            }
            assertFalse(iter.hasNext());
        }
    }

    /**
     * Filter that matches all rows: both paths should produce same data.
     */
    public void testFilterMatchesAllRows() throws IOException {
        byte[] parquetData = createSortedIntFile();
        FilterPredicate filter = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("id"), 0),
            FilterApi.lt(FilterApi.intColumn("id"), TOTAL_ROWS)
        );

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);
        assertPagesEqual(baselinePages, optimizedPages);
    }

    // --- PushedExpressions path tests (exercises ColumnIndexRowRangesComputer → RowRanges) ---

    /**
     * Range filter via PushedExpressions: exercises the RowRanges code path and
     * verifies parity against both the baseline reader and the FilterCompat optimized reader.
     */
    public void testPushedExpressionsRangeFilterParity() throws IOException {
        byte[] parquetData = createSortedIntFile();

        FilterPredicate filterCompat = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("id"), 200),
            FilterApi.lt(FilterApi.intColumn("id"), 400)
        );
        Expression esqlFilter = new org.elasticsearch.xpack.esql.expression.predicate.logical.And(
            Source.EMPTY,
            new GreaterThanOrEqual(Source.EMPTY, intAttr("id"), intLit(200), null),
            new LessThan(Source.EMPTY, intAttr("id"), intLit(400), null)
        );

        List<Page> baselinePages = readWithFilter(parquetData, filterCompat, false);
        List<Page> optimizedCompatPages = readWithFilter(parquetData, filterCompat, true);
        List<Page> optimizedPushedPages = readWithPushedExpressions(parquetData, esqlFilter);

        assertPagesEqual(baselinePages, optimizedCompatPages);
        assertPagesEqual(baselinePages, optimizedPushedPages);
    }

    /**
     * Equality filter via PushedExpressions: late-materialization evaluates the filter exactly,
     * producing just the matching row. The baseline and FilterCompat paths use page-level
     * approximate filtering (returning the entire page containing id=500).
     */
    public void testPushedExpressionsEqualityFilterParity() throws IOException {
        byte[] parquetData = createSortedIntFile();

        FilterPredicate filterCompat = FilterApi.eq(FilterApi.intColumn("id"), 500);
        Expression esqlFilter = new Equals(Source.EMPTY, intAttr("id"), intLit(500), null);

        List<Page> baselinePages = readWithFilter(parquetData, filterCompat, false);
        List<Page> optimizedCompatPages = readWithFilter(parquetData, filterCompat, true);
        List<Page> optimizedPushedPages = readWithPushedExpressions(parquetData, esqlFilter);

        // Baseline and FilterCompat both do page-level filtering — same page-aligned result
        assertPagesEqual(baselinePages, optimizedCompatPages);
        // Pushed path now evaluates the expression exactly — should return exactly 1 row
        int pushedRows = optimizedPushedPages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("exact filter must return exactly one row (id=500)", pushedRows, equalTo(1));
    }

    /**
     * Filter eliminating all rows via PushedExpressions: RowRanges path should also produce zero rows.
     */
    public void testPushedExpressionsEliminatesAllRows() throws IOException {
        byte[] parquetData = createSortedIntFile();

        Expression esqlFilter = new Equals(Source.EMPTY, intAttr("id"), intLit(-1), null);

        List<Page> pushedPages = readWithPushedExpressions(parquetData, esqlFilter);
        int totalRows = pushedPages.stream().mapToInt(Page::getPositionCount).sum();
        assertEquals(0, totalRows);
    }

    /**
     * Filter matching all rows via PushedExpressions: RowRanges path should return every row.
     */
    public void testPushedExpressionsMatchesAllRows() throws IOException {
        byte[] parquetData = createSortedIntFile();

        Expression esqlFilter = new org.elasticsearch.xpack.esql.expression.predicate.logical.And(
            Source.EMPTY,
            new GreaterThanOrEqual(Source.EMPTY, intAttr("id"), intLit(0), null),
            new LessThan(Source.EMPTY, intAttr("id"), intLit(TOTAL_ROWS), null)
        );

        List<Page> baselinePages = readWithFilter(parquetData, null, false);
        List<Page> pushedPages = readWithPushedExpressions(parquetData, esqlFilter);
        assertPagesEqual(baselinePages, pushedPages);
    }

    /**
     * Multi-column file with PushedExpressions filter: verifies that all projected columns
     * produce correct values when the RowRanges path is active.
     */
    public void testPushedExpressionsMultiColumnParity() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(INT64)
            .named("big_id")
            .required(DOUBLE)
            .named("score")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .named("multi_col_test");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < TOTAL_ROWS; i++) {
                groups.add(
                    factory.newGroup().append("id", i).append("big_id", (long) i * 1000).append("score", i * 1.5).append("name", "row_" + i)
                );
            }
            return groups;
        });

        FilterPredicate filterCompat = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("id"), 100),
            FilterApi.lt(FilterApi.intColumn("id"), 300)
        );
        Expression esqlFilter = new org.elasticsearch.xpack.esql.expression.predicate.logical.And(
            Source.EMPTY,
            new GreaterThanOrEqual(Source.EMPTY, intAttr("id"), intLit(100), null),
            new LessThan(Source.EMPTY, intAttr("id"), intLit(300), null)
        );

        List<Page> baselinePages = readWithFilter(parquetData, filterCompat, false);
        List<Page> pushedPages = readWithPushedExpressions(parquetData, esqlFilter);
        assertPagesEqual(baselinePages, pushedPages);
    }

    /**
     * Trivially-passes guard: a multi-column projection with a filter that the row-group stats
     * prove every row satisfies. The optimized reader should bypass late-materialization filter
     * evaluation entirely for every row group and still produce results identical to the
     * baseline. Exercises the {@link TriviallyPassesChecker} integration.
     */
    public void testPushedExpressionsTriviallyPassingFilterParity() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .named("trivial_pass_test");

        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < TOTAL_ROWS; i++) {
                groups.add(factory.newGroup().append("id", i).append("name", "row_" + i));
            }
            return groups;
        });

        // id ranges [0, TOTAL_ROWS): the filter `id >= 0 AND id < TOTAL_ROWS` is trivially
        // satisfied by every row group's stats. With `name` also in the projection (a non-predicate
        // column), late materialization is enabled; the trivially-passes guard should kick in and
        // bypass per-row filter evaluation.
        FilterPredicate filterCompat = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("id"), 0),
            FilterApi.lt(FilterApi.intColumn("id"), TOTAL_ROWS)
        );
        Expression esqlFilter = new org.elasticsearch.xpack.esql.expression.predicate.logical.And(
            Source.EMPTY,
            new GreaterThanOrEqual(Source.EMPTY, intAttr("id"), intLit(0), null),
            new LessThan(Source.EMPTY, intAttr("id"), intLit(TOTAL_ROWS), null)
        );

        List<Page> baselinePages = readWithFilter(parquetData, filterCompat, false);
        List<Page> pushedPages = readWithPushedExpressions(parquetData, esqlFilter);
        assertPagesEqual(baselinePages, pushedPages);
    }

    /**
     * Regression test for the trivially-passes shortcut leak: a query that mixes a
     * Pushability.YES conjunct that does not translate to a Parquet FilterPredicate
     * ({@code WildcardLike}) with a Pushability.RECHECK conjunct that does translate AND
     * is satisfied by row-group statistics for every row ({@code status = 200}).
     *
     * <p>Without the {@code hasYesConjunctOutsideFilterPredicate} guard in
     * {@link ParquetFormatReader}, the trivially-passes shortcut would skip late-mat for
     * every row group (because the FilterPredicate translation only contains {@code status = 200}
     * and stats prove it). With LIKE pushed as YES, {@code FilterExec} no longer re-applies
     * the predicate downstream, so the unfiltered rows would leak to the user. The guard
     * suppresses the shortcut whenever a YES conjunct is absent from the FilterPredicate,
     * forcing late-mat to evaluate the LIKE itself.
     *
     * <p><b>DO NOT WEAKEN OR REMOVE THIS TEST.</b> The combination of (LIKE as YES, status as
     * RECHECK, status stats-trivial across every row group) is the exact shape that produced
     * silent wrong-results when the YES promotion of {@code WildcardLike} landed without an
     * audit of the trivially-passes shortcut. Changes that "simplify" the shortcut, the
     * helper {@link ParquetPushedExpressions#hasYesConjunctOutsideFilterPredicate}, or the
     * guard call site in {@link ParquetFormatReader} MUST keep this test passing — the
     * symptom is silent over-inclusion (returns {@code rows} instead of {@code rows / 2}).
     * Companion planner-layer tests in {@code ParquetFilterPushdownSupportTests} and unit
     * tests in {@code ParquetPushedExpressionsTests} must also stay green.
     */
    public void testPushedExpressionsLikeWithStatsTrivialEqDoesNotLeak() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(INT64)
            .named("status")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("like_with_eq_test");

        int rows = 200;
        // Every row has status = 200 (so stats prove status == 200 for the whole file).
        // Half the rows match LIKE "*google*"; the other half don't. Without the guard the
        // optimized reader would return all rows; with the guard it returns only the matches.
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < rows; i++) {
                String url = (i % 2 == 0) ? "https://www.google.com/search?q=" + i : "https://example.org/page?id=" + i;
                groups.add(factory.newGroup().append("url", url).append("status", 200L).append("label", "label_padding_chunk_" + i));
            }
            return groups;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        ReferenceAttribute statusAttr = new ReferenceAttribute(Source.EMPTY, "status", DataType.LONG);
        Expression like = new org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike(
            Source.EMPTY,
            urlAttr,
            new org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern("*google*")
        );
        Expression statusEq = new Equals(Source.EMPTY, statusAttr, new Literal(Source.EMPTY, 200L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(like, statusEq));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        StorageObject storageObject = createStorageObject(parquetData);
        int total;
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(null, 1024))) {
            int count = 0;
            while (iter.hasNext()) {
                Page page = iter.next();
                count += page.getPositionCount();
                page.releaseBlocks();
            }
            total = count;
        }
        assertThat("LIKE conjunct must be applied even when sibling conjunct is stats-trivial", total, equalTo(rows / 2));
    }

    /**
     * Companion to {@link #testPushedExpressionsLikeWithStatsTrivialEqDoesNotLeak}: when every
     * pushed conjunct does translate to a FilterPredicate, the trivially-passes shortcut should
     * still fire (i.e. the guard must not be over-conservative). We can't observe shortcut firing
     * directly here, but we can verify it produces the correct rows; combined with the existing
     * {@code testPushedExpressionsTriviallyPassingFilterParity} this confirms the shortcut path
     * stays exercised for all-translatable filters.
     */
    public void testPushedExpressionsAllTranslatableTriviallyPassesStillFires() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .named("status")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("all_translatable_test");

        int rows = 200;
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < rows; i++) {
                groups.add(factory.newGroup().append("status", 200L).append("label", "row_" + i));
            }
            return groups;
        });

        ReferenceAttribute statusAttr = new ReferenceAttribute(Source.EMPTY, "status", DataType.LONG);
        Expression statusEq = new Equals(Source.EMPTY, statusAttr, new Literal(Source.EMPTY, 200L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(statusEq));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        StorageObject storageObject = createStorageObject(parquetData);
        int total;
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(null, 1024))) {
            int count = 0;
            while (iter.hasNext()) {
                Page page = iter.next();
                count += page.getPositionCount();
                page.releaseBlocks();
            }
            total = count;
        }
        assertThat("trivially-passing all-translatable filter must return every row", total, equalTo(rows));
    }

    /**
     * A pushed filter over DOUBLE must keep every row ES|QL IEEE operators keep: both signed
     * zeros for {@code == 0.0} / {@code >= 0.0}, and the NaN row for {@code NOT (d > 0)} and
     * {@code d != 5.0}. parquet-java total-order stats would drop those rows.
     */
    public void testIeeeSignedZeroAndNanSurvivePushedFilter() throws IOException {
        MessageType schema = Types.buildMessage().required(INT32).named("id").required(DOUBLE).named("d").named("ieee_double");
        byte[] parquetData = createParquetFile(
            schema,
            factory -> List.of(
                factory.newGroup().append("id", 1).append("d", -0.0),
                factory.newGroup().append("id", 2).append("d", 0.0),
                factory.newGroup().append("id", 3).append("d", 1.0),
                factory.newGroup().append("id", 4).append("d", -1.0),
                factory.newGroup().append("id", 5).append("d", Double.NaN),
                factory.newGroup().append("id", 6).append("d", 5.0)
            )
        );
        ReferenceAttribute d = new ReferenceAttribute(Source.EMPTY, "d", DataType.DOUBLE);
        Literal zero = new Literal(Source.EMPTY, 0.0, DataType.DOUBLE);
        Literal minusZero = new Literal(Source.EMPTY, -0.0, DataType.DOUBLE);

        assertThat(
            "d == 0.0 keeps both signed zeros",
            idsOf(readWithPushedExpressions(parquetData, new Equals(Source.EMPTY, d, zero, null))),
            equalTo(List.of(1, 2))
        );
        assertThat(
            "d == -0.0 keeps both signed zeros",
            idsOf(readWithPushedExpressions(parquetData, new Equals(Source.EMPTY, d, minusZero, null))),
            equalTo(List.of(1, 2))
        );
        assertThat(
            "d >= 0.0 keeps both zeros and positives",
            idsOf(readWithPushedExpressions(parquetData, new GreaterThanOrEqual(Source.EMPTY, d, zero, null))),
            equalTo(List.of(1, 2, 3, 6))
        );
        assertThat(
            "NOT (d > 0.0) keeps zeros, negatives, and NaN",
            idsOf(readWithPushedExpressions(parquetData, new Not(Source.EMPTY, new GreaterThan(Source.EMPTY, d, zero, null)))),
            equalTo(List.of(1, 2, 4, 5))
        );
        assertThat(
            "d != 5.0 keeps the NaN row",
            idsOf(
                readWithPushedExpressions(
                    parquetData,
                    new NotEquals(Source.EMPTY, d, new Literal(Source.EMPTY, 5.0, DataType.DOUBLE), null)
                )
            ),
            equalTo(List.of(1, 2, 3, 4, 5))
        );
    }

    /**
     * Parquet min/max omit NaN, so a two-row group {@code {5.0, NaN}} looks constant-5 and
     * parquet-java would drop it for {@code d != 5.0}. Same for {@code {6.0, NaN}} under
     * {@code NOT (d > 5.0)} rewritten as {@code d <= 5.0}. Those predicates must not be
     * pushed; late-mat keeps the NaN row.
     */
    public void testIeeeNanSurvivesFiniteNotEqAndInvertedGt() throws IOException {
        MessageType schema = Types.buildMessage().required(INT32).named("id").required(DOUBLE).named("d").named("ieee_nan_group");
        ReferenceAttribute d = new ReferenceAttribute(Source.EMPTY, "d", DataType.DOUBLE);
        Literal five = new Literal(Source.EMPTY, 5.0, DataType.DOUBLE);

        byte[] eqGroup = createParquetFile(
            schema,
            factory -> List.of(
                factory.newGroup().append("id", 1).append("d", 5.0),
                factory.newGroup().append("id", 2).append("d", Double.NaN)
            )
        );
        assertThat(
            "d != 5.0 keeps the NaN row of a {5.0, NaN} group",
            idsOf(readWithPushedExpressions(eqGroup, new NotEquals(Source.EMPTY, d, five, null))),
            equalTo(List.of(2))
        );

        byte[] gtGroup = createParquetFile(
            schema,
            factory -> List.of(
                factory.newGroup().append("id", 1).append("d", 6.0),
                factory.newGroup().append("id", 2).append("d", Double.NaN)
            )
        );
        assertThat(
            "NOT (d > 5.0) keeps the NaN row of a {6.0, NaN} group",
            idsOf(readWithPushedExpressions(gtGroup, new Not(Source.EMPTY, new GreaterThan(Source.EMPTY, d, five, null)))),
            equalTo(List.of(2))
        );
    }

    /**
     * A dictionary of {@code +0.0} must still return every row for {@code d == -0.0}. parquet-java's
     * DictionaryFilter uses {@code HashSet.contains}, which separates the zeros.
     */
    public void testDictionaryEncodedPositiveZeroKeptForNegativeZeroLiteral() throws IOException {
        MessageType schema = Types.buildMessage().required(DOUBLE).named("d").named("dict_zero");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withDictionaryEncoding(true)
                .withRowGroupSize(10 * 1024 * 1024)
                .withPageSize(1024)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < 64; i++) {
                writer.write(groupFactory.newGroup().append("d", 0.0));
            }
        }
        Expression eq = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "d", DataType.DOUBLE),
            new Literal(Source.EMPTY, -0.0, DataType.DOUBLE),
            null
        );
        List<Page> pages = readWithPushedExpressions(outputStream.toByteArray(), eq);
        int rows = pages.stream().mapToInt(Page::getPositionCount).sum();
        releasePages(pages);
        assertThat("dictionary of +0.0 must satisfy d == -0.0", rows, equalTo(64));
    }

    private static List<Integer> idsOf(List<Page> pages) {
        List<Integer> ids = new ArrayList<>();
        try {
            for (Page page : pages) {
                IntBlock id = (IntBlock) page.getBlock(0);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    ids.add(id.getInt(i));
                }
            }
        } finally {
            releasePages(pages);
        }
        return ids;
    }

    /**
     * NOT(Eq) via PushedExpressions: late-materialization evaluates the filter exactly (row-level),
     * producing results at least as precise as the baseline's page-level approximate filtering.
     * The pushed result must be a subset of the baseline and contain only rows satisfying NOT(EQ).
     */
    public void testPushedExpressionsNotEqualityParity() throws IOException {
        byte[] parquetData = createSortedIntFile();

        Expression esqlFilter = new Not(Source.EMPTY, new Equals(Source.EMPTY, intAttr("id"), intLit(500), null));

        List<Page> pushedPages = readWithPushedExpressions(parquetData, esqlFilter);
        int pushedRows = pushedPages.stream().mapToInt(Page::getPositionCount).sum();
        // Late-mat evaluates NOT(id == 500) exactly: 999 of 1000 rows survive
        assertThat("NOT(id == 500) must filter out exactly one row", pushedRows, equalTo(999));
    }

    /**
     * NOT(OR(Eq, Eq)) via PushedExpressions: compound NOT that cannot be simplified to
     * NotEq by De Morgan. Late-materialization evaluates this exactly at the row level.
     */
    public void testPushedExpressionsNotCompoundParity() throws IOException {
        byte[] parquetData = createSortedIntFile();

        Expression innerEsql = new org.elasticsearch.xpack.esql.expression.predicate.logical.Or(
            Source.EMPTY,
            new Equals(Source.EMPTY, intAttr("id"), intLit(100), null),
            new Equals(Source.EMPTY, intAttr("id"), intLit(900), null)
        );
        Expression esqlFilter = new Not(Source.EMPTY, innerEsql);

        List<Page> pushedPages = readWithPushedExpressions(parquetData, esqlFilter);
        int pushedRows = pushedPages.stream().mapToInt(Page::getPositionCount).sum();
        // Late-mat evaluates NOT(id == 100 OR id == 900) exactly: 998 of 1000 rows survive
        assertThat("NOT(id == 100 OR id == 900) must filter out exactly two rows", pushedRows, equalTo(998));
    }

    /**
     * Multi-row-group file where all row groups have the same row count, exercising
     * the simplified row-group alignment logic (rowGroupOrdinal direct indexing).
     */
    public void testSameRowCountMultiRowGroupParity() throws IOException {
        MessageType schema = Types.buildMessage().required(INT32).named("id").named("same_rg_test");
        byte[] parquetData = createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 2000; i++) {
                groups.add(factory.newGroup().append("id", i));
            }
            return groups;
        });

        FilterPredicate filterCompat = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("id"), 500),
            FilterApi.lt(FilterApi.intColumn("id"), 1500)
        );
        Expression esqlFilter = new org.elasticsearch.xpack.esql.expression.predicate.logical.And(
            Source.EMPTY,
            new GreaterThanOrEqual(Source.EMPTY, intAttr("id"), intLit(500), null),
            new LessThan(Source.EMPTY, intAttr("id"), intLit(1500), null)
        );

        List<Page> baselinePages = readWithFilter(parquetData, filterCompat, false);
        List<Page> pushedPages = readWithPushedExpressions(parquetData, esqlFilter);
        assertPagesEqual(baselinePages, pushedPages);
    }

    public void testFilteredListProjectionSkipsPagesWithoutReportingCorruption() throws IOException {
        byte[] parquetData = createListProjectionFile();
        FilterPredicate filter = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("id"), 500),
            FilterApi.lt(FilterApi.intColumn("id"), 750)
        );
        assertLeadingRowsArePagePruned(parquetData, filter);

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);
        try {
            assertPagesEqual(baselinePages, optimizedPages);
            assertTrue(optimizedPages.stream().mapToInt(Page::getPositionCount).sum() > 0);
        } finally {
            releasePages(baselinePages);
            releasePages(optimizedPages);
        }
    }

    public void testLateMaterializationSkipsAllFilteredListRows() throws IOException {
        byte[] parquetData = createListProjectionFile();
        ReferenceAttribute tag = new ReferenceAttribute(Source.EMPTY, "tag", DataType.KEYWORD);
        Expression noMatch = new WildcardLike(Source.EMPTY, tag, new WildcardPattern("*missing*"));

        List<Page> pages = readWithPushedExpressions(parquetData, noMatch);
        try {
            assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            releasePages(pages);
        }
    }

    // --- Pre-warm dictionary-pages parity tests ---

    /**
     * End-to-end correctness test for the dictionary-page pre-warm optimization. Writes a
     * multi-row-group file with a dictionary-encoded BINARY column and applies an equality
     * filter on a value present only in some row groups. The optimized path pre-fetches
     * dictionary pages in a coalesced batch and feeds them to {@code RowGroupFilter} via the
     * pre-warmed cache; the baseline path reads dictionary pages on demand via parquet-mr's
     * own code. Both must produce bit-identical row contents.
     */
    public void testDictionaryFilterPreWarmParity() throws IOException {
        byte[] parquetData = createDictionaryEncodedStringFile();

        FilterPredicate filter = FilterApi.eq(FilterApi.binaryColumn("category"), org.apache.parquet.io.api.Binary.fromString("cat_3"));

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);
        assertPagesEqual(baselinePages, optimizedPages);

        int totalRows = optimizedPages.stream().mapToInt(Page::getPositionCount).sum();
        assertTrue("Equality filter on a present dictionary value must return some rows", totalRows > 0);
    }

    /**
     * Same setup as {@link #testDictionaryFilterPreWarmParity} but for an equality filter on a
     * value not in the dictionary. The dictionary filter should drop every row group on both
     * paths; both must return zero rows.
     */
    public void testDictionaryFilterPreWarmDropsRowGroupsParity() throws IOException {
        byte[] parquetData = createDictionaryEncodedStringFile();

        FilterPredicate filter = FilterApi.eq(
            FilterApi.binaryColumn("category"),
            org.apache.parquet.io.api.Binary.fromString("not_in_dictionary")
        );

        List<Page> baselinePages = readWithFilter(parquetData, filter, false);
        List<Page> optimizedPages = readWithFilter(parquetData, filter, true);
        assertPagesEqual(baselinePages, optimizedPages);

        int baselineRows = baselinePages.stream().mapToInt(Page::getPositionCount).sum();
        int optimizedRows = optimizedPages.stream().mapToInt(Page::getPositionCount).sum();
        assertEquals(0, baselineRows);
        assertEquals(0, optimizedRows);
    }

    /**
     * Builds a multi-row-group parquet file with a dictionary-encoded BINARY column. The
     * dictionary alphabet is small (16 values) so every row group keeps dictionary encoding,
     * which exercises {@code RowGroupFilter}'s DICTIONARY-level pruning code path that the
     * pre-warm optimization targets.
     */
    private byte[] createDictionaryEncodedStringFile() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("category")
            .named("dict_test");

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);

        // 16-value dictionary: small enough that the writer keeps dictionary encoding for every
        // row group; row count is sized to comfortably exceed the writer's small row group budget
        // so we get multiple dictionary pages — the multi-row-group case is where pre-warm pays.
        int rows = 65_536;
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(64 * 1024L)
                .withPageSize(4 * 1024)
                .withDictionaryPageSize(64 * 1024)
                .withDictionaryEncoding(true)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = groupFactory.newGroup().append("id", i).append("category", "cat_" + (i % 16));
                writer.write(g);
            }
        }
        return outputStream.toByteArray();
    }

    // --- Helpers ---

    private static ReferenceAttribute intAttr(String name) {
        return new ReferenceAttribute(Source.EMPTY, name, DataType.INTEGER);
    }

    private static Literal intLit(int value) {
        return new Literal(Source.EMPTY, value, DataType.INTEGER);
    }

    private byte[] createSortedIntFile() throws IOException {
        MessageType schema = Types.buildMessage().required(INT32).named("id").named("sorted_test");
        return createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < TOTAL_ROWS; i++) {
                groups.add(factory.newGroup().append("id", i));
            }
            return groups;
        });
    }

    private byte[] createListProjectionFile() throws IOException {
        Type id = Types.required(INT32).named("id");
        Type tag = Types.required(BINARY).as(LogicalTypeAnnotation.stringType()).named("tag");
        Type values = Types.optionalList().optionalElement(INT32).named("values");
        MessageType schema = new MessageType("filtered_list_test", id, tag, values);
        return createParquetFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < TOTAL_ROWS; i++) {
                Group group = factory.newGroup().append("id", i).append("tag", "row_" + i);
                Group list = group.addGroup("values");
                for (int value = 0; value < 16; value++) {
                    list.addGroup("list").append("element", i * 16 + value);
                }
                groups.add(group);
            }
            return groups;
        });
    }

    private byte[] createEmptyThenMatchingLargeRowGroups() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(BINARY)
            .named("payload")
            .named("empty_then_matching");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withRowGroupRowCountLimit(2)
                .withPageSize(5 * 1024 * 1024)
                .withPageRowCountLimit(1)
                .withMinRowCountForPageSizeCheck(1)
                .withMaxRowCountForPageSizeCheck(1)
                .withDictionaryEncoding(false)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int id : new int[] { 0, 1_000, 500, 500 }) {
                // Two values form each row group; together they cross SHALLOW_PREFETCH_BYTES so
                // depth is >1 and the matching group is queued while the empty first group is
                // skipped (zero filtered bytes).
                byte[] payload = new byte[4_250_000];
                payload[0] = (byte) id;
                writer.write(groupFactory.newGroup().append("id", id).append("payload", Binary.fromConstantByteArray(payload)));
            }
        }
        return outputStream.toByteArray();
    }

    /**
     * A dictionary-encoded row group whose values do not contain the needle is dropped during
     * row-group filtering. The matching rows are still returned. Contains has no statistics
     * translation, so a drop here is the dictionary probe.
     */
    public void testContainsDropsDictionaryMissRowGroup() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(BINARY)
            .named("pad")
            .named("dict_drop");
        byte[] smallPad = new byte[32];
        // Repeated values keep dictionary encoding (a single use falls back). The dictionary is
        // longer than one read window, and the pad is longer than a coalesced gap, so neither the
        // dictionary window nor a later index read covers the url data pages.
        int window = ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE;
        int urlLen = window / 8 + 1024;
        int reps = 2;
        byte[] pad = new byte[1024 * 1024 + 64 * 1024];
        byte[] parquetData = writeRowGroups(schema, 64L * 1024 * 1024, 8 * reps, window + 256 * 1024, groupFactory -> {
            List<Group> groups = new ArrayList<>();
            char[] url = new char[urlLen];
            Arrays.fill(url, 'x');
            for (int i = 0; i < 8; i++) {
                url[url.length - 1] = (char) ('a' + i);
                String value = new String(url);
                for (int r = 0; r < reps; r++) {
                    groups.add(groupFactory.newGroup().append("url", value).append("pad", Binary.fromConstantByteArray(pad)));
                }
            }
            for (int i = 0; i < 4; i++) {
                groups.add(
                    groupFactory.newGroup().append("url", "https://google.com/" + i).append("pad", Binary.fromConstantByteArray(smallPad))
                );
            }
            return groups;
        });
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        List<long[]> reads = new ArrayList<>();

        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new Contains(
                    Source.EMPTY,
                    new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD),
                    new Literal(Source.EMPTY, new BytesRef("google"), DataType.KEYWORD)
                )
            )
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        int rows;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData, reads),
                FormatReadContext.builder().batchSize(1024).readCounters(counters).build()
            )
        ) {
            rows = 0;
            while (iter.hasNext()) {
                Page page = iter.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        assertThat(rows, equalTo(4));

        ParquetReadOptions options = ParquetReadOptions.builder(new PlainParquetConfiguration()).build();
        try (
            ParquetFileReader footer = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(
                    createStorageObject(parquetData),
                    FooterByteCache.fromSettings(Settings.EMPTY),
                    blockFactory.breaker()
                ),
                options
            )
        ) {
            List<BlockMetaData> blocks = footer.getRowGroups();
            assertThat(blocks.size(), greaterThan(1));
            int missed = 0;
            for (BlockMetaData block : blocks) {
                ColumnChunkMetaData url = null;
                for (ColumnChunkMetaData col : block.getColumns()) {
                    if (col.getPath().toDotString().equals("url")) {
                        url = col;
                    }
                }
                assertNotNull(url);
                // Values are longer than the statistics limit, so min/max are absent. A fully
                // dictionary-encoded chunk is the miss group; the hit group is not.
                if (url.hasDictionaryPage() == false
                    || (url.getEncodingStats() != null && url.getEncodingStats().hasNonDictionaryEncodedPages())) {
                    continue;
                }
                missed++;
                long dataStart = url.getFirstDataPageOffset();
                long dataEnd = url.getStartingPos() + url.getTotalSize();
                assertThat(dataStart - url.getDictionaryPageOffset(), greaterThanOrEqualTo((long) window));
                assertThat(reads, not(empty()));
                for (long[] read : reads) {
                    long start = read[0];
                    long end = start + read[1];
                    assertFalse(
                        "data pages of a dictionary miss were read [" + start + ", " + end + ") vs [" + dataStart + ", " + dataEnd + ")",
                        start < dataEnd && end > dataStart
                    );
                }
            }
            assertThat("expected a dictionary-encoded row group with no google value", missed, greaterThan(0));
            ParquetReaderStatus status = counters.snapshot();
            assertThat(status.rowGroupsTotal(), equalTo((long) blocks.size()));
            assertThat(status.rowGroupsKept(), equalTo((long) blocks.size() - missed));
        }
    }

    /**
     * A contains probe must not take the place of a sibling equality's dictionary probe.
     * The url dictionary contains the needle, so only the equality can drop the group, and only
     * if its dictionary page is still read.
     */
    public void testStringProbeLeavesSiblingDictionaryProbeInPlace() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(BINARY)
            .named("pad")
            .named("sibling_dict");
        // Larger than the footer tail, so the id dictionary page is pre-warmed rather than skipped.
        byte[] pad = new byte[512];
        int[] ids = new int[] { 0, 2, 3 };
        byte[] parquetData = writeRowGroups(schema, 64L * 1024 * 1024, 1000, groupFactory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 250; i++) {
                byte[] rowPad = pad.clone();
                rowPad[0] = (byte) i;
                rowPad[1] = (byte) (i >>> 8);
                groups.add(
                    groupFactory.newGroup()
                        .append("id", ids[i % ids.length])
                        .append("url", "https://google.com/" + (i % 5))
                        .append("pad", Binary.fromConstantByteArray(rowPad))
                );
            }
            return groups;
        });
        ReferenceAttribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.INTEGER);
        ReferenceAttribute url = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new Contains(Source.EMPTY, url, new Literal(Source.EMPTY, new BytesRef("google"), DataType.KEYWORD)),
                new Equals(Source.EMPTY, id, new Literal(Source.EMPTY, 1, DataType.INTEGER), null)
            )
        );
        Map<String, Integer> decoded = new HashMap<>();
        DictionaryPruning.decodedPagesForTests.set(decoded);
        try {
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
            int rows = 0;
            try (
                CloseableIterator<Page> iter = reader.read(
                    createStorageObject(parquetData),
                    FormatReadContext.builder().batchSize(1024).readCounters(counters).build()
                )
            ) {
                while (iter.hasNext()) {
                    Page page = iter.next();
                    rows += page.getPositionCount();
                    page.releaseBlocks();
                }
            }
            assertThat(rows, equalTo(0));
            assertThat(counters.snapshot().rowGroupsKept(), equalTo(0L));
            assertThat(decoded.getOrDefault("id", 0), greaterThan(0));
        } finally {
            DictionaryPruning.decodedPagesForTests.remove();
        }
    }

    /**
     * Contains that misses, AND a comparison statistics already accept. The comparison keeps a
     * FilterPredicate, so the miss group is dropped only if the string dictionary was fetched
     * alongside it.
     */
    public void testContainsDropsWhenFilterPredicateKeepsTheGroup() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("id")
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("dict_and_range");
        byte[] parquetData = writeRowGroups(schema, 1024 * 1024L, 8, groupFactory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                groups.add(groupFactory.newGroup().append("id", 1).append("url", "https://example.com/" + (i % 3)));
            }
            for (int i = 0; i < 4; i++) {
                groups.add(groupFactory.newGroup().append("id", 1).append("url", "https://google.com/" + i));
            }
            return groups;
        });
        ReferenceAttribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.INTEGER);
        ReferenceAttribute url = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new Contains(Source.EMPTY, url, new Literal(Source.EMPTY, new BytesRef("google"), DataType.KEYWORD)),
                new GreaterThanOrEqual(Source.EMPTY, id, new Literal(Source.EMPTY, 0, DataType.INTEGER), null)
            )
        );
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();
        int rows = 0;
        try (
            CloseableIterator<Page> iter = reader.read(
                createStorageObject(parquetData),
                FormatReadContext.builder().batchSize(1024).readCounters(counters).build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        assertThat(rows, equalTo(4));
        assertThat(counters.snapshot().rowGroupsTotal(), equalTo(2L));
        assertThat(counters.snapshot().rowGroupsKept(), equalTo(1L));
    }

    @FunctionalInterface
    interface GroupCreator {
        List<Group> create(SimpleGroupFactory factory);
    }

    private byte[] writeRowGroups(MessageType schema, long rowGroupSize, int rowGroupRowCountLimit, GroupCreator groupCreator)
        throws IOException {
        return writeRowGroups(schema, rowGroupSize, rowGroupRowCountLimit, 64 * 1024, groupCreator);
    }

    private byte[] writeRowGroups(
        MessageType schema,
        long rowGroupSize,
        int rowGroupRowCountLimit,
        int dictionaryPageSize,
        GroupCreator groupCreator
    ) throws IOException {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        List<Group> groups = groupCreator.create(groupFactory);
        PlainParquetConfiguration conf = new PlainParquetConfiguration();
        conf.set("parquet.enable.dictionary", "true");
        conf.set("parquet.dictionary.page.size", Integer.toString(dictionaryPageSize));
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(conf)
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
                .withRowGroupSize(rowGroupSize)
                .withRowGroupRowCountLimit(rowGroupRowCountLimit)
                .withPageSize(8 * 1024)
                .withDictionaryPageSize(dictionaryPageSize)
                .withDictionaryEncoding(true)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (Group group : groups) {
                writer.write(group);
            }
        }
        return outputStream.toByteArray();
    }

    private byte[] createParquetFile(MessageType schema, GroupCreator groupCreator) throws IOException {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        List<Group> groups = groupCreator.create(groupFactory);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupSize(10 * 1024 * 1024)
                .withPageSize(64)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (Group group : groups) {
                writer.write(group);
            }
        }
        return outputStream.toByteArray();
    }

    private List<Page> readWithFilter(byte[] parquetData, FilterPredicate filter, boolean optimized) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, optimized);
        if (filter != null) {
            reader = reader.withPushedFilter(FilterCompat.get(filter));
        }
        StorageObject storageObject = createStorageObject(parquetData);
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(null, 1024))) {
            List<Page> pages = new ArrayList<>();
            while (iter.hasNext()) {
                pages.add(iter.next());
            }
            return pages;
        }
    }

    private void assertLeadingRowsArePagePruned(byte[] parquetData, FilterPredicate filter) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(FilterCompat.get(filter));
        StorageObject storageObject = createStorageObject(parquetData);
        try (CloseableIterator<Page> iterator = reader.read(storageObject, FormatReadContext.of(null, 1024))) {
            OptimizedParquetColumnIterator optimized = (OptimizedParquetColumnIterator) iterator;
            RowRanges ranges = optimized.rowRanges(0);
            assertNotNull(ranges);
            assertFalse(ranges.isAll());
            assertTrue("fixture must skip leading pages", ranges.rangeStart(0) > 0);
        }
    }

    /**
     * Reads using the optimized path with a {@link ParquetPushedExpressions} filter.
     * This exercises the full RowRanges code path: resolveFilterPredicate → ColumnIndexRowRangesComputer
     * → RowRanges[] → PageColumnReader page skipping + ColumnChunkPrefetcher filtered prefetch.
     */
    private List<Page> readWithPushedExpressions(byte[] parquetData, Expression esqlFilter) throws IOException {
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(esqlFilter));
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        StorageObject storageObject = createStorageObject(parquetData);
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(null, 1024))) {
            List<Page> pages = new ArrayList<>();
            while (iter.hasNext()) {
                pages.add(iter.next());
            }
            return pages;
        }
    }

    private static void releasePages(List<Page> pages) {
        for (Page page : pages) {
            page.releaseBlocks();
        }
    }

    private void assertPagesEqual(List<Page> expected, List<Page> actual) {
        int expectedRows = expected.stream().mapToInt(Page::getPositionCount).sum();
        int actualRows = actual.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("total row count mismatch", actualRows, equalTo(expectedRows));

        int ep = 0, ePos = 0;
        int ap = 0, aPos = 0;
        for (int row = 0; row < expectedRows; row++) {
            Page ePage = expected.get(ep);
            Page aPage = actual.get(ap);
            assertThat("block count mismatch at row " + row, aPage.getBlockCount(), equalTo(ePage.getBlockCount()));
            for (int b = 0; b < ePage.getBlockCount(); b++) {
                assertBlockValueEqual(ePage.getBlock(b), ePos, aPage.getBlock(b), aPos, row, b);
            }
            ePos++;
            if (ePos >= ePage.getPositionCount()) {
                ep++;
                ePos = 0;
            }
            aPos++;
            if (aPos >= aPage.getPositionCount()) {
                ap++;
                aPos = 0;
            }
        }
    }

    private void assertBlockValueEqual(Block expected, int ePos, Block actual, int aPos, int row, int block) {
        String ctx = "row " + row + " block " + block;
        assertThat(ctx + " null", actual.isNull(aPos), equalTo(expected.isNull(ePos)));
        if (expected.isNull(ePos)) {
            return;
        }
        int expectedValueCount = expected.getValueCount(ePos);
        assertThat(ctx + " value count", actual.getValueCount(aPos), equalTo(expectedValueCount));
        int expectedFirst = expected.getFirstValueIndex(ePos);
        int actualFirst = actual.getFirstValueIndex(aPos);
        for (int value = 0; value < expectedValueCount; value++) {
            assertBlockValueEqual(expected, expectedFirst + value, actual, actualFirst + value, ctx + " value " + value);
        }
    }

    private void assertBlockValueEqual(Block expected, int expectedIndex, Block actual, int actualIndex, String ctx) {
        if (expected instanceof IntBlock eb && actual instanceof IntBlock ab) {
            assertThat(ctx, ab.getInt(actualIndex), equalTo(eb.getInt(expectedIndex)));
        } else if (expected instanceof LongBlock eb && actual instanceof LongBlock ab) {
            assertThat(ctx, ab.getLong(actualIndex), equalTo(eb.getLong(expectedIndex)));
        } else if (expected instanceof DoubleBlock eb && actual instanceof DoubleBlock ab) {
            assertThat(ctx, ab.getDouble(actualIndex), equalTo(eb.getDouble(expectedIndex)));
        } else if (expected instanceof BooleanBlock eb && actual instanceof BooleanBlock ab) {
            assertThat(ctx, ab.getBoolean(actualIndex), equalTo(eb.getBoolean(expectedIndex)));
        } else if (expected instanceof BytesRefBlock eb && actual instanceof BytesRefBlock ab) {
            assertThat(ctx, ab.getBytesRef(actualIndex, new BytesRef()), equalTo(eb.getBytesRef(expectedIndex, new BytesRef())));
        } else {
            fail(ctx + " type mismatch: " + expected.getClass().getSimpleName() + " vs " + actual.getClass().getSimpleName());
        }
    }

    private static final class CountingAsyncStorageObject extends AbstractTestStorageObject {
        private static final long LARGE_ROW_GROUP_BYTES = 8_000_000L;

        private final byte[] data;
        private final AtomicInteger largeAsyncReads = new AtomicInteger();
        private final AtomicInteger largeSyncReads = new AtomicInteger();

        private CountingAsyncStorageObject(byte[] data) {
            this.data = data;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            int offset = Math.toIntExact(position);
            int bytes = Math.toIntExact(Math.min(length, data.length - position));
            if (length > LARGE_ROW_GROUP_BYTES) {
                largeSyncReads.incrementAndGet();
            }
            return new ByteArrayInputStream(data, offset, bytes);
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("memory://empty-row-ranges-prefetch.parquet");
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
            if (length > LARGE_ROW_GROUP_BYTES) {
                largeAsyncReads.incrementAndGet();
            }
            executor.execute(() -> {
                DirectReadBuffer allocated = null;
                try {
                    int offset = Math.toIntExact(position);
                    int bytes = Math.toIntExact(Math.min(length, data.length - position));
                    allocated = factory.allocateWritableWindow(bytes);
                    ByteBuffer buffer = allocated.buffer();
                    buffer.put(data, offset, bytes);
                    buffer.flip();
                    listener.onResponse(allocated);
                    allocated = null;
                } catch (Exception e) {
                    listener.onFailure(e);
                } finally {
                    if (allocated != null) {
                        allocated.close();
                    }
                }
            });
        }
    }

    private StorageObject createStorageObject(byte[] data) {
        return createStorageObject(data, null);
    }

    private StorageObject createStorageObject(byte[] data, @Nullable List<long[]> reads) {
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
                if (reads != null) {
                    reads.add(new long[] { 0, data.length });
                }
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                if (reads != null) {
                    reads.add(new long[] { position, length });
                }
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
                return StoragePath.of("memory://filtered_test.parquet");
            }
        };
    }

    private static OutputFile createOutputFile(ByteArrayOutputStream outputStream) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return createPositionOutputStream(outputStream);
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return createPositionOutputStream(outputStream);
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
                return "memory://filtered_test.parquet";
            }
        };
    }

    private static PositionOutputStream createPositionOutputStream(ByteArrayOutputStream outputStream) {
        return new PositionOutputStream() {
            @Override
            public long getPos() {
                return outputStream.size();
            }

            @Override
            public void write(int b) {
                outputStream.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) {
                outputStream.write(b, off, len);
            }
        };
    }
}
